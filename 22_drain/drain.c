/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/22_drain/drain.c -- a request service that starts only when it
 * is ready and shuts down without dropping a request: the xtc_sync
 * primitives, each where a real service needs it.
 *
 * The service answers three kinds of request: a quick lookup, a long
 * report rendered page by page, and a query with a statement timeout.
 * It has two database connections, a config an operator can reload, and
 * an operator thread that tells it when to shut down.
 *
 *   need                                  primitive
 *   start only when the database and the   barrier (an OS thread and two
 *   config are both ready                  procs are its parties)
 *   at most two requests on the database   semaphore of two permits
 *   know which requests are in flight,     gate: enter on admission,
 *   refuse new ones, wait for the rest     leave when answered, shut,
 *                                          drain
 *   stop long work when the grace period   abort source; each report
 *   runs out                               holds a token
 *   bound a query                          xtc_launch with a deadline
 *   a config read by renderer threads and  thread reader/writer lock
 *   rewritten by the operator thread       (no fiber touches it)
 *   counters updated on the loop and on    recursive parking mutex
 *   pool threads, read by the operator
 *   the operator thread waits for its cue  notify, created not to spin
 *   run work on the loop from the          xtc_dispatch, and cancel it
 *   operator thread, and await it
 *   every blocking call on one bounded     a blocking pool of fixed
 *   pool, the operator thread's too        size; the operator thread
 *                                          uses it off the loop, and
 *                                          main stops it at exit
 *
 * The run is scripted so that its output is the same every time: the
 * operator's shutdown command comes after the eighth request, and two
 * more requests are already waiting to be admitted when it does.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>

#define MS               (1000LL * 1000)
#define N_DB_CONNS       2
#define DB_WAIT_NS       (1000 * MS)   /* a request gives up after 1 s */
#define QUICK_NS         (1 * MS)      /* one lookup on the database */
#define STMT_TIMEOUT_NS  (30 * MS)     /* the query's statement timeout */
#define QUERY_NS         (1000 * MS)   /* what the slow query would take */
#define PAGE_NS          (20 * MS)     /* render one report page */
#define REPORT_PAGES     100
#define GRACE_NS         (250 * MS)    /* in-flight work gets this long */
#define SHUTDOWN_MAX_NS  (10000 * MS)  /* the operator's hard limit */
#define WARM_STEP_NS     (5 * MS)
#define WARM_ENTRIES     1000
#define BARRIER_SPIN_NS  (50 * 1000)   /* 50 us */
#define N_BEFORE_CMD     8             /* requests before the command */
#define REASON_GRACE     1             /* the abort source's reason */
#define POOL_THREADS     4             /* blocking calls at once, at most */

enum kind { QUICK, REPORT, QUERY };

static const char *const kind_name[] = { "quick", "report", "query" };

struct request {
	int               id;
	enum kind         kind;
	xtc_abort_token_t tok;           /* a report's: stop when it fires */
	char              outcome[80];
};

#define REQ(i, k) { .id = (i), .kind = (k) }
static struct request script[] = {
	REQ(1, QUICK), REQ(2, QUICK), REQ(3, REPORT), REQ(4, QUICK),
	REQ(5, QUERY), REQ(6, QUICK), REQ(7, QUICK), REQ(8, QUICK),
	REQ(9, QUICK), REQ(10, REPORT),
};

#define N_REQ ((int)(sizeof script / sizeof script[0]))

/* The config the renderer reads and the operator rewrites.  The two
 * fields must agree (page_check == page_rows * 31): a reader that saw
 * one field of the old config and one of the new would be wrong. */
struct config {
	int gen;
	int page_rows;
	int page_check;
};

struct stats {
	long answered;   /* every request, however it ended */
	long ok;
	long cut;        /* a report stopped at shutdown */
	long timed_out;
	long refused;
	long pages;      /* rendered on the pool threads */
	long torn_reads; /* a page saw half of a config change */
	int  max_gen;    /* the newest config a page saw */
};

static xtc_loop_t         *loop;
static xtc_pid_t           acceptor;
static xtc_barrier_t      *started;
static xtc_sem_t          *db;
static xtc_gate_t         *gate;
static xtc_abort_source_t *grace;
static xtc_notify_t       *op_cue;
static xtc_thrd_rwlock_t  *cfg_lock;
static struct config       cfg;
static xtc_amutex_t       *stats_mu;
static struct stats        stats;

/* Results the operator thread leaves for main. */
static int  warm_status, warm_entries;
static int  record_status = XTC_E_INTERNAL; /* the shutdown record's write */
static char record_path[600];
static char record[128];
static int  in_flight_at_grace;
static int  failed;

static void
fail(const char *what, int rc)
{
	fprintf(stderr, "drain: %s: %s\n", what, xtc_strerror(rc));
	failed = 1;
}

/*
 * The counters.  Procs on the loop and renderer threads of the blocking
 * pool both update them, so they need a lock that works in both places:
 * xtc_amutex parks a fiber that contends and blocks a plain thread.  It
 * is recursive because stats_snapshot holds it while it calls
 * stats_answered, which is also called on its own.
 */
static void
stats_add(long *field, long n)
{
	(void)xtc_amutex_lock(stats_mu, XTC_FOREVER);
	*field += n;
	(void)xtc_amutex_unlock(stats_mu);
}

static long
stats_answered(void)
{
	long n;

	(void)xtc_amutex_lock(stats_mu, XTC_FOREVER);
	n = stats.ok + stats.cut + stats.timed_out + stats.refused;
	(void)xtc_amutex_unlock(stats_mu);
	return n;
}

static void
stats_snapshot(struct stats *out)
{
	(void)xtc_amutex_lock(stats_mu, XTC_FOREVER);
	*out = stats;
	out->answered = stats_answered();
	(void)xtc_amutex_unlock(stats_mu);
}

/* The operator rewrites the config on its own thread.  The renderers
 * read it on the blocking pool's threads.  Nothing on the loop touches
 * it, so a lock that blocks the OS thread is the right one. */
static void
config_publish(int gen, int rows)
{
	if (xtc_thrd_rwlock_wrlock(cfg_lock, XTC_FOREVER) != XTC_OK) {
		fail("config write lock", XTC_E_INTERNAL);
		return;
	}
	cfg.gen = gen;
	cfg.page_rows = rows;
	cfg.page_check = rows * 31;
	(void)xtc_thrd_rwlock_unlock(cfg_lock);
}

/* Render one report page.  Runs on a blocking-pool thread, so the loop
 * keeps serving while it does (the sleep stands in for the layout). */
static int
render_page(void *u)
{
	struct config c;

	(void)u;
	if (xtc_thrd_rwlock_rdlock(cfg_lock, XTC_FOREVER) != XTC_OK)
		return -1;
	c = cfg;
	(void)xtc_thrd_rwlock_unlock(cfg_lock);
	(void)xtc_thrd_sleep_ns(PAGE_NS);
	(void)xtc_amutex_lock(stats_mu, XTC_FOREVER);
	stats.pages++;
	if (c.page_check != c.page_rows * 31)
		stats.torn_reads++;
	if (c.gen > stats.max_gen)
		stats.max_gen = c.gen;
	(void)xtc_amutex_unlock(stats_mu);
	return c.page_rows;
}

/* A database connection, from the two the pool opened.  The fast path
 * takes a free one without parking; otherwise the request waits in
 * line, oldest first, for up to DB_WAIT_NS. */
static int
db_acquire(void)
{
	if (xtc_sem_try_acquire(db, 1) == XTC_OK)
		return XTC_OK;
	return xtc_sem_acquire(db, 1, DB_WAIT_NS);
}

static void
db_release(void)
{
	(void)xtc_sem_post(db, 1);
}

/* The slow query, run on a child fiber by xtc_launch.  The deadline
 * kills it while it sleeps; its connection belongs to the parent. */
static intptr_t
slow_query(void *arg)
{
	(void)arg;
	(void)xtc_proc_sleep(QUERY_NS);
	return 1;
}

static void
answer(struct request *r, long *counter, const char *text)
{
	snprintf(r->outcome, sizeof r->outcome, "%s", text);
	stats_add(counter, 1);
}

static void
run_report(struct request *r)
{
	int page, rows, rc;

	for (page = 0; page < REPORT_PAGES; page++) {
		if (xtc_abort_token_is_aborted(&r->tok)) {
			answer(r, &stats.cut,
			    xtc_abort_token_reason(&r->tok) == REASON_GRACE ?
			    "stopped: the shutdown's grace period ran out" :
			    "stopped: aborted");
			return;
		}
		if ((rc = xtc_blocking_run(render_page, r, &rows)) != XTC_OK ||
		    rows < 0) {
			fail("render a page", rc);
			answer(r, &stats.ok, "render failed");
			return;
		}
	}
	answer(r, &stats.ok, "ok, complete");
}

/* One request, one proc.  It entered the gate when it was admitted and
 * leaves it when it has answered, however it ends. */
static void
request_proc(void *arg)
{
	xtc_launch_opts_t lo = XTC_LAUNCH_OPTS_INIT;
	struct request *r = arg;
	intptr_t res;
	int rc;

	if ((rc = db_acquire()) != XTC_OK) {
		answer(r, &stats.timed_out, "no database connection");
		(void)xtc_gate_leave(gate);
		return;
	}
	switch (r->kind) {
	case QUICK:
		(void)xtc_proc_sleep(QUICK_NS);
		answer(r, &stats.ok, "ok");
		break;
	case QUERY:
		lo.name = "query";
		rc = xtc_launch(NULL, slow_query, r, STMT_TIMEOUT_NS, &lo, &res);
		if (xtc_err_is_timeout(rc))
			answer(r, &stats.timed_out, "statement timeout (30 ms)");
		else
			answer(r, &stats.ok, rc == XTC_OK ? "ok" : "failed");
		break;
	case REPORT:
		run_report(r);
		break;
	}
	db_release();
	(void)xtc_gate_leave(gate);
}

/* Admit a request: enter the gate, then hand it to its own proc.  Once
 * the gate is shut, entering fails and the request is refused. */
static void
admit(struct request *r)
{
	int rc;

	if (r->kind == REPORT &&
	    (rc = xtc_abort_source_token(grace, &r->tok)) != XTC_OK)
		fail("mint an abort token", rc);
	if (xtc_gate_enter(gate) != XTC_OK) {
		answer(r, &stats.refused, "refused: shutting down");
		return;
	}
	if ((rc = xtc_proc_spawn(loop, request_proc, r, NULL, NULL)) !=
	    XTC_OK) {
		(void)xtc_gate_leave(gate);
		fail("spawn a request", rc);
	}
}

/* The acceptor.  It waits for the service to be ready, admits the
 * traffic, gives the operator its cue, and when told to stop admits
 * what was already waiting, which the shut gate refuses. */
static void
acceptor_proc(void *arg)
{
	void *m;
	size_t n;
	int i, rc;

	(void)arg;
	if ((rc = xtc_barrier_wait(started)) != XTC_OK) {
		fail("wait at the start barrier", rc);
		return;
	}
	for (i = 0; i < N_BEFORE_CMD; i++)
		admit(&script[i]);
	(void)xtc_notify_signal(op_cue);
	if ((rc = xtc_recv(&m, &n, XTC_FOREVER)) != XTC_OK) {
		fail("wait for the stop", rc);
		return;
	}
	xtc_free(m);
	for (; i < N_REQ; i++)
		admit(&script[i]);
}

/* The database pool: open the connections, then report ready. */
static void
dbpool_proc(void *arg)
{
	int rc;

	(void)arg;
	(void)xtc_proc_sleep(QUICK_NS);       /* connect */
	(void)xtc_sem_post(db, N_DB_CONNS);
	if ((rc = xtc_barrier_wait(started)) != XTC_OK)
		fail("wait at the start barrier", rc);
}

/* Warm the cache in the background.  The operator starts it from its own
 * thread and cancels it at shutdown; it would take five seconds. */
static int
warm_cache(void *arg)
{
	int i;

	(void)arg;
	for (i = 0; i < WARM_ENTRIES; i += 10) {
		(void)xtc_proc_sleep(WARM_STEP_NS);
		warm_entries = i + 10;
	}
	return warm_entries;
}

/*
 * The shutdown, run on the loop by the operator's xtc_dispatch.  Shut the
 * gate first, so nothing new is admitted, then tell the acceptor.  Give
 * the requests in flight GRACE_NS; if any are still running, fire the
 * abort source so the long ones stop at their next page, and wait for
 * them.  Returns how many were still running when the grace ran out.
 */
static int
shutdown_fn(void *arg)
{
	int rc, left = 0;

	(void)arg;
	(void)xtc_gate_shutdown(gate);
	if ((rc = xtc_send(acceptor, "stop", 4)) != XTC_OK)
		fail("tell the acceptor to stop", rc);
	rc = xtc_gate_drain(gate, GRACE_NS);
	if (xtc_err_is_timeout(rc)) {
		left = xtc_gate_count(gate);
		(void)xtc_abort_source_fire(grace, REASON_GRACE);
		rc = xtc_gate_drain(gate, XTC_FOREVER);
	}
	if (rc != XTC_OK)
		fail("drain", rc);
	return left;
}

/*
 * The shutdown record: what the next start reads to know the last one
 * drained cleanly.  Written and synced on a blocking-pool thread, like
 * every other blocking call of the service, so the pool's fixed size
 * bounds how many of them a slow disk sees at once.
 */
static int
write_record(void *arg)
{
	size_t len = strlen(record), done = 0;
	int fd, rc;

	(void)arg;
	if ((rc = xtc_fs_open(record_path, XTC_FS_WRITE | XTC_FS_TRUNC,
	    &fd)) != XTC_OK)
		return rc;
	rc = xtc_fs_pwrite(fd, record, len, 0, &done);
	if (rc == XTC_OK && done != len)
		rc = XTC_E_IO;
	if (rc == XTC_OK)
		rc = xtc_fs_fsync(fd);
	(void)xtc_fs_close(fd);
	return rc;
}

/*
 * The operator: an OS thread outside the runtime, as an admin console or
 * a signal-handling thread would be.  It loads the config, starts the
 * cache warm-up on the loop, meets the procs at the start barrier,
 * reloads the config once, and waits for its cue to shut the service
 * down.  xtc_dispatch is how a foreign thread runs work on a loop and
 * gets its result back as a future.
 */
static void *
operator_thread(void *arg)
{
	xtc_dispatch_handle_t *warm_h, *stop_h;
	xtc_future_t *warm_f, *stop_f;
	intptr_t v;
	int rc;

	(void)arg;
	config_publish(1, 40);
	if ((rc = xtc_dispatch(loop, warm_cache, NULL, &warm_f, &warm_h)) !=
	    XTC_OK) {
		fail("dispatch the warm-up", rc);
		return NULL;
	}
	if ((rc = xtc_barrier_wait(started)) != XTC_OK)
		fail("wait at the start barrier", rc);
	config_publish(2, 50);
	if ((rc = xtc_notify_wait(op_cue, XTC_FOREVER)) != XTC_OK)
		fail("wait for the cue", rc);

	/* The warm-up is not done: cancel it.  Its future still resolves,
	 * once, with XTC_E_ABORTED. */
	(void)xtc_dispatch_cancel(warm_h);
	warm_status = xtc_future_wait(warm_f, &v, XTC_FOREVER);

	if ((rc = xtc_dispatch(loop, shutdown_fn, NULL, &stop_f, &stop_h)) !=
	    XTC_OK) {
		fail("dispatch the shutdown", rc);
		return NULL;
	}
	rc = xtc_future_wait(stop_f, &v, SHUTDOWN_MAX_NS);
	if (xtc_err_is_timeout(rc)) {
		/* Past the hard limit: cancel the shutdown itself. */
		fail("shutdown took too long", rc);
		(void)xtc_dispatch_cancel(stop_h);
		(void)xtc_future_wait(stop_f, &v, XTC_FOREVER);
		return NULL;
	}
	/* It finished; the handle is no longer needed to cancel it. */
	xtc_dispatch_detach(stop_h);
	in_flight_at_grace = (int)v;

	/* Record the clean shutdown.  This thread is not a fiber, so
	 * xtc_blocking_run would run the write here, outside the pool's
	 * bound; xtc_blocking_run_off_loop queues it on the pool and blocks
	 * this thread until a pool thread has done it.  This thread is the
	 * config's only writer, so it reads cfg.gen without the lock. */
	snprintf(record, sizeof record, "clean shutdown: config %d, %d "
	    "aborted at the grace period\n", cfg.gen, in_flight_at_grace);
	if ((rc = xtc_blocking_run_off_loop(write_record, NULL,
	    &record_status)) != XTC_OK)
		record_status = rc;
	return NULL;
}

static int
setup(void)
{
	xtc_barrier_opts_t bo = XTC_BARRIER_OPTS_INIT;
	xtc_notify_opts_t no = XTC_NOTIFY_OPTS_INIT;
	int fd, rc = XTC_E_INVAL;

	/* The operator thread usually reaches the barrier last, microseconds
	 * before the release, so it polls that long before it sleeps.  It
	 * waits for its cue for much longer, so that wait never polls. */
	bo.parties = 3;
	bo.spin_ns = BARRIER_SPIN_NS;
	no.spin_ns = 0;
	if ((rc = xtc_runtime_set_blocking_threads(POOL_THREADS)) != XTC_OK ||
	    (rc = xtc_fs_tmpdir(record_path, sizeof record_path)) != XTC_OK ||
	    xtc_strlcat(record_path, "/drain.XXXXXX", sizeof record_path) >=
	        sizeof record_path ||
	    (rc = xtc_fs_mkstemp(record_path, &fd)) != XTC_OK ||
	    (rc = xtc_fs_close(fd)) != XTC_OK ||
	    (rc = xtc_loop_create(&loop)) != XTC_OK ||
	    (rc = xtc_barrier_create_opts(&bo, &started)) != XTC_OK ||
	    (rc = xtc_notify_create_opts(&no, &op_cue)) != XTC_OK ||
	    (rc = xtc_sem_create(0, &db)) != XTC_OK ||
	    (rc = xtc_gate_create(&gate)) != XTC_OK ||
	    (rc = xtc_abort_source_create(&grace)) != XTC_OK ||
	    (rc = xtc_thrd_rwlock_create(&cfg_lock)) != XTC_OK ||
	    (rc = xtc_amutex_create_flags(XTC_AMUTEX_RECURSIVE, &stats_mu)) !=
	    XTC_OK) {
		fail("create the service", rc);
		return -1;
	}
	if ((rc = xtc_proc_spawn(loop, acceptor_proc, NULL, NULL,
	    &acceptor)) != XTC_OK ||
	    (rc = xtc_proc_spawn(loop, dbpool_proc, NULL, NULL, NULL)) !=
	    XTC_OK) {
		fail("spawn the service", rc);
		return -1;
	}
	return 0;
}

static void
check(int ok, const char *what)
{
	printf("check: %s: %s\n", what, ok ? "ok" : "FAILED");
	if (!ok)
		failed = 1;
}

/* Read the shutdown record back, as the next start would. */
static int
record_reads_back(void)
{
	char got[sizeof record];
	size_t done = 0;
	int fd, ok;

	if (xtc_fs_open(record_path, XTC_FS_READ, &fd) != XTC_OK)
		return 0;
	ok = xtc_fs_pread(fd, got, sizeof got - 1, 0, &done) == XTC_OK;
	(void)xtc_fs_close(fd);
	got[done] = '\0';
	return ok && strcmp(got, record) == 0;
}

static void
report(void)
{
	struct stats s;
	int i;

	for (i = 0; i < N_REQ; i++)
		printf("request %2d %-6s: %s\n", script[i].id,
		    kind_name[script[i].kind], script[i].outcome);
	printf("shutdown: %d request still running when the grace period "
	    "ran out; aborted\n", in_flight_at_grace);
	printf("cache warm-up: %s\n", warm_status == XTC_E_ABORTED ?
	    "cancelled at shutdown" : xtc_strerror(warm_status));
	printf("shutdown record: %s", record_status == XTC_OK ? record :
	    "not written\n");
	stats_snapshot(&s);
	check(s.answered == N_REQ, "every request answered");
	check(s.refused == N_REQ - N_BEFORE_CMD,
	    "the requests after the command refused");
	check(in_flight_at_grace == 1 && s.cut == 1,
	    "the report stopped at the grace period");
	check(s.pages > 0 && s.pages < REPORT_PAGES, "a partial render");
	check(xtc_gate_count(gate) == 0, "nothing left in the gate");
	check(xtc_sem_count(db) == N_DB_CONNS, "both connections returned");
	check(warm_status == XTC_E_ABORTED && warm_entries < WARM_ENTRIES,
	    "the warm-up cancelled");
	check(s.torn_reads == 0 && s.max_gen >= 1 && s.max_gen <= 2,
	    "every config read whole");
	check(record_status == XTC_OK && record_reads_back(),
	    "the shutdown record was synced and reads back");
}

int
main(int argc, char **argv)
{
	pthread_t op;
	int rc;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Runs a request service with a start barrier, a "
		       "connection semaphore, an admission gate and a grace "
		       "period, shuts it down from an operator thread, and "
		       "exits 0 iff no request was dropped.\n", argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	printf("drain: %d requests, %d database connections, %lld ms grace\n",
	    N_REQ, N_DB_CONNS, (long long)(GRACE_NS / MS));
	if (setup() != 0)
		return 1;
	if ((rc = pthread_create(&op, NULL, operator_thread, NULL)) != 0) {
		fprintf(stderr, "drain: pthread_create: %s\n", strerror(rc));
		return 1;
	}
	if ((rc = xtc_loop_run(loop)) != XTC_OK)
		fail("run the loop", rc);
	(void)pthread_join(op, NULL);
	/* Nothing will block any more: join the pool's threads before the
	 * exit, so a leak checker sees none of them and an embedder that
	 * unloads the library leaves none running. */
	xtc_blocking_shutdown();
	if (!failed)
		report();
	(void)xtc_fs_unlink(record_path);
	xtc_amutex_destroy(stats_mu);
	xtc_thrd_rwlock_destroy(cfg_lock);
	xtc_abort_source_destroy(grace);
	xtc_gate_destroy(gate);
	xtc_sem_destroy(db);
	xtc_notify_destroy(op_cue);
	xtc_barrier_destroy(started);
	xtc_loop_destroy(loop);
	return failed ? 1 : 0;
}
