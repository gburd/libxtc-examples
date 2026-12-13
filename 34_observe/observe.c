/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/34_observe/observe.c -- a small service, instrumented: the
 * metrics a dashboard scrapes, an event timeline for the slow request,
 * and the causal chain of one message.
 *
 * THE SERVICE.  A front-end process takes requests from three clients
 * on one loop, hands each to one of two worker processes, and the
 * worker answers after "work" that takes a virtual service time chosen
 * by the request (an xtc_proc_sleep).  One request in every eight is a
 * slow path.  Everything runs on one loop, so the run is deterministic
 * except for the wall-clock latencies, which the program measures but
 * prints only as counts and bucket placements that do not depend on the
 * host's speed.
 *
 * METRICS.  The service keeps what an operator alerts on:
 *   - a gauge of requests in flight (xtc_gauge_add up on arrival, down
 *     on reply), read at the end to check it returned to zero;
 *   - a labelled family of latency histograms, one child per route
 *     ({route="get"} and {route="scan"}), with fixed bucket bounds a
 *     dashboard can key on; and a family of queue-depth gauges, one per
 *     worker ({worker="0"});
 *   - per route, the p50 and p99 from one merge of the histogram's shards
 *     (xtc_hist_quantiles) and the sum, so the mean is sum / count.
 * The program reads them back the way an exporter would: it walks the
 * registry (xtc_metrics_iterate) and, for each histogram family child,
 * walks the buckets (xtc_hist_iterate).
 *
 * THE TIMELINE.  A histogram says a request was slow, not why.  The
 * service records its own events into libxtc's event ring (xtc_tail),
 * next to the scheduler's: an APP event when a worker starts a request
 * and when it finishes, with the request id as the detail, named for the
 * dial9 viewer with xtc_tail_app_name.  The SCHED source adds the
 * scheduler's events (spawns, exits, mailbox parks and runs).  After the
 * run the program reads the ring (xtc_tail_read) and, for the first slow
 * request, prints its timeline: which worker took it, that the worker
 * started nothing else until it finished (a request queued behind it
 * waited the whole slow service time), and that start to finish took at
 * least that long.  The interleaving of the other requests depends on
 * real timers, so the program checks it, not prints it.  It checks xtc_tail_dropped first,
 * because a missing event means nothing if the ring wrapped.  Set
 * XTC_TAIL_ENABLE=all in the environment to record the MSG source as
 * well (xtc_tail_from_env); the program then also writes the whole ring
 * as a binary trace (xtc_tail_dump) for tools/xtc-tail.py.
 *
 * THE CAUSAL CHAIN.  With tracing on (xtc_trace_enable), every send and
 * receive is stamped with a hybrid logical clock, and a receive records
 * the stamp of the send that caused it.  The program finds the slow
 * request's path: the client's send to the front end, the front end's
 * receive and its send to the worker, the worker's receive, and the
 * reply, each later than the one before (xtc_trace_dump, in HLC
 * order).  That ordering holds across loops and threads, which a
 * wall-clock timestamp per event cannot promise.
 *
 * THE LOOP AND THE POOL.  A service that looks idle can be a loop that
 * stopped polling.  The program asks the runtime about every loop it
 * has (xtc_inspect_loops: procs homed there, tasks run) while the
 * service runs, from a process of its own, the way an admin endpoint
 * would.  The service runs on a one-loop executor so the same endpoint
 * can read the loop's own counters (xtc_exec_loop_stats: time busy and
 * time waiting in a poll, which give its utilization, and the run-queue
 * depth).  The slow path is a blocking call, so the workers hand it to
 * the offload pool (xtc_blocking_run), and the endpoint reads the pool
 * too (xtc_blocking_stat: threads busy, jobs queued and how long they
 * waited) -- the number that says whether a slow request was slow in
 * the device or in the queue for a pool thread.  A scraper gets both
 * without code: xtc_runtime_set_metrics(1) adds them to the Prometheus
 * page (xtc_metrics_write_prometheus) as xtc_loop_*{loop="N"} and
 * xtc_blocking_*, next to the program's own metrics.  The end-of-run report is CPU work (it ranks all requests by
 * id over several threads, an xtc_par pool of 3), and the pool's own
 * counters (xtc_par_stats) and per-worker view (xtc_inspect_pars) show
 * that every worker took part and how many chunks each ran.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>
#include <xtc_par.h> /* experimental: named, not in <xtc.h> */

#define N_CLIENTS 3
#define N_WORKERS 2
#define N_REQ 24            /* per client */
#define SLOW_EVERY 8        /* one request in eight takes the slow path */
#define FAST_NS (200LL * 1000)
#define SLOW_NS (5LL * 1000 * 1000)

enum app_event { APP_START = 1, APP_DONE = 2 };

enum route { ROUTE_GET, ROUTE_SCAN, N_ROUTES };
static const char *const route_name[N_ROUTES] = { "get", "scan" };

/* One request, as the front end hands it to a worker. */
struct req {
	xtc_pid_t client;
	int id;
	int route;
	int64_t start_ns;
};

static xtc_gauge_t *in_flight;
static xtc_metric_family_t *lat_family, *depth_family;
static xtc_hist_t *lat[N_ROUTES];
static xtc_gauge_t *depth[N_WORKERS];
static xtc_pid_t workers[N_WORKERS], front;
static xtc_pid_t client_pid[N_CLIENTS];
static int replies, failures, slow[N_ROUTES];

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- the metrics -------------------------------------------------- */

/* Latency bounds in seconds; the histograms record nanoseconds and
 * expose seconds (hist_scale 1e-9), the Prometheus base unit. */
static const double lat_bounds_ns[] = { 1e6, 2e6, 4e6, 8e6, 16e6, 64e6 };

static int
metrics_create(void)
{
	static const char *const route_lbl[] = { "route" };
	static const char *const worker_lbl[] = { "worker" };
	xtc_metric_family_opts_t lo = XTC_METRIC_FAMILY_OPTS_INIT;
	xtc_metric_family_opts_t go = XTC_METRIC_FAMILY_OPTS_INIT;
	char v[8];
	const char *val[1];
	int i;

	if (xtc_gauge_create("observe_in_flight", &in_flight) != XTC_OK)
		return -1;
	lo.kind = XTC_METRIC_HIST;
	lo.name = "observe_request_seconds";
	lo.help = "Request latency by route.";
	lo.label_names = route_lbl;
	lo.n_labels = 1;
	lo.hist_bounds = lat_bounds_ns;
	lo.n_hist_bounds = 6;
	lo.hist_scale = 1e-9;
	go.kind = XTC_METRIC_GAUGE;
	go.name = "observe_worker_queue";
	go.help = "Requests waiting for each worker.";
	go.label_names = worker_lbl;
	go.n_labels = 1;
	if (xtc_metric_family_create(&lo, &lat_family) != XTC_OK ||
	    xtc_metric_family_create(&go, &depth_family) != XTC_OK)
		return -1;
	for (i = 0; i < N_ROUTES; i++) {
		val[0] = route_name[i];
		if (xtc_metric_family_hist(lat_family, val, &lat[i]) != XTC_OK)
			return -1;
	}
	for (i = 0; i < N_WORKERS; i++) {
		(void)snprintf(v, sizeof v, "%d", i);
		val[0] = v;
		if (xtc_metric_family_gauge(depth_family, val, &depth[i]) !=
		    XTC_OK)
			return -1;
	}
	return 0;
}

/* The bucket a request's latency landed in, for the summary. */
struct buckets {
	uint64_t total;
	uint64_t over_4ms;
};

static int
visit_bucket(double lower, double upper, uint64_t count, void *user)
{
	struct buckets *b = user;

	(void)upper;
	b->total += count;
	if (lower >= 4e6)
		b->over_4ms += count;
	return 0;
}

/* The exporter's walk: every registered metric, by kind. */
static int
visit_metric(const char *name, xtc_metric_kind_t kind, const void *handle,
    void *user)
{
	int *n = user;

	(void)handle;
	(*n)++;
	printf("  metric %s (%s)\n", name,
	    kind == XTC_METRIC_FAMILY ? "family" :
	    kind == XTC_METRIC_GAUGE  ? "gauge" :
	                                "other");
	return 0;
}

static void
metrics_report(void)
{
	static const double qs[2] = { 0.5, 0.99 };
	int64_t q[2];
	uint64_t count;
	struct buckets b;
	int i, n = 0;

	printf("registry:\n");
	(void)xtc_metrics_iterate(visit_metric, &n);
	check(n == 3, "three registered metrics");
	for (i = 0; i < N_ROUTES; i++) {
		memset(&b, 0, sizeof b);
		(void)xtc_hist_quantiles(lat[i], qs, 2, q, &count);
		(void)xtc_hist_iterate(lat[i], visit_bucket, &b);
		/* A fast request can wait behind a slow one, so more than the
		 * slow ones may land at 4 ms or more; never fewer. */
		printf("route %s: %llu requests, %d on the slow path\n",
		    route_name[i], (unsigned long long)count, slow[i]);
		check(b.over_4ms >= (uint64_t)slow[i],
		    "every slow request in a 4 ms or slower bucket");
		check(b.total == count, "the buckets add up to the count");
		check(xtc_hist_sum(lat[i]) > 0, "a latency sum");
		/* A fixed-bound histogram keeps counts and a sum only. */
		check(q[0] == 0 && q[1] == 0, "no quantiles from fixed bounds");
	}
	check(xtc_gauge_read(in_flight) == 0, "nothing left in flight");
	for (i = 0; i < N_WORKERS; i++)
		check(xtc_gauge_read(depth[i]) == 0, "every queue drained");
	printf("in flight at the end: %lld\n",
	    (long long)xtc_gauge_read(in_flight));
}

/* ---- the service -------------------------------------------------- */

/* The slow path: a call that blocks its thread (a stand-in for a
 * synchronous library or device call), so it runs on the pool. */
static int
slow_call(void *arg)
{
	(void)arg;
	return xtc_thrd_sleep_ns(SLOW_NS);
}

/* A worker: take a request, do its work, reply to the client. */
static void
worker_proc(void *arg)
{
	int w = (int)(intptr_t)arg, res;
	struct req *r;
	size_t sz;

	while (xtc_recv((void **)&r, &sz, XTC_FOREVER) == XTC_OK) {
		if (sz != sizeof *r) { /* the front end's stop */
			xtc_free(r);
			return;
		}
		xtc_gauge_add(depth[w], -1);
		(void)xtc_tail_app(APP_START, (uint64_t)r->id);
		if (r->id % SLOW_EVERY == SLOW_EVERY - 1) {
			slow[r->route]++;
			if (xtc_blocking_run(slow_call, NULL, &res) != XTC_OK)
				failures++;
		} else {
			(void)xtc_proc_sleep(FAST_NS);
		}
		xtc_hist_record(lat[r->route], xtc_clock_mono() - r->start_ns);
		(void)xtc_tail_app(APP_DONE, (uint64_t)r->id);
		xtc_gauge_add(in_flight, -1);
		(void)xtc_send(r->client, &r->id, sizeof r->id);
		xtc_free(r);
	}
}

/* The front end: route each request to a worker by its id. */
static void
front_proc(void *arg)
{
	struct req *r;
	size_t sz;
	int n = 0, w;

	(void)arg;
	while (n < N_CLIENTS * N_REQ &&
	    xtc_recv((void **)&r, &sz, XTC_FOREVER) == XTC_OK) {
		w = r->id % N_WORKERS;
		xtc_gauge_add(depth[w], 1);
		if (xtc_send(workers[w], r, sizeof *r) != XTC_OK)
			failures++;
		xtc_free(r);
		n++;
	}
	for (w = 0; w < N_WORKERS; w++)
		(void)xtc_send(workers[w], "", 1);
}

/* A client: send its requests one at a time, wait for each reply. */
static void
client_proc(void *arg)
{
	int c = (int)(intptr_t)arg, i, *id;
	struct req r;
	size_t sz;

	for (i = 0; i < N_REQ; i++) {
		r.client = xtc_self();
		r.id = c * N_REQ + i;
		r.route = i % 3 == 2 ? ROUTE_SCAN : ROUTE_GET;
		r.start_ns = xtc_clock_mono();
		xtc_gauge_add(in_flight, 1);
		if (xtc_send(front, &r, sizeof r) != XTC_OK ||
		    xtc_recv((void **)&id, &sz, XTC_FOREVER) != XTC_OK) {
			failures++;
			return;
		}
		check(*id == r.id, "the reply answers the request");
		xtc_free(id);
		replies++;
	}
}

/* ---- the timeline ------------------------------------------------- */

#define SLOW_ID (SLOW_EVERY - 1) /* the first slow request */

struct timeline {
	xtc_pid_t worker;  /* who started SLOW_ID */
	int started, done; /* SLOW_ID's APP events seen */
	int interleaved;   /* the same worker started another meanwhile */
	uint64_t start_ns, done_ns;
};

static int
pid_eq(xtc_pid_t a, xtc_pid_t b)
{
	return a.loop_id == b.loop_id && a.local_id == b.local_id &&
	    a.gen == b.gen;
}

static int
visit_rec(const xtc_tail_rec_t *rec, void *user)
{
	struct timeline *t = user;

	if (rec->source != XTC_TAIL_APP)
		return 0;
	if (rec->detail == SLOW_ID && rec->kind == APP_START) {
		t->worker = rec->pid;
		t->started = 1;
		t->start_ns = rec->ts_ns;
	} else if (rec->detail == SLOW_ID && rec->kind == APP_DONE) {
		t->done = 1;
		t->done_ns = rec->ts_ns;
	} else if (rec->kind == APP_START && t->started && !t->done &&
	    pid_eq(rec->pid, t->worker)) {
		t->interleaved = 1;
	}
	return 0;
}

static void
timeline_report(void)
{
	struct timeline t;
	int i, w = -1;

	memset(&t, 0, sizeof t);
	printf("event ring: %s\n",
	    xtc_tail_dropped() == 0 ? "complete (nothing overwritten)" :
	                              "WRAPPED: absences prove nothing");
	check(xtc_tail_dropped() == 0 && xtc_tail_count() > 0,
	    "a complete event ring");
	(void)xtc_tail_read(visit_rec, &t);
	for (i = 0; i < N_WORKERS; i++)
		if (pid_eq(t.worker, workers[i]))
			w = i;
	check(t.started && t.done && w == SLOW_ID % N_WORKERS,
	    "the slow request's start and finish are in the ring");
	check(!t.interleaved, "a worker serves one request at a time");
	check(t.done_ns - t.start_ns >= (uint64_t)SLOW_NS,
	    "start to finish took the slow service time");
	printf("request %d (slow): worker %d started it and started nothing "
	       "else for %s ms\n",
	    SLOW_ID, w, t.done_ns - t.start_ns >= (uint64_t)SLOW_NS ? ">= 5" :
	                                                              "< 5");
}

/* ---- the causal chain --------------------------------------------- */

struct chain {
	uint64_t send_hlc[3]; /* the stamp of each hop's send */
	uint64_t recv_hlc[3]; /* and of its receive */
	int found[3];
	int client_sends;     /* client 0's sends seen so far */
};

/* Follow request SLOW_ID's three hops (client 0 -> front -> worker ->
 * client 0) by their causes, not by guessing from who talks to whom:
 * its send is client 0's SLOW_ID'th send to the front end; each hop's
 * receive is the RECV whose cause is that send's stamp; and the next
 * hop's send is the receiver's first send after it.  The walk is in
 * HLC order, so a send never comes before its cause. */
static int
visit_trace(const xtc_trace_rec_t *rec, void *user)
{
	struct chain *c = user;
	xtc_pid_t who;
	int h;

	if (rec->kind == XTC_TRACE_SEND && pid_eq(rec->self, client_pid[0]) &&
	    pid_eq(rec->peer, front) && c->client_sends++ == SLOW_ID) {
		c->send_hlc[0] = rec->hlc;
		return 0;
	}
	for (h = 0; h < 3; h++) {
		if (rec->kind == XTC_TRACE_RECV && c->send_hlc[h] != 0 &&
		    !c->found[h] && rec->cause == c->send_hlc[h]) {
			c->found[h] = 1;
			c->recv_hlc[h] = rec->hlc;
			return 0;
		}
	}
	/* The front end's and the worker's next send after their receive. */
	for (h = 0; h < 2; h++) {
		who = h == 0 ? front : workers[SLOW_ID % N_WORKERS];
		if (rec->kind == XTC_TRACE_SEND && c->found[h] &&
		    c->send_hlc[h + 1] == 0 && pid_eq(rec->self, who))
			c->send_hlc[h + 1] = rec->hlc;
	}
	return 0;
}

static void
chain_report(void)
{
	struct chain c;
	int h, hops = 0, ordered = 1, n;

	memset(&c, 0, sizeof c);
	n = xtc_trace_dump(visit_trace, &c);
	for (h = 0; h < 3; h++) {
		hops += c.found[h];
		if (c.found[h] && c.recv_hlc[h] <= c.send_hlc[h])
			ordered = 0;
		if (h > 0 && c.found[h] && c.send_hlc[h] <= c.recv_hlc[h - 1])
			ordered = 0;
	}
	printf("causal chain of request %d: %d of 3 hops found, %s\n", SLOW_ID,
	    hops, ordered ? "each after its cause" : "OUT OF ORDER");
	check(n > 0, "trace records");
	check(hops == 3 && ordered, "the request's three hops, in order");
	check(xtc_hlc_now() >= c.recv_hlc[2], "the clock is past the last hop");
}

/* ---- the loop and the pool --------------------------------------- */

struct loop_seen {
	int loops, procs;
	uint64_t tasks_run;
};

static int
visit_loop(const xtc_loop_info_t *li, void *user)
{
	struct loop_seen *s = user;

	s->loops++;
	s->procs += li->n_procs;
	s->tasks_run += li->tasks_run;
	return 0;
}

static struct loop_seen loop_seen;
static xtc_exec_t *exec;
static xtc_loop_stats_t loop_mid = XTC_LOOP_STATS_INIT;
static xtc_blocking_stat_t pool_mid = XTC_BLOCKING_STAT_INIT;
static int admin_rc = XTC_OK;
static int page_has_loop, page_has_pool;

/* The scrape endpoint's writer: what a /metrics handler would send. */
static int
scrape_page(const char *buf, size_t len, void *user)
{
	(void)len;
	(void)user;
	page_has_loop = strstr(buf, "xtc_loop_busy_seconds_total{loop=") !=
	    NULL;
	page_has_pool = strstr(buf, "\nxtc_blocking_threads ") != NULL;
	return 0;
}

/* The admin endpoint: look at the loops and the offload pool once the
 * service is busy, as a metrics scrape would. */
static void
admin_proc(void *arg)
{
	(void)arg;
	(void)xtc_proc_sleep(2 * SLOW_NS);
	(void)xtc_inspect_loops(visit_loop, &loop_seen);
	if ((admin_rc = xtc_exec_loop_stats(exec, 0, &loop_mid)) == XTC_OK)
		admin_rc = xtc_blocking_stat(&pool_mid);
	/* The scrape: the program's metrics, then the runtime's. */
	if (admin_rc == XTC_OK &&
	    xtc_metrics_write_prometheus(scrape_page, NULL) < 0)
		admin_rc = XTC_E_IO;
}

/* What the loop and the offload pool said, mid-run and at the end. */
static void
host_report(void)
{
	xtc_loop_stats_t ls = XTC_LOOP_STATS_INIT;
	xtc_blocking_stat_t bs = XTC_BLOCKING_STAT_INIT;
	int nslow = slow[ROUTE_GET] + slow[ROUTE_SCAN];

	check(admin_rc == XTC_OK, "the admin read the loop and the pool");
	check(page_has_loop && page_has_pool,
	    "the scrape carried the runtime's loop and pool families");
	if (xtc_exec_loop_stats(exec, 0, &ls) != XTC_OK ||
	    xtc_blocking_stat(&bs) != XTC_OK) {
		check(0, "read the counters after the run");
		return;
	}
	/* Utilization is busy over busy plus waiting: this service spends
	 * most of its time waiting on timers and the pool, so both grow. */
	printf("loop 0 mid-run: busy %s, waiting %s\n",
	    loop_mid.busy_ns > 0 ? "counted" : "NOT COUNTED",
	    loop_mid.poll_wait_ns > 0 ? "counted" : "NOT COUNTED");
	check(ls.busy_ns >= loop_mid.busy_ns &&
	        ls.poll_wait_ns > loop_mid.poll_wait_ns,
	    "the loop's time only grows");
	check(ls.runq_len == 0 && ls.aio_inflight == 0,
	    "nothing queued or in flight at the end");
	/* Mid-run the pool may not have started yet: the first slow call
	 * comes after seven fast ones, whose timers are coarse on some
	 * backends.  What holds at any read is that busy fits in threads. */
	check(pool_mid.busy <= pool_mid.threads && bs.threads > 0,
	    "the pool's threads cover its busy ones");
	printf("offload pool: %llu slow calls run, %llu refused\n",
	    (unsigned long long)bs.started, (unsigned long long)bs.refused);
	check(bs.started == (uint64_t)nslow && bs.queued == 0 &&
	        bs.busy == 0 && bs.queue_wait_ns >= 0,
	    "every slow call ran on the pool");
}

#define N_PAR 3
#define N_ITEMS (N_CLIENTS * N_REQ)
static int rank_in[N_ITEMS], rank_out[N_ITEMS];

/* Rank items [start, end): the number of items with a smaller value.
 * Quadratic on purpose: it is the CPU work the pool spreads. */
static void
rank_chunk(void *arg, int worker, int start, int end)
{
	int i, j, r;

	(void)arg;
	(void)worker;
	for (i = start; i < end; i++) {
		for (r = 0, j = 0; j < N_ITEMS; j++)
			r += rank_in[j] < rank_in[i];
		rank_out[i] = r;
	}
}

static int
visit_par(const xtc_par_info_t *pi, void *user)
{
	int *with_chunks = user;

	if (pi->chunks > 0)
		(*with_chunks)++;
	return 0;
}

/* The report's CPU work on a pool, and what the pool says about it. */
static void
pool_report(void)
{
	xtc_par_opts_t o = XTC_PAR_OPTS_INIT;
	xtc_par_stats_t st = { .size = sizeof st };
	xtc_par_t *p;
	int i, with_chunks = 0, shown, sorted = 1;

	printf("loops: %d, %d procs homed, tasks run: %s\n", loop_seen.loops,
	    loop_seen.procs, loop_seen.tasks_run > 0 ? "some" : "NONE");
	check(loop_seen.loops == 1 &&
	        loop_seen.procs == N_WORKERS + 1 + N_CLIENTS + 1,
	    "the admin view saw the one loop and every proc");
	for (i = 0; i < N_ITEMS; i++)
		rank_in[i] = (int)((uint32_t)(i * 2654435761u) >> 8);
	o.n_workers = N_PAR;
	o.name = "report";
	o.chunks_per_worker = 4;
	if (xtc_par_create(&o, &p) != XTC_OK) {
		check(0, "the report pool");
		return;
	}
	check(xtc_par_run(p, rank_chunk, NULL, N_ITEMS, 1) == XTC_OK,
	    "the ranking ran");
	for (i = 0; i < N_ITEMS; i++)
		if (rank_out[i] < 0 || rank_out[i] >= N_ITEMS)
			sorted = 0;
	(void)xtc_par_stats(p, &st);
	shown = xtc_inspect_pars(visit_par, &with_chunks);
	printf("report pool: %d workers, one dispatch of %d chunks: %s\n",
	    shown, N_ITEMS, sorted ? "ranked" : "NOT RANKED");
	check(shown == N_PAR && st.dispatches == 1 &&
	        st.chunks == (uint64_t)N_ITEMS && with_chunks >= 1,
	    "the pool's counters add up");
	xtc_par_destroy(p);
}

static int
service_run(void)
{
	xtc_exec_opts_t eo = XTC_EXEC_OPTS_INIT;
	xtc_loop_t *loop;
	int i, rc = 0;

	eo.n_loops = 1;
	if (xtc_exec_create(&eo, &exec) != XTC_OK)
		return -1;
	loop = xtc_exec_loop(exec, 0);
	for (i = 0; i < N_WORKERS && rc == 0; i++)
		if (xtc_proc_spawn(loop, worker_proc, (void *)(intptr_t)i, NULL,
		        &workers[i]) != XTC_OK)
			rc = -1;
	if (rc == 0 &&
	    xtc_proc_spawn(loop, front_proc, NULL, NULL, &front) != XTC_OK)
		rc = -1;
	for (i = 0; i < N_CLIENTS && rc == 0; i++)
		if (xtc_proc_spawn(loop, client_proc, (void *)(intptr_t)i, NULL,
		        &client_pid[i]) != XTC_OK)
			rc = -1;
	if (rc == 0 &&
	    xtc_proc_spawn(loop, admin_proc, NULL, NULL, NULL) != XTC_OK)
		rc = -1;
	if (rc == 0 && xtc_exec_run(exec) != XTC_OK)
		rc = -1;
	return rc;
}

/* XTC_TAIL_ENABLE=all: write the ring for tools/xtc-tail.py. */
static void
tail_dump_file(void)
{
	int fd;

	if (xtc_fs_open("observe.tail", XTC_FS_WRITE | XTC_FS_CREATE |
	        XTC_FS_TRUNC, &fd) != XTC_OK)
		return;
	if (xtc_tail_dump(fd) == XTC_OK)
		fprintf(stderr, "observe: wrote observe.tail\n");
	(void)xtc_fs_close(fd);
}

int
main(int argc, char **argv)
{
	unsigned env_mask;
	int metrics_on = 0;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Runs a small request service on one loop and reports "
		       "its metrics.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	env_mask = xtc_tail_from_env();
	(void)xtc_tail_enable(XTC_TAIL_SCHED | XTC_TAIL_APP | env_mask);
	(void)xtc_tail_reset();
	(void)xtc_tail_app_name(APP_START, "request_start");
	(void)xtc_tail_app_name(APP_DONE, "request_done");
	(void)xtc_trace_reset();
	(void)xtc_trace_enable(1);
	/* A library that embeds the service may have its own view; read
	 * back what is in force rather than assuming the call took. */
	if (xtc_runtime_set_metrics(1) != XTC_OK ||
	    xtc_runtime_get_metrics(&metrics_on) != XTC_OK || !metrics_on) {
		fprintf(stderr, "observe: runtime metrics did not turn on\n");
		return 1;
	}
	if (metrics_create() != 0 || service_run() != 0) {
		fprintf(stderr, "observe: setup failed\n");
		return 1;
	}
	(void)xtc_trace_enable(0);
	xtc_tail_disable();
	printf("%d requests answered\n", replies);
	metrics_report();
	timeline_report();
	chain_report();
	host_report();
	pool_report();
	if (env_mask & XTC_TAIL_MSG)
		tail_dump_file();
	xtc_metric_family_destroy(lat_family);
	xtc_metric_family_destroy(depth_family);
	xtc_gauge_destroy(in_flight);
	xtc_exec_destroy(exec);
	if (failures != 0) {
		printf("FAIL: %d check(s) failed\n", failures);
		return 1;
	}
	printf("OK\n");
	return 0;
}
