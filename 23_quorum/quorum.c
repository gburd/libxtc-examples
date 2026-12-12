/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/23_quorum/quorum.c -- quorum reads and writes over replicas on
 * an xtc_exec, composed with futures, next to a compute job that shares
 * the loops without starving them.
 *
 * Three replicas of a key-value store run on three loops of one executor,
 * a replica proc per loop.  A coordinator on the fourth loop serves a
 * script of reads and writes.  Every request to a replica is a future:
 * the coordinator creates a promise/future pair, sends the promise to the
 * replica in the message, and the replica sets it when it has the answer.
 * The coordinator then composes the futures:
 *
 *   a read      asks every replica and takes the FIRST answer
 *               (xtc_future_when_any), then asks for every replica's
 *               version as the next step (xtc_future_then), and repairs a
 *               replica that is behind
 *   a write     succeeds when ALL replicas acknowledge
 *               (xtc_future_when_all), each acknowledgement bounded on its
 *               own (xtc_future_with_timeout)
 *   decoding    an answer packs value and version into one word; the
 *               caller wants one of them (xtc_future_map)
 *   a refusal   a replica that is down drops the request's promise
 *               (xtc_promise_destroy), and the future completes with
 *               XTC_E_ABORTED: a refusal is never a hang
 *
 * Meanwhile a checksum job, a long compute loop with no park in it, runs
 * as coroutines (xtc_exec_async) and as a proc in a scheduling class.  It
 * calls xtc_yield_if_due, so under the loops' yield budget it hands its
 * loop back every quantum and the replicas keep answering.  A stall
 * watchdog would report any single run longer than its budget.
 *
 * The output is deterministic: replica 2 answers after 20 ms, writes
 * allow 2000 ms except one that allows 5 ms, and replica 0 is down for one
 * write.  Timing-dependent figures (how often the compute job yielded,
 * the class's virtual runtime) are checked, not printed.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>

#define MS              (1000LL * 1000)
#define N_REPLICAS      3
#define N_LOOPS         (N_REPLICAS + 1)
#define COORD_LOOP      N_REPLICAS
#define N_KEYS          4
#define SLOW_REPLICA    2
#define SLOW_NS         (20 * MS)
#define WRITE_TIMEOUT   (2000 * MS)
#define TIGHT_TIMEOUT   (5 * MS)
#define YIELD_BUDGET    (200 * 1000)        /* 200 us */
#define STALL_BUDGET    (500 * MS)
#define PREEMPT_NS      (2 * MS)
#define CRUNCH_WORDS    (1u << 22)
#define N_CRUNCH        3                   /* two coroutines, one proc */
#define CRUNCH_SHARES   100                 /* of the default lane's 1000 */

/* A value and its version travel as one intptr_t: version in the high
 * bits.  Versions start at 1; 0 means "no such key". */
#define PACK(val, ver)  ((intptr_t)(((int64_t)(ver) << 32) | (uint32_t)(val)))
#define VAL(w)          ((int)(uint32_t)(w))
#define VER(w)          ((int)((int64_t)(w) >> 32))

enum op { OP_GET, OP_PUT, OP_DOWN, OP_UP, OP_STOP };

/* The message the coordinator sends a replica.  The promise travels in
 * it, and the replica owns it from then on: it must set or destroy it. */
struct req {
	enum op        op;
	int            key;
	int            val;
	int            ver;
	xtc_promise_t *prom;
};

/* A replica's state is touched only by its own proc, on its own loop. */
struct replica {
	int       id;
	xtc_pid_t pid;
	int       val[N_KEYS];
	int       ver[N_KEYS];
	int       down;
	long      served;
	long      refused;
};

static xtc_exec_t      *exec;
static struct replica   replicas[N_REPLICAS];
static xtc_exec_class_t crunch_class;
static int64_t          stalls;
static int              failed;
static int              late_rc; /* the write that allowed 5 ms */

static void
fail(const char *what, int rc)
{
	fprintf(stderr, "quorum: %s: %s\n", what, xtc_strerror(rc));
	failed = 1;
}

/* ---- the replicas ------------------------------------------------- */

/*
 * A replica: one proc on its own loop.  It owns its copy of the store,
 * so it needs no lock: everything reaches it as a message, including
 * "go down" and "come back".  A request carries a promise, which the
 * replica sets with the answer, or destroys when it refuses the request.
 */
static void
replica_proc(void *arg)
{
	struct replica *r = arg;
	struct req *q;
	size_t n;
	int stop = 0;

	(void)xtc_proc_set_label(r->id == SLOW_REPLICA ? "replica, slow" :
	    "replica");
	while (!stop && xtc_recv((void **)&q, &n, XTC_FOREVER) == XTC_OK) {
		switch (q->op) {
		case OP_STOP:
			stop = 1;
			break;
		case OP_DOWN:
		case OP_UP:
			r->down = q->op == OP_DOWN;
			break;
		case OP_GET:
		case OP_PUT:
			if (r->down) {
				r->refused++;
				xtc_promise_destroy(q->prom);
				break;
			}
			if (r->id == SLOW_REPLICA)
				(void)xtc_proc_sleep(SLOW_NS);
			if (q->op == OP_PUT && q->ver > r->ver[q->key]) {
				r->val[q->key] = q->val;
				r->ver[q->key] = q->ver;
			}
			(void)xtc_promise_set(q->prom,
			    PACK(r->val[q->key], r->ver[q->key]), XTC_OK);
			r->served++;
			break;
		}
		xtc_free(q);
	}
}

/* Send replica i a request; on success *out is the future of its answer.
 * The promise goes in the message, so a send that fails destroys it. */
static int
ask(int i, enum op op, int key, int val, int ver, xtc_future_t **out)
{
	struct req q = { .op = op, .key = key, .val = val, .ver = ver };
	xtc_future_t *f;
	int rc;

	if ((rc = xtc_future_create(&q.prom, &f)) != XTC_OK)
		return rc;
	if ((rc = xtc_send(replicas[i].pid, &q, sizeof q)) != XTC_OK) {
		xtc_promise_destroy(q.prom);
		(void)xtc_future_wait(f, NULL, XTC_FOREVER);    /* consume it */
		return rc;
	}
	*out = f;
	return XTC_OK;
}

static int
tell(int i, enum op op)
{
	struct req q = { .op = op };

	return xtc_send(replicas[i].pid, &q, sizeof q);
}

/* ---- the coordinator's compositions ------------------------------- */

/* xtc_future_map steps: the value, or the version, of a packed answer.
 * A failed answer maps to -1 (map keeps the source's status). */
static intptr_t
answer_value(intptr_t w, int status, void *user)
{
	(void)user;
	return status == XTC_OK ? VAL(w) : -1;
}

static intptr_t
answer_version(intptr_t w, int status, void *user)
{
	int *slot = user;

	*slot = status == XTC_OK ? VER(w) : -1;
	return w;
}

/*
 * A read's second step, chained on its first answer by xtc_future_then.
 * The callback runs on whichever thread completed the first answer (a
 * replica's loop), so it must not wait there: it starts the next step,
 * asking every replica for its version, and returns that step's future;
 * the outer future completes when that one does.  Each version lands in
 * the context through a map step, for the coordinator to compare.
 */
struct readctx {
	int key;
	int ver[N_REPLICAS];            /* each replica's version */
};

static int
versions_then(intptr_t first, int status, void *user,
    xtc_future_t **out_next)
{
	struct readctx *ctx = user;
	xtc_future_t *f[N_REPLICAS];
	int i, rc;

	(void)first;
	if (status != XTC_OK)
		return status;          /* the outer future fails with it */
	for (i = 0; i < N_REPLICAS; i++) {
		if ((rc = ask(i, OP_GET, ctx->key, 0, 0, &f[i])) != XTC_OK)
			return rc;
		if ((rc = xtc_future_map(f[i], answer_version, &ctx->ver[i],
		    &f[i])) != XTC_OK)
			return rc;
	}
	return xtc_future_when_all(f, N_REPLICAS, out_next);
}

/*
 * A quorum write: every replica must acknowledge within `timeout`.  Each
 * acknowledgement is bounded on its own, so a slow replica fails the
 * write with XTC_E_AGAIN and a refusing one with XTC_E_ABORTED; when_all
 * reports the first failure it saw.  A write that timed out has still
 * been sent: the slow replica applies it when it gets to it, and the
 * write is reported failed all the same (a real store would roll it
 * back, or retry it with the same version).  Before awaiting, the
 * coordinator polls with xtc_future_ready, as a server with other work
 * to do between polls would.
 */
static int
quorum_put(int key, int val, int ver, int64_t timeout, int *polls)
{
	xtc_future_t *f, *bounded[N_REPLICAS], *all;
	int i, ready = 0, rc;

	*polls = 0;
	for (i = 0; i < N_REPLICAS; i++) {
		if ((rc = ask(i, OP_PUT, key, val, ver, &f)) != XTC_OK ||
		    (rc = xtc_future_with_timeout(f, timeout, &bounded[i])) !=
		    XTC_OK)
			return rc;
	}
	if ((rc = xtc_future_when_all(bounded, N_REPLICAS, &all)) != XTC_OK)
		return rc;
	while (xtc_future_ready(all, &ready) == XTC_OK && !ready) {
		(*polls)++;
		(void)xtc_proc_sleep(MS);
	}
	return xtc_future_await(all, NULL);
}

/* Write one replica directly: the read repair's write. */
static int
repair_one(int i, int key, int val, int ver)
{
	xtc_future_t *f;
	int rc;

	if ((rc = ask(i, OP_PUT, key, val, ver, &f)) != XTC_OK)
		return rc;
	return xtc_future_await(f, NULL);
}

/*
 * A quorum read: ask all three, and as soon as the first answers, ask for
 * every replica's version.  Then read the value from the replica with the
 * newest version, decoded by a map step, and write it to any replica that
 * is behind.  when_any consumes the three first futures; the two late
 * answers are dropped when they arrive.  (A read that must answer fast
 * would return the first answer at once and repair in the background;
 * this one waits, so the output does not depend on which replica wins.)
 */
static int
quorum_get(int key, int *out_val, int *out_repaired)
{
	struct readctx ctx = { .key = key };
	xtc_future_t *f[N_REPLICAS], *first, *versions, *g, *value;
	intptr_t v;
	int i, src = 0, rc;

	for (i = 0; i < N_REPLICAS; i++)
		if ((rc = ask(i, OP_GET, key, 0, 0, &f[i])) != XTC_OK)
			return rc;
	if ((rc = xtc_future_when_any(f, N_REPLICAS, &first)) != XTC_OK ||
	    (rc = xtc_future_then(first, versions_then, &ctx, &versions)) !=
	    XTC_OK ||
	    (rc = xtc_future_await(versions, NULL)) != XTC_OK)
		return rc;
	for (i = 1; i < N_REPLICAS; i++)
		if (ctx.ver[i] > ctx.ver[src])
			src = i;
	if ((rc = ask(src, OP_GET, key, 0, 0, &g)) != XTC_OK ||
	    (rc = xtc_future_map(g, answer_value, NULL, &value)) != XTC_OK ||
	    (rc = xtc_future_await(value, &v)) != XTC_OK)
		return rc;
	*out_val = (int)v;
	*out_repaired = 0;
	for (i = 0; i < N_REPLICAS; i++)
		if (ctx.ver[i] < ctx.ver[src] &&
		    repair_one(i, key, (int)v, ctx.ver[src]) == XTC_OK)
			(*out_repaired)++;
	return XTC_OK;
}

static int
put_report(int key, int val, int ver, int64_t timeout, const char *why)
{
	int polls, rc;

	rc = quorum_put(key, val, ver, timeout, &polls);
	printf("put k%d=%d v%d, %lld ms: %s%s%s\n", key, val, ver,
	    (long long)(timeout / MS), rc == XTC_OK ? "ok" :
	    xtc_strerror(rc), why[0] != '\0' ? ", " : "", why);
	if (polls == 0)
		fail("a write that waits for the slow replica was ready at once",
		    XTC_E_INTERNAL);
	return rc;
}

static void
get_report(int key)
{
	int val = -1, repaired = 0, rc;

	rc = quorum_get(key, &val, &repaired);
	if (rc != XTC_OK) {
		printf("get k%d: %s\n", key, xtc_strerror(rc));
		failed = 1;
		return;
	}
	printf("get k%d: %d", key, val);
	if (repaired > 0)
		printf(", read repair wrote %d replica", repaired);
	printf("\n");
}

/* The coordinator's script. */
static void
coordinator_proc(void *arg)
{
	int i;

	(void)arg;
	(void)xtc_proc_set_label("coordinator");
	put_report(0, 100, 1, WRITE_TIMEOUT, "");
	put_report(1, 200, 1, WRITE_TIMEOUT, "");
	get_report(0);
	late_rc = put_report(1, 201, 2, TIGHT_TIMEOUT,
	    "the slow replica did not answer in time");
	(void)tell(0, OP_DOWN);
	put_report(2, 300, 1, WRITE_TIMEOUT, "replica 0 was down");
	(void)tell(0, OP_UP);
	get_report(2);
	get_report(1);
	for (i = 0; i < N_REPLICAS; i++)
		(void)tell(i, OP_STOP);
}

/* ---- the compute job ---------------------------------------------- */

static uint32_t crunch_sum[N_CRUNCH];
static uint64_t crunch_yields[N_CRUNCH];

/*
 * A checksum over a large range.  Nothing in the loop parks, so without
 * xtc_yield_if_due it would hold its loop for the whole computation.  With
 * a yield budget on the loop, the call yields once the run has used its
 * quantum, and a replica on the same loop answers within a quantum, not
 * after the whole checksum.  xtc_yield_check is the query form, for code
 * that wants to do something else first (flush a partial result, say).
 */
static uint32_t
checksum(int slot)
{
	uint32_t x = 2166136261u, i;

	for (i = 0; i < CRUNCH_WORDS; i++) {
		x = (x ^ i) * 16777619u;
		if ((i & 1023) == 0 && xtc_yield_check()) {
			crunch_yields[slot]++;
			xtc_yield();
		}
	}
	return x;
}

static intptr_t
crunch_coro(void *arg)
{
	int slot = (int)(intptr_t)arg;

	crunch_sum[slot] = checksum(slot);
	return 0;
}

/* The same job as a proc in the scheduling class: on the coordinator's
 * loop it gets about a tenth of the CPU while the coordinator wants it. */
static void
crunch_proc(void *arg)
{
	int slot = (int)(intptr_t)arg;
	uint32_t x = 2166136261u, i;

	for (i = 0; i < CRUNCH_WORDS; i++) {
		x = (x ^ i) * 16777619u;
		if ((i & 1023) == 0 && xtc_yield_if_due())
			crunch_yields[slot]++;
	}
	crunch_sum[slot] = x;
}

/* The stall watchdog's report sink: count, do not log. */
static void
on_stall(xtc_loop_t *loop, xtc_task_t *task, int64_t ran_ns,
    int64_t budget_ns, void *user)
{
	(void)loop; (void)task; (void)ran_ns; (void)budget_ns; (void)user;
	(void)xtc_atomic_fetch_add_i64(&stalls, 1, xtc_mo_relaxed);
}

/* A plain task that notes where it ran.  Shard ids are the loop indexes,
 * the key of a shared-nothing per-loop table. */
static int shard_seen = -1, shards_total, loop_id_seen = -2;

static int
where_task(xtc_task_t *self, void *u)
{
	(void)self; (void)u;
	shard_seen = xtc_shard_id();
	shards_total = xtc_shard_count();
	loop_id_seen = xtc_exec_loop_id();
	return XTC_TASK_DONE;
}

/* ---- setup and checks --------------------------------------------- */

static int
setup(void)
{
	xtc_exec_opts_t eo = XTC_EXEC_OPTS_INIT;
	xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;
	xtc_loop_t *l;
	int i, rc;

	eo.n_loops = N_LOOPS;
	if ((rc = xtc_exec_create(&eo, &exec)) != XTC_OK) {
		fail("create the executor", rc);
		return -1;
	}
	/* The replicas and the coordinator are procs, pinned to their loops
	 * by default; the coroutines are the only migratable work.  Steal
	 * backoff stretches an idle loop's poll for stealable work from 1
	 * to 32 ms, so the idle loops cost less while the job runs. */
	xtc_exec_set_steal_backoff(exec, 1);
	/* Eager rebalance would nudge an idle loop each time a migratable
	 * task is queued: lower steal latency for a cross-thread wake per
	 * enqueue.  The compute job does not need it; say so explicitly. */
	xtc_exec_set_eager_rebalance(exec, 0);
	xtc_exec_set_stall_budget(exec, STALL_BUDGET);
	/* A preemption tick every 2 ms of a loop thread's CPU time makes
	 * xtc_yield_check report "due" even if a loop's budget were off.
	 * XTC_E_NOSYS where the platform has no per-thread CPU timers; the
	 * yield budget below still slices the job there. */
	rc = xtc_exec_set_preempt(exec, PREEMPT_NS);
	if (rc != XTC_OK && rc != XTC_E_NOSYS) {
		fail("set the preemption tick", rc);
		return -1;
	}
	for (i = 0; i < N_LOOPS; i++) {
		l = xtc_exec_loop(exec, i);
		xtc_loop_set_yield_budget(l, YIELD_BUDGET);
		xtc_loop_set_stall_cb(l, on_stall, NULL);
	}
	if ((rc = xtc_exec_class_create(xtc_exec_loop(exec, COORD_LOOP),
	    CRUNCH_SHARES, 0, &crunch_class)) != XTC_OK) {
		fail("create the compute class", rc);
		return -1;
	}
	for (i = 0; i < N_REPLICAS; i++) {
		replicas[i].id = i;
		po.name = "replica";
		if ((rc = xtc_proc_spawn(xtc_exec_loop(exec, i), replica_proc,
		    &replicas[i], &po, &replicas[i].pid)) != XTC_OK) {
			fail("spawn a replica", rc);
			return -1;
		}
	}
	po.name = "coordinator";
	if ((rc = xtc_proc_spawn(xtc_exec_loop(exec, COORD_LOOP),
	    coordinator_proc, NULL, &po, NULL)) != XTC_OK) {
		fail("spawn the coordinator", rc);
		return -1;
	}
	po.name = "crunch";
	po.sched_class = crunch_class;
	/* One checksum beside the slow replica, one wherever the executor
	 * puts it, one in the class beside the coordinator. */
	if ((rc = xtc_exec_async_on(exec, SLOW_REPLICA, crunch_coro,
	    (void *)(intptr_t)0, NULL)) != XTC_OK ||
	    (rc = xtc_exec_async(exec, crunch_coro, (void *)(intptr_t)1,
	    NULL)) != XTC_OK ||
	    (rc = xtc_proc_spawn(xtc_exec_loop(exec, COORD_LOOP), crunch_proc,
	    (void *)(intptr_t)2, &po, NULL)) != XTC_OK ||
	    (rc = xtc_exec_spawn(exec, where_task, NULL, NULL)) != XTC_OK) {
		fail("spawn the compute jobs", rc);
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

static void
report(void)
{
	xtc_loop_stats_t st = XTC_LOOP_STATS_INIT;
	uint64_t yield_due = 0, runs = 0;
	int i, rc, refused = 0;

	for (i = 0; i < N_LOOPS; i++) {
		if ((rc = xtc_exec_loop_stats(exec, i, &st)) != XTC_OK) {
			fail("read the loop stats", rc);
			return;
		}
		runs += st.tasks_run;
		yield_due += xtc_yield_due_count(xtc_exec_loop(exec, i));
	}
	for (i = 0; i < N_REPLICAS; i++)
		refused += (int)replicas[i].refused;
	printf("compute class: %d shares, latency bound %lld ns\n",
	    xtc_exec_class_shares(crunch_class),
	    (long long)xtc_exec_class_latency(crunch_class));
	/* The 5 ms write failed on its timeout, not on a refusal, so it was
	 * still sent, and the slow replica applied it late. */
	check(xtc_err_is_timeout(late_rc) && replicas[1].ver[1] == 2 &&
	    replicas[SLOW_REPLICA].ver[1] == 2,
	    "the late write landed on the slow replica too");
	check(replicas[0].ver[2] == 1 && refused == 1,
	    "the replica that was down was repaired by the read");
	check(crunch_sum[0] == crunch_sum[1] && crunch_sum[1] == crunch_sum[2],
	    "the three checksums agree");
	check(yield_due > 0 && crunch_yields[2] > 0,
	    "the compute job yielded on its budget");
	check(xtc_exec_class_runs(crunch_class) > 0 &&
	    xtc_exec_class_vruntime(crunch_class) > 0,
	    "the class ran and accrued virtual time");
	check(xtc_loop_get_yield_budget(xtc_exec_loop(exec, 0)) ==
	    YIELD_BUDGET, "the yield budget reads back");
	check(xtc_exec_get_steal_backoff(exec) == 1 &&
	    xtc_exec_get_eager_rebalance(exec) == 0 &&
	    xtc_exec_get_service_mode(exec) == 0,
	    "the executor's policy reads back");
	check(xtc_atomic_load_i64(&stalls, xtc_mo_relaxed) == 0 &&
	    xtc_loop_stall_count(xtc_exec_loop(exec, COORD_LOOP)) == 0,
	    "no run went over the stall budget");
	check(runs > 0 && shard_seen == loop_id_seen && shard_seen >= 0 &&
	    shards_total == N_LOOPS, "the plain task saw its shard");
}

int
main(int argc, char **argv)
{
	int rc;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Runs quorum reads and writes over %d replicas on an "
		       "executor, composed with futures, beside a compute "
		       "job; exits 0 iff every check holds.\n", argv[0],
		    N_REPLICAS);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	printf("quorum: %d replicas on %d loops, replica %d answers after "
	    "%lld ms\n", N_REPLICAS, N_LOOPS, SLOW_REPLICA,
	    (long long)(SLOW_NS / MS));
	if (setup() != 0)
		return 1;
	if ((rc = xtc_exec_run(exec)) != XTC_OK)
		fail("run the executor", rc);
	if (!failed)
		report();
	xtc_exec_destroy(exec);
	return failed ? 1 : 0;
}
