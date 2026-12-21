/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/36_compute/batch.c -- admitting work to a fixed device
 * budget from many loops: the shape of an inference server's scheduler.
 *
 * A server has two devices, each with 8 units of memory, and one batch
 * group per device (xtc_batch_create_async), each on its own loop.
 * Requests arrive from a front-end loop that does not own either group,
 * so it hands each in across loops (xtc_batch_post), to the group
 * the request's key routes to (xtc_batch_router_create and
 * xtc_batch_route: the same key always reaches the same device, which
 * keeps its cache warm).  Each device's group is placed on the loop
 * nearest the device (xtc_batch_loop_for_device; with no device present
 * it answers loop 0, and the program uses the router's order).
 *
 * A request is a sequence of steps; each step grows the memory it holds
 * (its charge) by one unit, the way a decoding sequence's cache grows.
 * A request is 40 steps of device work (a 0.2 ms iteration on the
 * blocking pool stands in for a kernel launch); the memory it holds
 * (its charge) grows by a unit every 8 steps, the way a decoding
 * sequence's cache grows.  When a growth does not fit
 * (xtc_batch_recharge returns XTC_E_AGAIN), the collect takes back the
 * youngest member (xtc_batch_preempt): its units free at once, it drops
 * its state, and it waits, first in line, to start over with one unit.
 * When the growing request is itself the youngest, it waits for room
 * instead.  That is the vLLM recompute policy: the oldest requests keep
 * running, the youngest are recomputed.
 *
 * The front end also changes requests while they run, from its own
 * loop.  It plans growths the way a scheduler's planner does: it reads
 * the device's free units once (xtc_batch_get_free_units, from any
 * thread) and counts them down as it plans, and a growth they do not
 * cover takes another request back in the same all-or-nothing call
 * (xtc_batch_post_change), so the growth uses the room that frees.  It
 * grows one request into every free unit and then by one more, so it
 * posts both: a lone growth and a take-back with a growth.  It preempts
 * one (xtc_batch_post_preempt) and recharges it smaller
 * (xtc_batch_post_recharge); it cancels one (xtc_batch_post_cancel); and
 * it resumes one a step had BLOCKED waiting for input
 * (xtc_batch_post_resume).  Each cross-loop call posts a record that the
 * engine applies at its next iteration boundary, in the order they were
 * made.
 *
 * Each device loop runs a scheduling policy (xtc_sched_policy_set) that
 * prefers its batch lane over other work, and reports how often it
 * chose (xtc_sched_get_stats).  The device statistics come from
 * xtc_batch_get_async_stats.
 *
 * Needs a libxtc configured --enable-sched-policy; without it the batch
 * calls return XTC_E_NOSYS, and the program says so and exits 0.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>
#include <xtc_batch.h> /* experimental: named, not in <xtc.h> */
#include <xtc_sched.h> /* experimental: named, not in <xtc.h> */

#define N_DEV 2
#define UNITS 8         /* device memory, in units */
#define N_REQ 12
#define STEPS 40        /* a request's steps */
#define DEVICE_NS (200LL * 1000) /* one device iteration */
#define MS (1000LL * 1000)

/* GROW: the device grows its charge as it steps (1 + steps / 8 units).
 * FIXED: the operator sets its charge.  BLOCK_ONCE: a GROW request that
 * blocks once for input.  CANCEL: a GROW request whose client leaves. */
enum kind { GROW, FIXED, BLOCK_ONCE, CANCEL };

/* Fields read by another loop's thread go through xtc_atomic_*. */
struct request {
	int id;
	enum kind kind;
	uint64_t key, handle;
	int dev;
	int steps;          /* xtc_atomic: steps done */
	uint64_t charge;    /* units held, as this device last set them */
	int blocked;        /* xtc_atomic */
	int resumed;        /* xtc_atomic */
	int skip;           /* preempted in the current collect */
	int recomputes;     /* times preempted by a growth */
	int outcome, done;
};

struct device {
	xtc_loop_t *loop;
	xtc_batch_t *g;
	xtc_exec_class_t cls;
	int preempts;       /* by this device's collect */
	int refused;        /* charge_refused reports */
};

static struct request req[N_REQ];
static struct device dev[N_DEV];
static xtc_batch_router_t *router;
static int n_done; /* xtc_atomic */
static int failures, verbose;

static void
check(int ok, const char *what)
{
	printf("%s: %s\n", ok ? "ok" : "FAILED", what);
	if (!ok)
		failures++;
}

static int
steps_of(struct request *r)
{
	return xtc_atomic_load_i32(&r->steps, xtc_mo_acquire);
}

/* ---- the device ---------------------------------------------------- */

/* One device iteration over the ready members, on the blocking pool:
 * the stand-in for a kernel launch and its wait. */
static int
device_run(void *arg)
{
	(void)arg;
	(void)xtc_thrd_sleep_ns(DEVICE_NS);
	return 0;
}

static int
dev_submit(const xtc_batch_item_t *items, size_t n, void *user,
    xtc_batch_exec_t *exec)
{
	(void)items;
	(void)n;
	exec->kind = XTC_BATCH_EXEC_BLOCKING;
	exec->run = device_run;
	exec->arg = user;
	return XTC_OK;
}

/* The youngest GROW member in the vector younger than me, or NULL.  A
 * member that may take back an older one can be taken back by it in
 * turn, and growing members then recompute each other forever. */
static struct request *
victim_of(const xtc_batch_item_t *items, size_t n, struct request *me)
{
	struct request *best = NULL, *r;
	size_t i;

	for (i = 0; i < n; i++) {
		r = items[i].request;
		if (r->id > me->id && r->kind != FIXED && !r->skip &&
		    (best == NULL || r->id > best->id))
			best = r;
	}
	return best;
}

/* Grow r's charge to what its next step needs, taking room from the
 * youngest member if it does not fit and r is not the youngest (vLLM's
 * recompute policy: the victim drops its state and starts over).  1
 * when r may step. */
static int
grow(struct device *d, const xtc_batch_item_t *items, size_t n,
    struct request *r)
{
	uint64_t need = 1 + (uint64_t)steps_of(r) / 8;
	struct request *v;

	if (r->kind == FIXED || r->charge >= need)
		return 1;
	if (xtc_batch_recharge(d->g, r->handle, need) == XTC_OK) {
		r->charge = need;
		return 1;
	}
	if ((v = victim_of(items, n, r)) == NULL ||
	    xtc_batch_preempt(d->g, v->handle) != XTC_OK)
		return 0;
	d->preempts++;
	v->skip = 1;
	v->recomputes++;
	xtc_atomic_store_i32(&v->steps, 0, xtc_mo_release);
	v->charge = 1;
	(void)xtc_batch_recharge(d->g, v->handle, 1); /* returns small */
	if (xtc_batch_recharge(d->g, r->handle, need) != XTC_OK)
		return 0;
	r->charge = need;
	return 1;
}

static int
dev_collect(const xtc_batch_item_t *items, xtc_batch_result_t *res,
    size_t n, int status, void *user)
{
	struct device *d = user;
	struct request *r;
	size_t i;
	int s;

	if (status != XTC_BATCH_EXEC_OK)
		return status;
	for (i = 0; i < n; i++)
		((struct request *)items[i].request)->skip = 0;
	for (i = 0; i < n; i++) {
		r = items[i].request;
		if (r->skip)
			continue; /* preempted above: its result is ignored */
		if (r->kind == BLOCK_ONCE && steps_of(r) == 2 &&
		    !xtc_atomic_load_i32(&r->resumed, xtc_mo_acquire)) {
			/* Waiting for input the front end will supply. */
			xtc_atomic_store_i32(&r->blocked, 1, xtc_mo_release);
			res[i].state = XTC_BATCH_BLOCKED;
			continue;
		}
		res[i].state = XTC_BATCH_CONTINUE;
		if (!grow(d, items, n, r))
			continue; /* no room this iteration: wait */
		s = steps_of(r) + 1;
		xtc_atomic_store_i32(&r->steps, s, xtc_mo_release);
		if (s >= STEPS)
			res[i].state = XTC_BATCH_DONE;
	}
	return XTC_OK;
}

static void
dev_complete(uint64_t handle, void *request, int outcome, void *user)
{
	struct request *r = request;

	(void)handle;
	(void)user;
	r->outcome = outcome;
	r->done = 1;
	(void)xtc_atomic_fetch_add_i32(&n_done, 1, xtc_mo_acq_rel);
}

/* A post_recharge that did not fit: the member keeps its old charge. */
static void
dev_refused(uint64_t handle, void *request, uint64_t asked, uint64_t kept,
    void *user)
{
	(void)handle;
	(void)request;
	(void)asked;
	(void)kept;
	((struct device *)user)->refused++;
}

/* ---- the scheduling policy ----------------------------------------- */

/* Prefer the lane with batch members ready; otherwise the default. */
static int32_t
prefer_batch(const xtc_sched_view_t *v, void *user)
{
	size_t i;

	(void)user;
	for (i = 0; i < v->count; i++)
		if (v->lanes[i].ready > 0)
			return v->lanes[i].id;
	return XTC_SCHED_DEFAULT;
}

/* ---- the front end ------------------------------------------------- */

static int
submit_with_backoff(struct request *r, xtc_batch_t *g)
{
	int64_t wait = 20 * 1000;
	int rc;

	/* No blocking xtc_batch_post: a full ring is XTC_E_AGAIN, and the
	 * caller backs off (xtc_batch(3), BACKING OFF). */
	while ((rc = xtc_batch_post(g, r, 1, &r->handle)) == XTC_E_AGAIN) {
		(void)xtc_proc_sleep(wait);
		if (wait < MS)
			wait *= 2;
	}
	r->charge = 1;
	return rc;
}

/* Wait, polling, until cond(r) holds; at most about 2 s. */
static int
await(struct request *r, int (*cond)(struct request *))
{
	int k;

	for (k = 0; k < 20000 && !cond(r); k++)
		(void)xtc_proc_sleep(100 * 1000);
	return cond(r);
}

static int
started(struct request *r)
{
	return steps_of(r) >= 1;
}

static int
is_blocked(struct request *r)
{
	return xtc_atomic_load_i32(&r->blocked, xtc_mo_acquire);
}

static int
all_done(struct request *r)
{
	(void)r;
	return xtc_atomic_load_i32(&n_done, xtc_mo_acquire) == N_REQ;
}

static void
shutdown_proc(void *arg)
{
	struct device *d = arg;

	(void)xtc_batch_shutdown(d->g, XTC_BATCH_DRAIN);
}

/*
 * Plan r's growth to `want` units from *room, the free units the
 * planner last read less what it has planned since.  When they do not
 * cover it, take victim back in the same call, so the growth uses the
 * units that frees.  The read is a snapshot: the engine may admit or
 * release a member before the call is applied, and a growth that no
 * longer fits then is reported to charge_refused.
 */
static void
plan_growth(xtc_batch_t *g, struct request *r, uint64_t want,
    struct request *victim, uint64_t *room)
{
	xtc_batch_change_t vec[2];
	uint64_t need = want - r->charge;
	size_t n = 0;

	if (*room < need) {
		vec[n++] = (xtc_batch_change_t){ XTC_BATCH_CHANGE_PREEMPT,
			victim->handle, 0 };
		*room += victim->charge;
	}
	vec[n++] = (xtc_batch_change_t){ XTC_BATCH_CHANGE_RECHARGE,
		r->handle, want };
	*room -= need;
	r->charge = want;
	(void)xtc_batch_post_change(g, vec, n);
}

static void
front_proc(void *arg)
{
	struct request *a = &req[5], *b = &req[7];
	xtc_batch_t *g;
	uint64_t room;
	int i;

	(void)arg;
	for (i = 0; i < N_REQ; i++) {
		xtc_batch_t *g = xtc_batch_route(router, req[i].key);
		req[i].dev = g == dev[0].g ? 0 : 1;
		if (submit_with_backoff(&req[i], g) != XTC_OK)
			failures++;
	}
	/* The client of request 3 leaves once it has started. */
	if (await(&req[3], started))
		(void)xtc_batch_post_cancel(dev[req[3].dev].g, req[3].handle);
	/* Request 2 goes back to the queue, to return with 1 unit. */
	if (await(&req[2], started)) {
		(void)xtc_batch_post_preempt(dev[req[2].dev].g, req[2].handle);
		(void)xtc_batch_post_recharge(dev[req[2].dev].g, req[2].handle,
		    1);
	}
	/* Requests 5 and 7 share a device.  From one read of its free
	 * units, 7 grows into all of them, which they cover, and then by
	 * one unit more, which they do not, so that growth takes 5 back
	 * (unless 7 already holds the whole device: 5 has ended). */
	g = dev[b->dev].g;
	if (await(a, started) && await(b, started) &&
	    xtc_batch_get_free_units(g, &room) == XTC_OK) {
		if (room > 0)
			plan_growth(g, b, b->charge + room, a, &room);
		if (b->charge < UNITS)
			plan_growth(g, b, b->charge + 1, a, &room);
	}
	/* Request 4's input arrives once it has blocked for it. */
	if (await(&req[4], is_blocked)) {
		xtc_atomic_store_i32(&req[4].resumed, 1, xtc_mo_release);
		(void)xtc_batch_post_resume(dev[req[4].dev].g, req[4].handle);
	}
	(void)await(NULL, all_done);
	/* A group belongs to its owner loop: shut it down from there. */
	for (i = 0; i < N_DEV; i++)
		(void)xtc_proc_spawn(dev[i].loop, shutdown_proc, &dev[i], NULL,
		    NULL);
}

/* ---- setup and report ---------------------------------------------- */

static int
devices_create(xtc_exec_t *e)
{
	xtc_batch_t *groups[N_DEV];
	xtc_accel_dev_t found[N_DEV];
	xtc_sched_policy_t pol = { .size = sizeof pol,
		.version = XTC_SCHED_VERSION, .max_bypass = 4,
		.select = prefer_batch };
	int i, n = 0, idx, rc;

	(void)xtc_accel_probe(found, N_DEV, &n);
	for (i = 0; i < N_DEV; i++) {
		struct device *d = &dev[i];
		xtc_batch_async_opts_t o;

		/* Put the group on the loop nearest its device; with no
		 * device, the loop of the same index. */
		idx = i;
		if (i < n && xtc_batch_loop_for_device(e, &found[i], &idx) !=
		        XTC_OK)
			idx = i;
		d->loop = xtc_exec_loop(e, idx);
		if ((rc = xtc_sched_policy_set(d->loop, &pol)) != XTC_OK ||
		    (rc = xtc_exec_class_create(d->loop, 100, 0, &d->cls)) !=
		        XTC_OK)
			return rc;
		memset(&o, 0, sizeof o);
		o.size = sizeof o;
		o.version = XTC_BATCH_VERSION;
		o.capacity = N_REQ;
		o.max_active = 4;
		o.resource_capacity = UNITS;
		o.mt_queue_cap = 16;
		o.sched_class = d->cls;
		o.submit = dev_submit;
		o.collect = dev_collect;
		o.complete = dev_complete;
		o.charge_refused = dev_refused;
		o.user = d;
		if ((rc = xtc_batch_create_async(d->loop, &o, &d->g)) != XTC_OK)
			return rc;
		groups[i] = d->g;
	}
	return xtc_batch_router_create(groups, N_DEV, &router);
}

static void
report(void)
{
	xtc_batch_async_stats_t as;
	xtc_sched_stats_t ss;
	int i, ok = 0, aborted = 0, preempts = 0, misrouted = 0, recomputes = 0;
	uint64_t queued = 0, selections = 0;

	for (i = 0; i < N_REQ; i++) {
		if (req[i].outcome == XTC_OK && req[i].steps == STEPS)
			ok++;
		recomputes += req[i].recomputes;
		if (req[i].outcome == XTC_E_ABORTED)
			aborted++;
	}
	for (i = 0; i < N_DEV; i++) {
		as = (xtc_batch_async_stats_t){ .size = sizeof as,
			.version = XTC_BATCH_VERSION };
		ss = (xtc_sched_stats_t){ .size = sizeof ss,
			.version = XTC_SCHED_VERSION };
		if (xtc_batch_get_async_stats(dev[i].g, &as) == XTC_OK)
			queued += as.mt_queued;
		if (xtc_sched_get_stats(dev[i].loop, &ss) == XTC_OK)
			selections += ss.selections;
		preempts += dev[i].preempts;
	}
	printf("%d requests over %d devices of %d units: %d finished, %d "
	       "cancelled\n",
	    N_REQ, N_DEV, UNITS, ok, aborted);
	if (verbose)
		printf("  %d preempted by a growth (%d recomputes), %llu "
		       "cross-loop hand-ins, %llu policy selections\n",
		    preempts, recomputes, (unsigned long long)queued,
		    (unsigned long long)selections);
	check(ok == N_REQ - 1 && aborted == 1 && req[3].outcome == XTC_E_ABORTED,
	    "every request finished but the cancelled one");
	check(req[4].blocked && req[4].resumed && req[4].steps == STEPS &&
	        req[4].outcome == XTC_OK,
	    "the blocked request resumed from another loop and finished");
	check(preempts > 0, "a growth that did not fit preempted the youngest");
	check(queued >= N_REQ, "every request was handed in across loops");
	check(selections > 0, "the loops' policy chose lanes");
	for (i = 0; i < N_REQ; i++)
		if (req[i].dev != (int)(req[i].key % N_DEV))
			misrouted++;
	check(misrouted == 0, "each key routed to the device key % 2 names");
}

int
main(int argc, char **argv)
{
	xtc_exec_t *e;
	int i, rc;

	if (argc > 1 && strcmp(argv[1], "-v") == 0) {
		verbose = 1;
	} else if (argc > 1) {
		printf("usage: %s [-v]\n"
		       "Admits requests to two fixed device budgets from another "
		       "loop, growing, preempting, cancelling and resuming them "
		       "(xtc_batch).  -v prints counters.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	for (i = 0; i < N_REQ; i++) {
		req[i].id = i;
		req[i].key = (uint64_t)i * 7919u;
		req[i].kind = i == 3 ? CANCEL :
		              i == 4 ? BLOCK_ONCE :
		              i == 2 || i == 5 || i == 7 ? FIXED :
		                                           GROW;
	}
	if (xtc_exec_create(&(xtc_exec_opts_t){ .size = sizeof(xtc_exec_opts_t),
	        .n_loops = N_DEV + 1 }, &e) != XTC_OK)
		return 1;
	rc = devices_create(e);
	if (rc == XTC_E_NOSYS) {
		printf("not a --enable-sched-policy build (xtc_batch: %s)\n",
		    xtc_strerror(rc));
		xtc_exec_destroy(e);
		return 0;
	}
	if (rc != XTC_OK ||
	    xtc_proc_spawn(xtc_exec_loop(e, N_DEV), front_proc, NULL, NULL,
	        NULL) != XTC_OK ||
	    xtc_exec_run(e) != XTC_OK) {
		fprintf(stderr, "batch: setup failed: %s\n", xtc_strerror(rc));
		return 1;
	}
	report();
	for (i = 0; i < N_DEV; i++)
		(void)xtc_batch_destroy(dev[i].g);
	xtc_batch_router_destroy(router);
	xtc_exec_destroy(e);
	printf("%s\n", failures == 0 ? "OK" : "FAIL");
	return failures == 0 ? 0 : 1;
}
