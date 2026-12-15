/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/36_compute/dst.c -- a deterministic simulation test of a
 * service that offloads work to a real compute thread and to a device.
 *
 *   compute_dst [-v] [BASE [COUNT]]   run seeds BASE+1 .. BASE+COUNT
 *
 * A simulation runs every loop on one thread against a virtual clock,
 * so a real thread that does work (offload.c's compute thread, a GPU
 * runtime's callback thread) is outside it.  Two calls bring such work
 * in without making the run depend on the real thread's timing:
 *
 *   - xtc_sim_external_begin, on the fiber that hands a job to the
 *     thread, fixes when the completion is delivered: now plus a seeded
 *     delay.  The thread calls xtc_sim_external_complete when it is
 *     done; at the due time the simulator waits for that (in real time)
 *     and runs the delivery function, which sends the answer to the
 *     fiber.  Lane 0 keeps deliveries in submission order, the way a
 *     device queue does.  Outside a run, begin stores NULL and complete
 *     delivers at once, so the same code runs in production.
 *   - xtc_sim_fd_ready_at makes an fd the run owns ready at a seeded
 *     virtual time (xtc_sim_rand, the application's own stream): a
 *     simulated device's completion fence.  The fiber waits on it with
 *     xtc_accel_wait_fence, as on a real sync_file (with xtc_proc_wait_fd
 *     where libxtc has no accelerator support).
 *
 * Per seed, a submitter proc on loop 1 sends N jobs to the compute
 * thread and M to the device, and a monitor proc on loop 2 counts the
 * answers the submitter forwards to it.  For a seeded while the
 * network between loops 1 and 2 is cut in one direction
 * (xtc_sim_partition_set): forwards then fail with XTC_E_AGAIN, and the
 * submitter keeps them and resends until they get through.  Checked: every
 * job answered exactly once, lane-0 answers in order, every forward
 * reaches the monitor, and the run replays: the same seed gives the
 * same arrival times.
 *
 * The submitter gives up resending after a deadline (deadline_passed).
 * Time logic like that is checked before any run by driving the
 * virtual clock by hand: xtc_sim_clock_enable makes xtc_clock_mono read
 * it, xtc_sim_clock_advance moves it past the deadline and
 * xtc_sim_clock_set back before it, with no waiting, then
 * xtc_sim_clock_disable hands the clock back.
 *
 * Planted bug 1 drops the lane, and the order check must catch it
 * (make check-plant).  Needs a library configured --with-io-backend=sim;
 * elsewhere it says so and exits 0.
 */

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <xtc.h>
#include <xtc_accel.h> /* experimental: named, not in <xtc.h> */
#include <xtc_sim.h>   /* experimental, as above */

#define MS (1000LL * 1000)
#define N_CPU 12
#define N_DEV 6
#define MAX_DELAY (3 * MS)

enum { MSG_CPU = 1, MSG_FWD = 2 };

struct msg {
	int kind, id;
};

/* The compute thread's queue: a job's id and its delivery token. */
static struct {
	pthread_mutex_t lock;
	pthread_cond_t cv;
	xtc_sim_ext_t *tok[N_CPU];
	int id[N_CPU];
	int head, tail, stop;
} q = { PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, { 0 }, { 0 },
	0, 0, 0 };

/* One run's record, compared between the two runs of a seed. */
struct record {
	int64_t cpu_at[N_CPU], dev_at[N_DEV];
	int cpu_seen[N_CPU], order[N_CPU], n_order;
	int forwarded, at_monitor, refused;
	int bad;
};

static struct record rec;
static xtc_pid_t submitter, monitor;
static int deliver_id[N_CPU];
static int64_t cut_at, cut_len; /* this seed's partition window */
static int verbose;

/* ---- the compute thread (production code) ------------------------- */

/* The delivery: on the simulator's thread at the due time, outside any
 * proc.  A send from outside a proc, to the submitter. */
static void
deliver(void *arg)
{
	struct msg m = { MSG_CPU, *(int *)arg };

	if (xtc_send(submitter, &m, sizeof m) != XTC_OK)
		rec.bad++;
}

static void *
compute_thread(void *arg)
{
	xtc_sim_ext_t *t;
	int id;

	(void)arg;
	for (;;) {
		(void)pthread_mutex_lock(&q.lock);
		while (q.head == q.tail && !q.stop)
			(void)pthread_cond_wait(&q.cv, &q.lock);
		if (q.head == q.tail) {
			(void)pthread_mutex_unlock(&q.lock);
			return NULL;
		}
		t = q.tok[q.head];
		id = q.id[q.head];
		q.head++;
		(void)pthread_mutex_unlock(&q.lock);
		(void)xtc_thrd_sleep_ns(200 * 1000); /* the work, in real time */
		deliver_id[id] = id;
		(void)xtc_sim_external_complete(t, deliver, &deliver_id[id]);
	}
}

/* ---- the service ---------------------------------------------------- */

#define RESEND_FOR (50 * MS) /* how long the submitter keeps resending */

static int
deadline_passed(int64_t deadline_ns)
{
	return xtc_clock_mono() >= deadline_ns;
}

/*
 * Wait for the device's fence.  xtc_accel_wait_fence is XTC_E_NOSYS where
 * libxtc has no accelerator support (macOS, Windows); the fence here is a
 * pipe the simulator makes ready, which xtc_proc_wait_fd parks on as
 * well, so there the fiber waits with that instead.
 */
static int
wait_fence(int fd, int64_t timeout_ns)
{
	uint32_t revents = 0;
	int rc;

	rc = xtc_accel_wait_fence(fd, timeout_ns);
	if (rc != XTC_E_NOSYS)
		return rc;
	/* XTC_WAIT_FD_ONLY: mail must not end the wait, as it does not end
	 * xtc_accel_wait_fence's. */
	rc = xtc_proc_wait_fd(fd, XTC_IO_READABLE | XTC_WAIT_FD_ONLY,
	    timeout_ns, &revents);
	if (rc == XTC_OK && (revents & XTC_IO_READABLE) == 0)
		return XTC_E_TIMEDOUT;
	return rc;
}

static void
forward(int id, int *pending)
{
	struct msg m = { MSG_FWD, id };

	/* A cut edge refuses the send: keep it for after the heal. */
	if (xtc_send(monitor, &m, sizeof m) == XTC_OK)
		rec.forwarded++;
	else {
		rec.refused++;
		pending[(*pending)++ + 1] = id;
	}
}

static void
submitter_proc(void *arg)
{
	int fence[2], pending[1 + N_CPU + N_DEV], i, k, got = 0;
	int64_t deadline;
	xtc_sim_ext_t *t;
	struct msg *m;
	size_t n;

	(void)arg;
	pending[0] = 0;
	/* The CPU jobs: hand each to the thread with its token. */
	for (i = 0; i < N_CPU; i++) {
		/* Planted bug 1 (-DXTC_DST_INJECT_BUG=1) forgets the lane, so
		 * the device queue's order is lost: the harness must say so. */
		if (xtc_sim_external_begin(i % 2 == 0 && !XTC_DST_BUG(1) ? 0 : -1,
		        MAX_DELAY, &t) != XTC_OK) {
			rec.bad++;
			return;
		}
		(void)pthread_mutex_lock(&q.lock);
		q.tok[q.tail] = t;
		q.id[q.tail] = i;
		q.tail++;
		(void)pthread_cond_signal(&q.cv);
		(void)pthread_mutex_unlock(&q.lock);
	}
	/* The device jobs, one at a time, each behind a fence the simulated
	 * device schedules. */
	if (pipe(fence) != 0) {
		rec.bad++;
		return;
	}
	for (i = 0; i < N_DEV; i++) {
		(void)xtc_sim_fd_ready_at(fence[0],
		    xtc_clock_mono() + (int64_t)xtc_sim_rand(MAX_DELAY),
		    XTC_IO_READABLE);
		if (wait_fence(fence[0], 10 * 1000 * MS) != XTC_OK)
			rec.bad++;
		(void)xtc_sim_fd_ready_at(fence[0], 0, 0); /* withdraw */
		rec.dev_at[i] = xtc_clock_mono();
		forward(N_CPU + i, pending);
	}
	(void)close(fence[0]);
	(void)close(fence[1]);
	/* The CPU answers, as they arrive. */
	while (got < N_CPU &&
	    xtc_recv((void **)&m, &n, 1000 * MS) == XTC_OK) {
		if (n == sizeof *m && m->kind == MSG_CPU && m->id >= 0 &&
		    m->id < N_CPU) {
			rec.cpu_seen[m->id]++;
			rec.cpu_at[m->id] = xtc_clock_mono();
			rec.order[rec.n_order++] = m->id;
			forward(m->id, pending);
			got++;
		}
		xtc_free(m);
	}
	/* Resend what the cut refused until it gets through, or until the
	 * deadline: the submitter does not know when the cut heals. */
	deadline = xtc_clock_mono() + RESEND_FOR;
	for (k = 1; k <= pending[0] && !deadline_passed(deadline);) {
		struct msg f = { MSG_FWD, pending[k] };
		if (xtc_send(monitor, &f, sizeof f) == XTC_OK) {
			rec.forwarded++;
			k++;
		} else {
			(void)xtc_proc_sleep(MS / 2);
		}
	}
}

static void
monitor_proc(void *arg)
{
	struct msg *m;
	size_t n;

	(void)arg;
	while (rec.at_monitor < N_CPU + N_DEV &&
	    xtc_recv((void **)&m, &n, 2000 * MS) == XTC_OK) {
		if (n == sizeof *m && m->kind == MSG_FWD)
			rec.at_monitor++;
		xtc_free(m);
	}
}

/* The nemesis: cut the edge from loop 1 (the submitter) to loop 2 for
 * this seed's window, then heal it.  Loops are executor slot + 1. */
static void
nemesis_proc(void *arg)
{
	(void)arg;
	(void)xtc_proc_sleep(cut_at);
	xtc_sim_partition_set(2, 3, 1);
	(void)xtc_proc_sleep(cut_len);
	xtc_sim_partition_set(2, 3, 0);
}

/* ---- one seed ------------------------------------------------------- */

static uint64_t
mix(uint64_t x)
{
	x += 0x9E3779B97F4A7C15ULL;
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
	x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
	return x ^ (x >> 31);
}

/* The seed's fault times: a function of the seed alone, drawn before
 * the run, so both runs of a seed cut the network at the same time. */
static void
pick(uint64_t seed)
{
	uint64_t r = mix(seed);

	cut_at = (int64_t)(r % (4 * MS));
	cut_len = MS + (int64_t)((r >> 32) % (4 * MS));
}

/* The deadline check, by hand on the virtual clock, before any run.
 * Returns 0 when it behaves. */
static int
check_deadline(void)
{
	int64_t d;
	int ok;

	xtc_sim_clock_enable(1000);
	d = xtc_clock_mono() + RESEND_FOR;
	ok = !deadline_passed(d);
	xtc_sim_clock_advance(RESEND_FOR);
	ok = ok && deadline_passed(d);
	xtc_sim_clock_set(1000);
	ok = ok && !deadline_passed(d);
	xtc_sim_clock_disable();
	return ok ? 0 : -1;
}

static int
run_seed(uint64_t seed, struct record *out)
{
	xtc_exec_t *e;
	pthread_t th;
	int rc;

	memset(&rec, 0, sizeof rec);
	pick(seed);
	q.head = q.tail = q.stop = 0;
	if (pthread_create(&th, NULL, compute_thread, NULL) != 0)
		return XTC_E_RESOURCE;
	if ((rc = xtc_exec_create(&(xtc_exec_opts_t){
	         .size = sizeof(xtc_exec_opts_t), .n_loops = 3 }, &e)) ==
	        XTC_OK &&
	    (rc = xtc_proc_spawn(xtc_exec_loop(e, 1), submitter_proc, NULL,
	         NULL, &submitter)) == XTC_OK &&
	    (rc = xtc_proc_spawn(xtc_exec_loop(e, 2), monitor_proc, NULL, NULL,
	         &monitor)) == XTC_OK &&
	    (rc = xtc_proc_spawn(xtc_exec_loop(e, 0), nemesis_proc, NULL, NULL,
	         NULL)) == XTC_OK)
		rc = xtc_sim_exec_run(e, seed, 5000000L);
	xtc_sim_partition_set(2, 3, 0);
	xtc_exec_destroy(e);
	(void)pthread_mutex_lock(&q.lock);
	q.stop = 1;
	(void)pthread_cond_signal(&q.cv);
	(void)pthread_mutex_unlock(&q.lock);
	(void)pthread_join(th, NULL);
	*out = rec;
	return rc;
}

static const char *
verify(const struct record *r)
{
	int k, last = -1;

	if (r->bad != 0)
		return "a begin, a fence wait, or a delivery failed";
	for (k = 0; k < N_CPU; k++)
		if (r->cpu_seen[k] != 1)
			return "a CPU job was not answered exactly once";
	for (k = 0; k < r->n_order; k++)
		if (r->order[k] % 2 == 0) {
			if (r->order[k] < last)
				return "lane 0 delivered out of order";
			last = r->order[k];
		}
	if (r->forwarded != N_CPU + N_DEV || r->at_monitor != N_CPU + N_DEV)
		return "a forward was lost across the cut";
	return NULL;
}

int
main(int argc, char **argv)
{
	struct record a, b;
	uint64_t base = 0, count = 100, s;
	const char *why;
	int arg = 1, rc, cuts = 0;

	if (arg < argc && strcmp(argv[arg], "-v") == 0) {
		verbose = 1;
		arg++;
	}
	if (arg < argc && strcmp(argv[arg], "--help") == 0) {
		printf("usage: %s [-v] [BASE [COUNT]]\n"
		       "Simulates a service that offloads to a real compute "
		       "thread and a device, with a network cut; each seed runs "
		       "twice and must replay.\n",
		    argv[0]);
		return 0;
	}
	if (check_deadline() != 0) {
		printf("FAIL: the resend deadline does not follow the clock\n");
		return 1;
	}
	if (arg < argc)
		base = strtoull(argv[arg++], NULL, 0);
	if (arg < argc)
		count = strtoull(argv[arg++], NULL, 0);
	for (s = base + 1; s <= base + count; s++) {
		rc = run_seed(s, &a);
		if (rc == XTC_E_NOSYS) {
			printf("not a sim build (xtc_sim_exec_run: %s)\n",
			    xtc_strerror(rc));
			return 0;
		}
		why = rc != XTC_OK ? xtc_strerror(rc) : verify(&a);
		if (why == NULL && (run_seed(s, &b) != XTC_OK ||
		                       memcmp(&a, &b, sizeof a) != 0))
			why = "the replay differs";
		if (why != NULL) {
			printf("FAIL seed %llu: %s\n", (unsigned long long)s, why);
			return 1;
		}
		cuts += a.refused > 0;
		if (verbose)
			printf("seed %llu: %d forwards refused by the cut\n",
			    (unsigned long long)s, a.refused);
	}
	printf("OK: %llu seeds, each replayed; the cut refused a forward in "
	       "%s\n",
	    (unsigned long long)count, cuts > 0 ? "some" : "NONE");
	return cuts > 0 ? 0 : 1;
}
