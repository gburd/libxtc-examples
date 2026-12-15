/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/36_compute/offload.c -- where compute runs next to a server's
 * loop, and how the loop waits for it.
 *
 * A server answers requests on one loop and has CPU work to do on the
 * side: a checksum over a large buffer per request.  Four ways to place
 * that work, each the right one somewhere, and then where its file reads
 * go:
 *
 *   1. ON THE LOOP, PREEMPTED.  A fiber that computes for milliseconds
 *      starves every other fiber of its loop.  The per-thread CPU-time
 *      timer (xtc_preempt_arm) ticks every 2 ms of the thread's CPU time;
 *      the compute loop asks xtc_preempt_tick_pending between chunks and
 *      yields when a tick is due, so an echo fiber on the same loop keeps
 *      answering.  xtc_preempt_ticks counts the ticks; the program
 *      checks the echo fiber ran while the compute ran.  Cheap and
 *      simple; the work still shares the loop's core.
 *   2. ON A PINNED COMPUTE THREAD.  A plain OS thread (xtc_thread_spawn
 *      starts it named, registered and with the fault signals open;
 *      xtc_thread_join waits for it) placed on its own
 *      CPU (xtc_topology lists the CPUs this process may use;
 *      xtc_cpu_quota says whether a CPU quota makes pinning pointless;
 *      xtc_thread_set_cpus pins; xtc_thread_set_qos asks the system not
 *      to throttle it where the platform can) waits for work and for a
 *      stop signal in one call (xtc_thrd_wait over an fd and an
 *      xtc_notify).  It completes each job by writing an eventfd-like
 *      pipe, the shape of a device fence; the loop's fiber waits on that
 *      fence (xtc_accel_wait_fence) without holding any thread.
 *   3. ON THE BLOCKING POOL.  A library that only offers a blocking call
 *      runs through xtc_accel_run_blocking: one pool thread for the call,
 *      the fiber parked, its return value handed back.  The pool's
 *      threads run on every usable CPU but the compute thread's
 *      (xtc_runtime_set_blocking_cpus, before the pool's first use),
 *      under the BATCH policy for CPU-bound work
 *      (xtc_runtime_set_blocking_sched; the compute thread takes the
 *      same with xtc_thread_set_sched).
 *   1b. ON THE LOOP, NEVER YIELDING.  Code that cannot be edited to ask
 *      for ticks (a third-party inner loop) can still be preempted where
 *      the platform supports it: with involuntary preemption on
 *      (xtc_runtime_set_preempt_involuntary), a tick yields the fiber at
 *      the instruction it interrupted, but only inside code the program
 *      vouches for: a function marked XTC_PREEMPTIBLE, or a range added
 *      with xtc_preempt_region_add.  Never inside libc or libxtc, whose
 *      per-thread state a loop-mate would disturb.  The program marks
 *      its inner loop, and checks the echo fiber ran while it spun.
 *      xtc_preempt_involuntary_supported says whether this build and
 *      platform can (Linux x86-64 and aarch64); elsewhere the section
 *      prints that it was skipped.
 *   4. ON A DEVICE.  xtc_accel_probe lists the GPUs and NPUs present; the
 *      program prints how many (with -v, their nodes).  A real device
 *      completes through a sync_file fence, the same wait as 2.
 *   5. FILE READS, A POLICY PER LOOP.  The server's reads go to loops of
 *      their own, each set for what it reads.  Cold buffered reads (an
 *      archive read long after it was written) take the blocking pool
 *      (xtc_loop_set_aio_offload): on io_uring a read that misses the page
 *      cache sleeps in the block layer on the loop thread itself.  Large
 *      cached reads (a hot index) stay on the native engine, which hands
 *      them to the ring's io-wq workers, and that loop gets its own worker
 *      cap (xtc_loop_set_iowq_workers).  The front loop keeps the
 *      defaults.  The getters read each setting back.
 *
 * The printed output is the same on every host: counts that depend on
 * the CPU or the device list print only with -v.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include <xtc.h>
#include <xtc_accel.h>  /* experimental: named, not in <xtc.h> */
#include <xtc_preempt_involuntary.h> /* experimental, as above */
#include <xtc_thread.h> /* experimental: named, not in <xtc.h> */

/* Involuntary preemption rewrites a signal frame to switch fibers, which
 * a sanitizer's own signal and stack bookkeeping does not expect: the
 * section is skipped in a sanitizer build, as libxtc's tests skip it. */
#if !defined(__has_feature)
#define __has_feature(x) 0
#endif
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__) || \
    __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#define SANITIZER_BUILD 1
#else
#define SANITIZER_BUILD 0
#endif

#define BUF_BYTES (8u << 20)
#define CHUNK (64u << 10)
#define N_JOBS 4
#define TICK_NS (2LL * 1000 * 1000)

static unsigned char buf[BUF_BYTES];
static int failures, verbose;

static void
check(int ok, const char *what)
{
	printf("%s: %s\n", ok ? "ok" : "FAILED", what);
	if (!ok)
		failures++;
}

/* The work: a 64-bit FNV-1a over [off, off + n), many times, so it takes
 * long enough to need placing.  The same everywhere. */
static uint64_t
checksum(size_t off, size_t n, int rounds)
{
	uint64_t h = 1469598103934665603ULL;
	size_t i;
	int r;

	for (r = 0; r < rounds; r++)
		for (i = off; i < off + n; i++)
			h = (h ^ buf[i]) * 1099511628211ULL;
	return h;
}

/* ---- 1. on the loop, preempted ------------------------------------ */

static int echo_runs, compute_done;

/* The echo fiber's share of the loop, while the compute runs: it only
 * yields, so each yield of the compute lets it run once. */
static void
echo_proc(void *arg)
{
	(void)arg;
	while (!compute_done) {
		echo_runs++;
		xtc_yield();
	}
}

static uint64_t loop_sum;

static void
compute_proc(void *arg)
{
	size_t off;
	int yields = 0, ticking;

	(void)arg;
	ticking = xtc_preempt_supported() && xtc_preempt_arm(TICK_NS) == XTC_OK;
	for (off = 0; off < BUF_BYTES; off += CHUNK) {
		loop_sum = loop_sum * 31 + checksum(off, CHUNK, 8);
		/* Without a timer, yield every chunk: the fallback is
		 * correct, just less precise. */
		if (!ticking || xtc_preempt_tick_pending()) {
			yields++;
			xtc_yield();
		}
	}
	if (verbose)
		printf("  loop compute: %llu timer ticks, %d yields\n",
		    ticking ? (unsigned long long)xtc_preempt_ticks() : 0ULL,
		    yields);
	if (ticking)
		(void)xtc_preempt_disarm();
	compute_done = 1;
}

static void
on_the_loop(void)
{
	xtc_loop_t *loop;

	if (xtc_loop_create(&loop) != XTC_OK ||
	    xtc_proc_spawn(loop, echo_proc, NULL, NULL, NULL) != XTC_OK ||
	    xtc_proc_spawn(loop, compute_proc, NULL, NULL, NULL) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK) {
		check(0, "the loop ran");
		return;
	}
	xtc_loop_destroy(loop);
	check(loop_sum != 0 && echo_runs > 1,
	    "on the loop: the echo fiber kept running while the compute ran");
}

/* ---- 1b. on the loop, never yielding ------------------------------ */

static int spin_echo_runs, spin_done;

static void
spin_echo_proc(void *arg)
{
	(void)arg;
	while (!spin_done) {
		spin_echo_runs++;
		xtc_yield();
	}
}

/* An inner loop with no yield in it, as third-party code would be.  It
 * calls nothing, so every tick lands in this function, which the
 * program vouches for: it holds no per-thread state across an
 * instruction. */
XTC_PREEMPTIBLE static uint64_t
spin_sum(const unsigned char *p, size_t n, int rounds)
{
	uint64_t h = 1469598103934665603ULL;
	size_t i;
	int r;

	for (r = 0; r < rounds; r++)
		for (i = 0; i < n; i++)
			h = (h ^ p[i]) * 1099511628211ULL;
	return h;
}

static uint64_t spin_result;

static void
spin_proc(void *arg)
{
	(void)arg;
	if (xtc_preempt_arm(TICK_NS) != XTC_OK) {
		spin_done = 1;
		return;
	}
	spin_result = spin_sum(buf, BUF_BYTES, 6);
	(void)xtc_preempt_disarm();
	spin_done = 1;
}

/* A JIT would add the buffer it emits code into; this program has no
 * JIT, so it vouches for a buffer of its own, which shows the call and
 * its contract (no overlap with libxtc, at most 32 ranges). */
static unsigned char vouched[4096];

static void
never_yielding(void)
{
	xtc_loop_t *loop;
	int on;

	if (SANITIZER_BUILD || !xtc_preempt_supported() ||
	    !xtc_preempt_involuntary_supported()) {
		printf("skipped: involuntary preemption (not on this platform "
		       "or build)\n");
		return;
	}
	check(xtc_preempt_region_add(vouched, vouched + sizeof vouched) ==
	        XTC_OK,
	    "a vouched-for code range was added");
	if (xtc_runtime_set_preempt_involuntary(1) != XTC_OK) {
		printf("skipped: involuntary preemption (refused here)\n");
		return;
	}
	on = xtc_runtime_get_preempt_involuntary();
	if (xtc_loop_create(&loop) != XTC_OK ||
	    xtc_proc_spawn(loop, spin_echo_proc, NULL, NULL, NULL) != XTC_OK ||
	    xtc_proc_spawn(loop, spin_proc, NULL, NULL, NULL) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK) {
		check(0, "the loop ran");
		return;
	}
	xtc_loop_destroy(loop);
	(void)xtc_runtime_set_preempt_involuntary(0);
	if (verbose)
		printf("  never-yielding loop: echo ran %d times\n",
		    spin_echo_runs);
	check(on && spin_result != 0 && spin_echo_runs > 1,
	    "never yielding: the timer preempted the marked loop, and the "
	    "echo fiber ran");
}

/* ---- 2. a pinned compute thread, completing through a fence ------- */

/* A job and its answer travel through the pipes, so the two threads
 * share no memory: the pipe is the only hand-off. */
struct job {
	uint32_t idx;
	uint32_t pad;
	uint64_t off, n;
	uint64_t sum;
};

static int work_pipe[2], fence_pipe[2];
static xtc_notify_t *stop_note;
static int pinned_cpu = -1;

/* Pin the calling thread to the last usable CPU, and ask for the
 * performance class.  Returns the CPU, or -1 where the platform cannot
 * or where pinning would be wrong.  Under a CPU quota smaller than the
 * list (a container given 4 CPUs of time on a 48-CPU host) the kernel
 * may run the thread on any listed CPU, and a pin only takes that
 * choice away, so the thread stays unpinned. */
static int
pin_self(void)
{
	xtc_topology_cpu_t cpus[256];
	int n, cpu, quota = 0;

	cpus[0] = (xtc_topology_cpu_t)XTC_TOPOLOGY_CPU_INIT;
	n = xtc_topology(cpus, 256);
	if (n <= 0)
		return -1;
	if (xtc_cpu_quota(&quota) == XTC_OK && quota > 0 && quota < n)
		return -1;
	if (n > 256)
		n = 256;
	cpu = cpus[n - 1].cpu;
	if (xtc_thread_set_cpus(&cpu, 1) != XTC_OK)
		return -1;
	/* XTC_E_NOSYS on Linux and the BSDs, which have no per-thread
	 * class: pinning is the placement there. */
	(void)xtc_thread_set_qos(XTC_QOS_PERFORMANCE);
	/* The thread is CPU-bound: BATCH keeps a wake-up from preempting
	 * whatever else runs on its CPU.  XTC_E_NOSYS where the platform
	 * has no such policy (macOS, the BSDs, Windows). */
	(void)xtc_thread_set_sched(XTC_THREAD_SCHED_BATCH);
	return cpu;
}

/*
 * The compute thread.  xtc_thread_spawn has already named it, registered
 * it as a plain thread (its sends and the tail ring carry its name), and
 * opened the fault signals, so a fault in the checksum reaches the crash
 * handler rather than killing the process silently.  It places itself:
 * each of pin_self's calls is a request the thread can do without, which
 * the spawn's options (cpus, sched, qos) would make a requirement, a
 * refusal failing the spawn.
 */
static void
compute_thread(void *arg)
{
	xtc_wait_item_t items[2];
	struct job j;
	int ready;

	(void)arg;
	pinned_cpu = pin_self();
	for (;;) {
		memset(items, 0, sizeof items);
		items[0].kind = XTC_WAIT_FD;
		items[0].fd = work_pipe[0];
		items[0].events = XTC_IO_READABLE;
		items[1].kind = XTC_WAIT_NOTIFY;
		items[1].notify = stop_note;
		if (xtc_thrd_wait(items, 2, XTC_FOREVER, &ready) != XTC_OK)
			return;
		if (items[1].revents)
			return; /* the server is stopping */
		if (read(work_pipe[0], &j, sizeof j) != (ssize_t)sizeof j)
			return;
		j.sum = checksum((size_t)j.off, (size_t)j.n, 4);
		/* Signal the job's fence, as a device would, with the answer. */
		if (write(fence_pipe[1], &j, sizeof j) != (ssize_t)sizeof j)
			return;
	}
}

static int fence_ok;

/*
 * Wait for a fence fd to signal.  xtc_accel_wait_fence is the call for a
 * device fence, and is XTC_E_NOSYS where libxtc has no accelerator
 * support (macOS, Windows).  This fence is a pipe, which any fd wait can
 * park on, so there the fiber parks with xtc_proc_wait_fd instead.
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
		return XTC_E_AGAIN;
	return rc;
}

static void
submit_proc(void *arg)
{
	struct job j, done;
	int i;

	(void)arg;
	for (i = 0; i < N_JOBS; i++) {
		memset(&j, 0, sizeof j);
		j.idx = (uint32_t)i;
		j.off = (uint64_t)i * (BUF_BYTES / N_JOBS);
		j.n = BUF_BYTES / N_JOBS;
		if (write(work_pipe[1], &j, sizeof j) != (ssize_t)sizeof j)
			return;
		/* Park this fiber on the fence: no thread is held while the
		 * compute thread works.  10 s is the give-up time. */
		if (wait_fence(fence_pipe[0], 10LL * 1000 * 1000 * 1000) !=
		        XTC_OK ||
		    read(fence_pipe[0], &done, sizeof done) !=
		        (ssize_t)sizeof done ||
		    done.idx != j.idx)
			return;
		if (done.sum != checksum((size_t)j.off, (size_t)j.n, 4))
			return;
		fence_ok++;
	}
}

static void
on_a_thread(void)
{
	xtc_thread_opts_t to = XTC_THREAD_OPTS_INIT;
	xtc_thread_t *t;
	xtc_loop_t *loop;

	to.name = "compute";
	if (pipe(work_pipe) != 0 || pipe(fence_pipe) != 0 ||
	    xtc_notify_create(&stop_note) != XTC_OK ||
	    xtc_thread_spawn(&to, compute_thread, NULL, &t) != XTC_OK) {
		check(0, "the compute thread started");
		return;
	}
	if (xtc_loop_create(&loop) != XTC_OK ||
	    xtc_proc_spawn(loop, submit_proc, NULL, NULL, NULL) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK)
		failures++;
	xtc_loop_destroy(loop);
	(void)xtc_notify_signal(stop_note);
	if (xtc_thread_join(t, XTC_FOREVER) != XTC_OK)
		failures++;
	xtc_notify_destroy(stop_note);
	if (verbose)
		printf("  compute thread pinned to CPU %d\n", pinned_cpu);
	check(fence_ok == N_JOBS,
	    "on a compute thread: every job completed through its fence");
	(void)close(work_pipe[0]);
	(void)close(work_pipe[1]);
	(void)close(fence_pipe[0]);
	(void)close(fence_pipe[1]);
}

/* ---- 3. a blocking call on the pool -------------------------------- */

static int
blocking_call(void *arg)
{
	uint64_t *out = arg;

	*out = checksum(0, BUF_BYTES / 4, 2);
	return 42;
}

static int pool_ok;

static void
pool_proc(void *arg)
{
	uint64_t sum = 0;
	int result = 0;

	(void)arg;
	if (xtc_accel_run_blocking(blocking_call, &sum, &result) == XTC_OK &&
	    result == 42 && sum == checksum(0, BUF_BYTES / 4, 2))
		pool_ok = 1;
}

/*
 * Keep the pool off the compute thread's CPU: every pool thread runs on
 * the other usable CPUs (xtc_runtime_set_blocking_cpus, before the
 * pool's first use).  A server does the same to keep its offloads off
 * its loops' cores.  Returns the set's size, 0 where it stays unpinned:
 * one usable CPU, a CPU quota (as in pin_self), or no topology (macOS,
 * XTC_E_NOSYS).
 */
static int
place_pool(void)
{
	static int set[256];
	xtc_topology_cpu_t cpus[256];
	int n, i, k = 0, quota = 0, got = -1, rc, want;

	cpus[0] = (xtc_topology_cpu_t)XTC_TOPOLOGY_CPU_INIT;
	n = xtc_topology(cpus, 256);
	if (n > 256)
		n = 256;
	if (n < 2 || (xtc_cpu_quota(&quota) == XTC_OK && quota > 0 &&
	                 quota < n))
		return 0;
	for (i = 0; i < n; i++)
		if (cpus[i].cpu != pinned_cpu)
			set[k++] = cpus[i].cpu;
	if (xtc_runtime_set_blocking_cpus(set, k) != XTC_OK ||
	    xtc_runtime_get_blocking_cpus(NULL, 0, &got) != XTC_OK ||
	    got != k)
		return -1;
	/* The pool's job here is a checksum, CPU-bound work that should not
	 * preempt the loops it now shares CPUs with: BATCH.  (IDLE would
	 * yield even more, and on a busy host leave the job waiting for an
	 * idle CPU.)  XTC_E_NOSYS where the platform lacks the policy. */
	rc = xtc_runtime_set_blocking_sched(XTC_THREAD_SCHED_BATCH);
	if (rc != XTC_OK && rc != XTC_E_NOSYS)
		return -1;
	want = rc == XTC_OK ? XTC_THREAD_SCHED_BATCH : XTC_THREAD_SCHED_NORMAL;
	if (xtc_runtime_get_blocking_sched(&got) != XTC_OK || got != want)
		return -1;
	return k;
}

static void
on_the_pool(void)
{
	xtc_loop_t *loop;
	int placed = place_pool();

	if (verbose)
		printf("  blocking pool placed on %d CPUs\n", placed);
	check(placed >= 0, "on the blocking pool: the pool's CPUs were set");
	if (xtc_loop_create(&loop) != XTC_OK ||
	    xtc_proc_spawn(loop, pool_proc, NULL, NULL, NULL) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK)
		failures++;
	xtc_loop_destroy(loop);
	check(pool_ok,
	    "on the blocking pool: the call's result came back to the fiber");
}

/* ---- 4. a device --------------------------------------------------- */

static void
on_a_device(void)
{
	xtc_accel_dev_t devs[8];
	int n = 0, i;

	check(xtc_accel_probe(devs, 8, &n) == XTC_OK && n >= 0,
	    "the device probe answered (absence is not an error)");
	if (verbose) {
		printf("  %d accelerator(s)\n", n);
		for (i = 0; i < n && i < 8; i++)
			printf("  %s %s (%s)\n",
			    devs[i].kind == XTC_ACCEL_KIND_NPU ? "NPU" : "GPU",
			    devs[i].node, devs[i].driver);
	}
}

/* ---- 5. file reads, a policy per loop ----------------------------- */

/*
 * The same reader runs on two loops; only the loop's file-I/O policy
 * differs (xtc_loop.h, PER-LOOP FILE-I/O POLICY):
 *
 *   hot loop   a file served again and again, so its pages are in the
 *              page cache.  The native engine is the fast path for a warm
 *              read (the pool's thread hop costs more than the read), and
 *              on io_uring a large cached read with others in flight goes
 *              to the ring's io-wq workers, so this loop gets its own cap
 *              on them.  The process-wide cap (xtc_runtime_set_iowq_workers)
 *              would also change every other loop's ring.
 *   cold loop  an archive read once, long after it was written.  A
 *              buffered read that misses the page cache waits for the
 *              device on the submitting thread under io_uring, and the
 *              loop runs nothing else meanwhile; on the blocking pool a
 *              pool thread waits instead.  A direct read does not have the
 *              problem, which is why this is a knob and not a rule.
 *
 * Here both files were just written, so both are cached and the setting
 * changes only who waits.  The front loop, which stands for the socket
 * and mailbox loops of a server, keeps the defaults.
 */

#define FILE_BYTES (4u << 20)
#define READ_CHUNK (256u << 10)
#define READS_AT_ONCE 4  /* io_uring hands a cached read to io-wq only
                          * when it has 3 others in flight */
#define HOT_PASSES 4
#define HOT_IOWQ_BOUND 8 /* 8 bound workers suit large cached reads */

enum { FRONT_LOOP, HOT_LOOP, COLD_LOOP, N_FILE_LOOPS };

struct reader {
	int fd;
	int passes;
	int bad;                /* chunks that did not read back intact */
	xtc_pid_t pid;
	unsigned char bufs[READS_AT_ONCE][READ_CHUNK];
};

static struct reader readers[2]; /* [0] on the hot loop, [1] on the cold */
static int front_replies;

/* Read the file passes times, READS_AT_ONCE chunks per batch, and check
 * each chunk against the bytes it was written from.  Started by the front
 * end's message, which carries the pid to answer. */
static void
reader_proc(void *arg)
{
	xtc_aio_req_t req[READS_AT_ONCE];
	struct reader *r = arg;
	xtc_pid_t from;
	uint32_t off;
	size_t n;
	void *m;
	int pass, i;

	if (xtc_recv(&m, &n, XTC_FOREVER) != XTC_OK)
		return;
	memcpy(&from, m, sizeof from);
	xtc_free(m);
	for (pass = 0; pass < r->passes; pass++)
		for (off = 0; off < FILE_BYTES; off += READ_CHUNK * READS_AT_ONCE) {
			for (i = 0; i < READS_AT_ONCE; i++) {
				req[i] = (xtc_aio_req_t)XTC_AIO_REQ_INIT;
				req[i].fd = r->fd;
				req[i].buf = r->bufs[i];
				req[i].len = READ_CHUNK;
				req[i].off = (int64_t)off + (int64_t)i * READ_CHUNK;
			}
			if (xtc_aio_preadn(req, READS_AT_ONCE) != XTC_OK) {
				r->bad++;
				continue;
			}
			for (i = 0; i < READS_AT_ONCE; i++)
				if (req[i].res != (int64_t)READ_CHUNK ||
				    memcmp(r->bufs[i], buf + req[i].off,
				    READ_CHUNK) != 0)
					r->bad++;
		}
	(void)xtc_send(from, &r->bad, sizeof r->bad);
}

/* The front end hands each reader its job and collects the answers. */
static void
front_proc(void *arg)
{
	xtc_pid_t self = xtc_self();
	size_t n;
	void *m;
	int i;

	(void)arg;
	for (i = 0; i < 2; i++)
		if (xtc_send(readers[i].pid, &self, sizeof self) != XTC_OK)
			return;
	for (i = 0; i < 2; i++) {
		if (xtc_recv(&m, &n, XTC_FOREVER) != XTC_OK)
			return;
		xtc_free(m);
		front_replies++;
	}
}

/* A temporary file holding the first FILE_BYTES of buf; *fd stays open. */
static int
make_file(char *path, size_t cap, int *fd)
{
	size_t done = 0;

	if (xtc_fs_tmpdir(path, cap) != XTC_OK ||
	    xtc_strlcat(path, "/offload.XXXXXX", cap) >= cap ||
	    xtc_fs_mkstemp(path, fd) != XTC_OK)
		return XTC_E_IO;
	if (xtc_fs_pwrite(*fd, buf, FILE_BYTES, 0, &done) != XTC_OK ||
	    done != FILE_BYTES)
		return XTC_E_IO;
	return XTC_OK;
}

static void
file_reads(void)
{
	static const char *const name[2] = { "hot", "cold" };
	xtc_exec_opts_t eo = XTC_EXEC_OPTS_INIT;
	xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;
	xtc_exec_t *exec = NULL;
	xtc_loop_t *loop[N_FILE_LOOPS];
	unsigned hot_b = 0, hot_u = 0, front_b = 0, front_u = 0, dflt_b, dflt_u;
	int on[N_FILE_LOOPS], i, cap_rc, ok = 1;
	char path[2][600];

	eo.n_loops = N_FILE_LOOPS;
	for (i = 0; i < 2; i++) {
		readers[i].fd = -1;
		readers[i].passes = i == 0 ? HOT_PASSES : 1;
		if (make_file(path[i], sizeof path[i], &readers[i].fd) != XTC_OK)
			ok = 0;
	}
	if (!ok || xtc_exec_create(&eo, &exec) != XTC_OK) {
		check(0, "file reads: the files and the executor were made");
		return;
	}
	for (i = 0; i < N_FILE_LOOPS; i++)
		loop[i] = xtc_exec_loop(exec, i);

	/* The policy, set before xtc_exec_run, the natural call site.  The
	 * io-wq cap is XTC_E_NOSYS where the backend has no io-wq (all but
	 * io_uring); the value is still recorded and reads back. */
	(void)xtc_loop_set_aio_offload(loop[COLD_LOOP], 1);
	cap_rc = xtc_loop_set_iowq_workers(loop[HOT_LOOP], HOT_IOWQ_BOUND, 0);

	for (i = 0; i < 2 && ok; i++) {
		po.name = name[i];
		ok = xtc_proc_spawn(loop[HOT_LOOP + i], reader_proc, &readers[i],
		    &po, &readers[i].pid) == XTC_OK;
	}
	po.name = "front";
	if (!ok ||
	    xtc_proc_spawn(loop[FRONT_LOOP], front_proc, NULL, &po, NULL) !=
	        XTC_OK ||
	    xtc_exec_run(exec) != XTC_OK)
		ok = 0;

	/* Read the policy back, as an admin endpoint would report it. */
	for (i = 0; i < N_FILE_LOOPS; i++)
		if (xtc_loop_get_aio_offload(loop[i], &on[i]) != XTC_OK)
			on[i] = -1;
	(void)xtc_loop_get_iowq_workers(loop[HOT_LOOP], &hot_b, &hot_u);
	(void)xtc_loop_get_iowq_workers(loop[FRONT_LOOP], &front_b, &front_u);
	xtc_runtime_get_iowq_workers(&dflt_b, &dflt_u);
	xtc_exec_destroy(exec);
	for (i = 0; i < 2; i++) {
		(void)xtc_fs_close(readers[i].fd);
		(void)xtc_fs_unlink(path[i]);
	}
	if (verbose)
		printf("  hot loop's io-wq cap: %s\n", cap_rc == XTC_OK ?
		    "applied to its ring" : cap_rc == XTC_E_NOSYS ?
		    "recorded; no io-wq on this backend" : xtc_strerror(cap_rc));
	check(ok && on[FRONT_LOOP] == 0 && on[HOT_LOOP] == 0 &&
	        on[COLD_LOOP] == 1,
	    "file reads: only the cold-read loop takes the blocking pool");
	check((cap_rc == XTC_OK || cap_rc == XTC_E_NOSYS) &&
	        hot_b == HOT_IOWQ_BOUND && hot_u == 0 && front_b == dflt_b &&
	        front_u == dflt_u,
	    "file reads: the hot loop has its own io-wq cap, the front loop "
	    "the process default");
	check(front_replies == 2 && readers[0].bad == 0 && readers[1].bad == 0,
	    "file reads: every chunk came back intact on both loops");
}

int
main(int argc, char **argv)
{
	size_t i;

	if (argc > 1 && strcmp(argv[1], "-v") == 0) {
		verbose = 1;
	} else if (argc > 1) {
		printf("usage: %s [-v]\n"
		       "Places CPU work four ways next to a loop: preempted on "
		       "the loop, on a pinned thread behind a fence, on the "
		       "blocking pool, on a device; then file reads on loops "
		       "with a policy each.  -v prints host details.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	for (i = 0; i < BUF_BYTES; i++)
		buf[i] = (unsigned char)(i * 2654435761u >> 13);
	on_the_loop();
	never_yielding();
	on_a_thread();
	on_the_pool();
	on_a_device();
	file_reads();
	printf("%s\n", failures == 0 ? "OK" : "FAIL");
	return failures == 0 ? 0 : 1;
}
