/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/35_kvlog/dst.c -- a deterministic simulation test of the
 * key-value log: crash it at a seeded point, recover, and check that
 * every acknowledged put survived; then run the seed again and check
 * the two runs agree.
 *
 *   kvlog_dst [-v] [BASE [COUNT]]   run seeds BASE+1 .. BASE+COUNT
 *   kvlog_dst --replay SEED         run one seed
 *
 * One seed:
 *   1. Two writer procs, each with its own log, on two loops, put keys
 *      under the simulator (xtc_sim_exec_run): it interleaves the loops
 *      in a seeded order on this thread, against a virtual clock, and
 *      delays every file completion by a seeded latency.  A crash
 *      nemesis proc stops the whole run (xtc_exec_stop) at a seeded
 *      virtual time.  The seed also decides, swarm style, which fault
 *      classes are on: an fsync that fails (EIO), a write that persists
 *      only a prefix (torn), the store's own pessimal paths (buggify), a
 *      fault point that yields inside a put's write-to-fsync window.
 *   2. The crash: with the write-back cache and namespace models on, the
 *      simulator keeps only what each file's last fsync covered and
 *      undoes every create whose directory was not fsynced since
 *      (xtc_sim_io_ns_crash), as a power cut would.
 *   3. Recovery: each log is opened again, in a second simulated run.
 *      The recovered table must be exactly the table of the first N puts
 *      the writer attempted, for some N (nothing invented, nothing out of
 *      order), and N must cover every put the writer saw acknowledged.
 *      With torn writes on, the disk lies: a write reports success but
 *      persists a prefix, and the fsync makes the torn record durable.
 *      No log survives that without redundancy, so those seeds check
 *      only the first half: the checksum stops the replay at the torn
 *      record and nothing wrong comes back.
 *   4. Replay: the seed runs again from scratch and must give the same
 *      outcome: the same acknowledged puts and the same recovered logs.
 *
 * kv_open is written to the rule the namespace model enforces: a new
 * file's name is durable only once its directory is fsynced.  Planted
 * bug 2 (-DXTC_DST_INJECT_BUG=2) skips that fsync and the crash then
 * loses a log with acknowledged puts in it; planted bug 1 acknowledges
 * without the fsync.  `make check-plant` builds each and requires a
 * failing seed.
 *
 * Built against a library configured --with-io-backend=sim.  Against
 * any other build xtc_sim_exec_run returns XTC_E_NOSYS, and the harness
 * says so and exits 0.  Exit status: 0 every seed passed, 1 one failed.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <xtc.h>
#include <xtc_sim.h> /* experimental: named, not in <xtc.h> */

#include "kvlog.h"

#define MS (1000LL * 1000)
#define N_WRITERS 2
#define N_PUTS 64
#define MAX_STEPS 2000000L

/* The fault classes one seed runs with: a function of the seed only. */
struct faults {
	int eio, torn, buggify, window, swizzle;
	int64_t crash_ns;
};

/* One writer: its log and what it saw acknowledged. */
struct writer {
	char path[600];
	int acked;                 /* puts that returned XTC_OK */
	uint64_t attempted;        /* puts attempted, including the last */
	int key[N_PUTS];           /* put i's key and value */
	uint64_t val[N_PUTS];
	struct kv recovered;
	int recover_rc;
};

/* What one seed produced, for the replay check. */
struct outcome {
	int rc;
	int acked[N_WRITERS];
	uint64_t seq[N_WRITERS];
	uint64_t hash;
	char why[200];
};

static char dir[512];
static struct writer w[N_WRITERS];
static struct faults f;
static xtc_exec_t *exec_;
static int verbose;

static uint64_t
mix(uint64_t x)
{
	x += 0x9E3779B97F4A7C15ULL;
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
	x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
	return x ^ (x >> 31);
}

static void
pick_faults(uint64_t seed)
{
	uint64_t r = mix(seed);

	f.eio = (r & 3) == 0;
	f.torn = (r >> 2 & 3) == 0;
	f.buggify = (r >> 4 & 1) != 0;
	f.window = (r >> 5 & 1) != 0;
	f.swizzle = (r >> 6 & 3) == 0;
	f.crash_ns = (int64_t)((r >> 8) % (40 * MS));
}

/* ---- the workload ------------------------------------------------- */

static void
writer_proc(void *arg)
{
	struct writer *me = arg;
	struct kv kv;
	int i, key;
	uint64_t val;

	if (kv_open(&kv, me->path) != XTC_OK)
		return;
	for (i = 0; i < N_PUTS; i++) {
		/* The application's draws come from their own stream, so
		 * adding one never moves the schedule. */
		key = (int)xtc_sim_rand(KV_KEYS);
		val = ((uint64_t)(me - w) << 32) | (uint64_t)i;
		me->key[i] = key;
		me->val[i] = val;
		me->attempted = (uint64_t)i + 1;
		if (kv_put(&kv, key, val) != XTC_OK)
			break; /* fail-stop: the store refuses until reopened */
		me->acked++;
	}
	(void)kv_close(&kv);
}

/* The crash: stop the whole run at the seed's virtual time. */
static void
nemesis_proc(void *arg)
{
	(void)arg;
	(void)xtc_proc_sleep(f.crash_ns);
	(void)xtc_exec_stop(exec_);
}

static void
recover_proc(void *arg)
{
	struct writer *me = arg;

	me->recover_rc = kv_open(&me->recovered, me->path);
	if (me->recover_rc == XTC_OK)
		(void)kv_close(&me->recovered);
}

/* ---- one seed ------------------------------------------------------ */

/* Run procs fn(w[i]) for each writer on its own loop, plus the nemesis
 * when crash is set, under the simulator.  Returns xtc_sim_exec_run's
 * code. */
static int
sim_run(uint64_t seed, void (*fn)(void *), int crash)
{
	int i, rc;

	if ((rc = xtc_exec_create(&(xtc_exec_opts_t){
	         .size = sizeof(xtc_exec_opts_t), .n_loops = N_WRITERS },
	         &exec_)) != XTC_OK)
		return rc;
	for (i = 0; i < N_WRITERS; i++)
		if ((rc = xtc_proc_spawn(xtc_exec_loop(exec_, i), fn, &w[i],
		         NULL, NULL)) != XTC_OK)
			goto out;
	if (crash && (rc = xtc_proc_spawn(xtc_exec_loop(exec_, 0),
	                  nemesis_proc, NULL, NULL, NULL)) != XTC_OK)
		goto out;
	rc = xtc_sim_exec_run(exec_, seed, MAX_STEPS);
	if (rc == XTC_OK && xtc_sim_check(exec_) != XTC_OK)
		rc = XTC_E_INTERNAL;
out:
	xtc_exec_destroy(exec_);
	exec_ = NULL;
	return rc;
}

static uint64_t
fold(uint64_t h, uint64_t v)
{
	return mix(h ^ v);
}

/* The durability check, per writer: the recovered log is the first N
 * puts attempted, and (unless the disk lied) N covers every put that
 * was acknowledged. */
static int
verify(struct outcome *o)
{
	int64_t want[KV_KEYS];
	uint64_t n;
	int i, k;

	for (i = 0; i < N_WRITERS; i++) {
		const struct writer *me = &w[i];
		const struct kv *r = &me->recovered;

		if (me->recover_rc != XTC_OK) {
			(void)snprintf(o->why, sizeof o->why,
			    "writer %d: recovery failed: %s", i,
			    xtc_strerror(me->recover_rc));
			return -1;
		}
		n = r->seq;
		if (n > me->attempted ||
		    (!f.torn && n < (uint64_t)me->acked)) {
			(void)snprintf(o->why, sizeof o->why,
			    "writer %d: %d puts acknowledged, %llu attempted, "
			    "%llu recovered",
			    i, me->acked, (unsigned long long)me->attempted,
			    (unsigned long long)n);
			return -1;
		}
		for (k = 0; k < KV_KEYS; k++)
			want[k] = -1;
		for (k = 0; k < (int)n; k++)
			want[me->key[k]] = (int64_t)me->val[k];
		for (k = 0; k < KV_KEYS; k++)
			if (kv_get(r, k) != want[k]) {
				(void)snprintf(o->why, sizeof o->why,
				    "writer %d: key %d is %lld after %llu "
				    "puts, not %lld",
				    i, k, (long long)kv_get(r, k),
				    (unsigned long long)n, (long long)want[k]);
				return -1;
			}
		o->acked[i] = me->acked;
		o->seq[i] = n;
		for (k = 0; k < KV_KEYS; k++)
			o->hash = fold(o->hash, (uint64_t)kv_get(r, k));
	}
	return 0;
}

static void
faults_on(void)
{
	xtc_sim_io_wb_enable(1);
	xtc_sim_io_ns_enable(1);
	xtc_sim_io_faults_enable(10 * 1000, 500 * 1000, f.eio ? 20 : 0);
	if (f.torn)
		xtc_sim_io_corrupt_enable(20);
	if (f.buggify)
		xtc_sim_buggify_enable(300);
	if (f.window)
		xtc_sim_fault_points_enable(500);
	if (f.swizzle)
		xtc_sim_swizzle_enable(100);
}

static void
faults_off(void)
{
	xtc_sim_swizzle_disable();
	xtc_sim_fault_points_disable();
	xtc_sim_buggify_disable();
	xtc_sim_io_corrupt_disable();
	xtc_sim_io_faults_disable();
}

static void
run_seed(uint64_t seed, struct outcome *o)
{
	int i, rc;

	memset(o, 0, sizeof *o);
	memset(w, 0, sizeof w);
	pick_faults(seed);
	for (i = 0; i < N_WRITERS; i++)
		(void)snprintf(w[i].path, sizeof w[i].path, "%s/log%d", dir, i);
	faults_on();
	o->rc = sim_run(seed, writer_proc, 1);
	faults_off();
	if (o->rc != XTC_OK && o->rc != XTC_E_NOSYS) {
		(void)snprintf(o->why, sizeof o->why, "the run ended with %s",
		    xtc_strerror(o->rc));
		return;
	}
	if (o->rc == XTC_E_NOSYS)
		return;
	/* The power cut: lose what no fsync covered, then recover. */
	if ((rc = xtc_sim_io_ns_crash()) != XTC_OK) {
		o->rc = rc;
		(void)snprintf(o->why, sizeof o->why, "the crash model: %s",
		    xtc_strerror(rc));
		return;
	}
	xtc_sim_io_ns_enable(0);
	xtc_sim_io_wb_enable(0);
	if ((o->rc = sim_run(seed + 1, recover_proc, 0)) != XTC_OK) {
		(void)snprintf(o->why, sizeof o->why, "recovery ran with %s",
		    xtc_strerror(o->rc));
		return;
	}
	if (verify(o) != 0)
		o->rc = XTC_E_INTERNAL;
	for (i = 0; i < N_WRITERS; i++)
		(void)xtc_fs_unlink(w[i].path);
}

/* Run a seed twice; 0 when it passes and replays. */
static int
check_seed(const char *prog, uint64_t seed)
{
	struct outcome a, b;

	run_seed(seed, &a);
	if (a.rc == XTC_OK)
		run_seed(seed, &b);
	if (a.rc == XTC_OK && b.rc == XTC_OK &&
	    memcmp(a.acked, b.acked, sizeof a.acked) == 0 &&
	    memcmp(a.seq, b.seq, sizeof a.seq) == 0 && a.hash == b.hash) {
		if (verbose)
			printf("seed %llu (eio %d torn %d buggify %d window %d "
			       "swizzle %d, crash at %lld ms): acked %d+%d, "
			       "recovered %llu+%llu\n",
			    (unsigned long long)seed, f.eio, f.torn, f.buggify,
			    f.window, f.swizzle, (long long)(f.crash_ns / MS),
			    a.acked[0], a.acked[1], (unsigned long long)a.seq[0],
			    (unsigned long long)a.seq[1]);
		return 0;
	}
	printf("FAIL seed %llu: %s\n", (unsigned long long)seed,
	    a.rc != XTC_OK ? a.why :
	    b.rc != XTC_OK ? b.why :
	                     "the replay differs");
	printf("  replay: %s --replay %llu\n", prog, (unsigned long long)seed);
	return 1;
}

static int
usage(const char *prog, int rc)
{
	printf("usage: %s [-v] [BASE [COUNT]]\n"
	       "       %s --replay SEED\n"
	       "Crashes the key-value log at a seeded point under the "
	       "simulator, recovers, and checks every acknowledged put "
	       "survived; each seed runs twice and must replay.\n",
	    prog, prog);
	return rc;
}

int
main(int argc, char **argv)
{
	uint64_t base = 0, count = 200, i;
	struct outcome probe;
	int a = 1, fails = 0;

	if (a < argc && strcmp(argv[a], "--help") == 0)
		return usage(argv[0], 0);
	if (a < argc && strcmp(argv[a], "-v") == 0) {
		verbose = 1;
		a++;
	}
	if (a < argc && strcmp(argv[a], "--replay") == 0) {
		if (a + 2 != argc)
			return usage(argv[0], 2);
		base = strtoull(argv[a + 1], NULL, 0) - 1;
		count = 1;
		verbose = 1;
	} else {
		if (a < argc)
			base = strtoull(argv[a++], NULL, 0);
		if (a < argc)
			count = strtoull(argv[a++], NULL, 0);
		if (a != argc)
			return usage(argv[0], 2);
	}
	if (xtc_fs_tmpdir(dir, sizeof dir) != XTC_OK ||
	    xtc_strlcat(dir, "/kvlog_dst.XXXXXX", sizeof dir) >= sizeof dir ||
	    mkdtemp(dir) == NULL) {
		fprintf(stderr, "kvlog_dst: no temporary directory\n");
		return 1;
	}
	run_seed(base + 1, &probe);
	if (probe.rc == XTC_E_NOSYS) {
		printf("not a sim build (xtc_sim_exec_run: %s): link a "
		       "--with-io-backend=sim libxtc to simulate\n",
		    xtc_strerror(probe.rc));
		(void)xtc_fs_rmdir(dir);
		return 0;
	}
	for (i = 1; i <= count && fails == 0; i++)
		fails += check_seed(argv[0], base + i);
	(void)xtc_fs_rmdir(dir);
	if (fails == 0)
		printf("OK: %llu seeds, each crashed, recovered and replayed\n",
		    (unsigned long long)count);
	return fails == 0 ? 0 : 1;
}
