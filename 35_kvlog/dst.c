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
 *      only a prefix (torn), a full disk (ENOSPC), a read that returns
 *      an older version of the bytes (stale), the store's own pessimal
 *      paths (buggify), a fault point that yields inside a put's
 *      write-to-fsync window.
 *   2. The crash: with the write-back cache and namespace models on, the
 *      simulator keeps only what each file's last fsync covered and
 *      undoes every create whose directory was not fsynced since
 *      (xtc_sim_io_ns_crash), as a power cut would.  On some seeds the
 *      sector model replaces the prefix: each 512-byte sector written
 *      since the last fsync survives or not on its own coin, the way a
 *      device reorders its writes.
 *   3. Recovery: each log is opened again, in a second simulated run.
 *      The recovered table must be exactly the table of the first N puts
 *      the writer attempted, for some N (nothing invented, nothing out of
 *      order), and N must cover every put the writer saw acknowledged.
 *      With torn writes on, the disk lies: a write reports success but
 *      persists a prefix, and the fsync makes the torn record durable.
 *      No log survives that without redundancy, so those seeds check
 *      only the first half: nothing wrong comes back.  The store refuses
 *      a log with a torn record in the middle, and a writer that reopens
 *      one whose last record is torn goes on from where it now ends, so a
 *      put lost there must stay lost.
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

#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE 1 /* macOS: mkdtemp under -std=c11 */
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h> /* mkdtemp: macOS declares it here */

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
	int enospc, stale, sectors, eio_applied;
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
	uint64_t durable;          /* the simulator's fsync frontier */
	int reopens, reopen_bad;   /* mid-run reopens; a reopen lost puts */
	int synced_bytes;          /* the writer's own: acked puts x KV_REC */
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

/* Over the sweep: what the fault classes actually did.  A class that
 * never fired is a gap in the sweep, not a pass. */
static uint64_t sectors_reverted, window_fires;
static int buggify_on, reopens, resumed, refused;

static uint64_t
mix(uint64_t x)
{
	x += 0x9E3779B97F4A7C15ULL;
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
	x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
	return x ^ (x >> 31);
}

/* The seed's fault mix, drawn from the simulator's own application
 * stream before the run: xtc_sim_activate seeds the streams without
 * running anything, and xtc_sim_exec_run seeds them again from the same
 * seed when the run starts. */
static void
pick_faults(uint64_t seed)
{
	uint64_t r;

	xtc_sim_activate(seed ^ 0xfa017ULL);
	r = xtc_sim_rand(UINT64_MAX);
	f.crash_ns = (int64_t)xtc_sim_rand((uint64_t)(40 * MS));
	xtc_sim_deactivate();
	f.eio = (r & 3) == 0;
	f.torn = (r >> 2 & 3) == 0;
	f.buggify = (r >> 4 & 1) != 0;
	f.window = (r >> 5 & 1) != 0;
	f.swizzle = (r >> 6 & 3) == 0;
	f.enospc = (r >> 8 & 7) == 0;
	f.stale = (r >> 11 & 7) == 0;
	f.sectors = (r >> 14 & 3) == 0;
	f.eio_applied = f.eio && (r >> 16 & 1) != 0;
}

/* ---- the workload ------------------------------------------------- */

static void
writer_proc(void *arg)
{
	struct writer *me = arg;
	struct kv kv;
	int i, key, acked_on_fd = 0;
	uint64_t val;

	if (kv_open(&kv, me->path) != XTC_OK)
		return;
	for (i = 0; i < N_PUTS; i++) {
		/* The application's draws come from their own stream, so
		 * adding one never moves the schedule. */
		key = (int)xtc_sim_rand(KV_KEYS);
		val = ((uint64_t)(me - w) << 32) |
		    ((uint64_t)me->reopens << 16) | (uint64_t)i;
		me->key[i] = key;
		me->val[i] = val;
		me->attempted = (uint64_t)i + 1;
		if (kv_put(&kv, key, val) != XTC_OK)
			break; /* fail-stop: the store refuses until reopened */
		me->acked++;
		acked_on_fd = 1;
		/* Now and then the writer closes its log and opens it again,
		 * so a replay runs mid-workload, under the same faults, and
		 * the store must come back with every put so far.  A fresh
		 * draw per put (xtc_sim_fault), from the fault stream, so the
		 * reopen never moves the schedule's own draws. */
		if (xtc_sim_fault(30)) {
			(void)kv_close(&kv);
			/* A torn write reports success: on those seeds the
			 * replay may stop short of the acknowledged puts. */
			int orc = kv_open(&kv, me->path);
			/* An injected EIO can fail the open itself: the
			 * writer stops, as a server would refuse to start,
			 * and the crash recovery below checks the log. */
			if (orc != XTC_OK)
				return;
			if (!f.torn && kv.seq != (uint64_t)me->acked) {
				if (verbose)
					printf("  writer %d reopen: %s, seq %llu, acked "
					       "%d, torn %d\n",
					    (int)(me - w), xtc_strerror(orc),
					    (unsigned long long)kv.seq, me->acked,
					    kv.torn);
				me->reopen_bad = 1;
				return;
			}
			me->reopens++;
			acked_on_fd = 0;
			/* A torn record ended the log early.  Go on from
			 * there: none of the puts it lost may come back. */
			if (kv.seq != (uint64_t)me->acked) {
				me->acked = (int)kv.seq;
				me->attempted = kv.seq;
				i = (int)kv.seq - 1;
				resumed++;
			}
		}
	}
	/* The simulator's view of what an fsync covered on this fd must
	 * reach every acknowledged record.  The frontier belongs to the
	 * descriptor, and a mid-run reopen starts a new one, through which
	 * nothing has been synced until a put is acknowledged on it: before
	 * that it has no frontier of this log's to compare, so the check
	 * waits for one.  A torn write can leave the record whole in the
	 * writer's mind and short on disk, so those seeds skip it too. */
	me->durable = xtc_sim_io_durable_end(kv.fd);
	me->synced_bytes = f.torn || !acked_on_fd ? 0 : (int)kv.end;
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

	struct kv again;

	me->recover_rc = kv_open(&me->recovered, me->path);
	if (me->recover_rc != XTC_OK)
		return;
	(void)kv_close(&me->recovered);
	/* An open must leave every put it found for the next one. */
	if (kv_open(&again, me->path) != XTC_OK ||
	    again.seq != me->recovered.seq)
		me->reopen_bad = 1;
	else
		(void)kv_close(&again);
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
	/* Count mode (below) records a nondeterministic call instead of
	 * aborting on it; a run that made one cannot be trusted to replay. */
	if (rc == XTC_OK && xtc_sim_nondeterminism_count() != 0)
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

		if (me->reopen_bad) {
			(void)snprintf(o->why, sizeof o->why,
			    "writer %d: a reopen lost puts", i);
			return -1;
		}
		/* Only a disk that lied leaves a log the store refuses.  What
		 * it read up to the bad record must be right all the same. */
		if (f.torn && me->recover_rc == XTC_E_IO) {
			refused++;
		} else if (me->recover_rc != XTC_OK) {
			(void)snprintf(o->why, sizeof o->why,
			    "writer %d: recovery failed: %s", i,
			    xtc_strerror(me->recover_rc));
			return -1;
		}
		n = r->seq;
		if (me->durable < (uint64_t)me->synced_bytes) {
			(void)snprintf(o->why, sizeof o->why,
			    "writer %d: the fsync frontier %llu is short of the "
			    "%d acknowledged bytes",
			    i, (unsigned long long)me->durable, me->synced_bytes);
			return -1;
		}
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
	if (f.enospc)
		xtc_sim_io_enospc_enable(20);
	if (f.stale)
		xtc_sim_io_stale_enable(50);
	if (f.eio_applied)
		xtc_sim_io_ns_eio_applied_enable(500);
	if (f.sectors)
		(void)xtc_sim_io_sector_crash_enable(1, 500);
}

static void
faults_off(void)
{
	xtc_sim_io_enospc_enable(0);
	xtc_sim_io_stale_enable(0);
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
	/* Coverage, read before the knobs are reset: did the window's
	 * fault point fire, did the buggify site turn on. */
	window_fires += xtc_sim_fault_point_fires("kvlog.put.window");
	/* The store has one fault point; a crash before the first put
	 * reaches it leaves the table empty. */
	if (f.window && xtc_sim_fault_points_seen() > 1)
		o->rc = XTC_E_INTERNAL;
	buggify_on += xtc_sim_buggify_active_count();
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
	for (i = 0; i < N_WRITERS && f.sectors; i++)
		sectors_reverted +=
		    (uint64_t)xtc_sim_io_sector_reverted(w[i].path, NULL);
	(void)xtc_sim_io_sector_crash_enable(0, 0);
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
		reopens += w[i].reopens;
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
	/* Count, do not abort, on a nondeterministic call: the harness then
	 * reports the seed with the others (sim_run checks the count). */
	xtc_sim_strict(0);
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
	if (fails == 0 && count >= 40) {
		printf("  faults that fired: %llu window yields, buggify on in "
		       "%d run(s), %llu sectors reverted by the crash, %d "
		       "mid-run reopens, %d of them of a log a torn record "
		       "cut short, %d logs refused\n",
		    (unsigned long long)window_fires, buggify_on,
		    (unsigned long long)sectors_reverted, reopens, resumed,
		    refused);
		if (window_fires == 0 || buggify_on == 0 ||
		    sectors_reverted == 0 || reopens == 0) {
			printf("FAIL: a fault class never fired: the sweep "
			       "tested less than it claims\n");
			fails = 1;
		}
	}
	return fails == 0 ? 0 : 1;
}
