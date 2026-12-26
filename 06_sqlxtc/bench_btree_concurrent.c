/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * examples/06_sqlxtc/bench_btree_concurrent.c
 *	Cross-loop READ-SCALING benchmark for the shared B-link tree.
 *
 *	The measure-first gate for the Optimistic-Lock-Coupling work
 *	(PLAN.md "sqlxtc concurrency & indexing research track", item 1).
 *	sqlxtc's btree readers descend the tree taking a SHARED
 *	fiber-yielding content latch (xtc_arwlock) at each frame -- and a
 *	shared-latch acquire/release is still a WRITE to the latch word,
 *	so under cross-loop concurrency it can be the read-scalability
 *	wall OLC would remove (readers become version-validated, taking
 *	NO shared write on the descent path).
 *
 *	This does NOT prove OLC is worth it; it MEASURES whether the
 *	premise holds on this fiber runtime.  It warms a tree of N_KEYS,
 *	then runs a fixed wall-clock window of PURE random-key lookups
 *	from R reader fibers spread across L loops, sweeping L = 1, 2, 4,
 *	8 (one loop per core is the intended deployment).  It reports
 *	reads/sec and ns/read at each L.
 *
 *	Read the SCALING, not the absolute number:
 *	  - throughput ~linear in L  => the shared latch is NOT the wall;
 *	    OLC would buy little on this runtime -- do not build it.
 *	  - throughput plateaus / degrades as L grows => reads contend on
 *	    a shared write (the per-frame latch is the prime suspect);
 *	    OLC is worth building, and this is its before-number.
 *	The whole tree is read-only during the window (no writers), so any
 *	non-scaling is contention on the READ path itself, not on splits.
 *
 *	Usage: bench_btree_concurrent [n_keys] [lookups_per_reader]
 *	           [loops numa huge [loop_node build_node]]
 *	       (default 50000 keys, 2000000 lookups, the 1-8 loop sweep)
 *
 *	With loops given, one point is run instead of the sweep, with each
 *	loop pinned to its own core and the loops alternating between NUMA
 *	nodes (loop 0 on node 0, loop 1 on node 1, ...), so the readers sit
 *	on every socket.  numa is the pool's placement (off, local or
 *	interleave: bm_opts_t.numa) and huge 1 puts it on huge pages; the
 *	tree is built by the main thread pinned on node 0, so with numa off
 *	every page is on node 0, the first-touch outcome of a pool one
 *	thread loaded.  The pool is sized to hold the whole tree.
 *	loop_node N puts every loop on node N instead of alternating, and
 *	build_node B builds the tree from node B, so a run can read a
 *	pool that is all local or all remote to its readers.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "xtc.h"
#include "xtc_exec.h"
#include "xtc_proc.h"
#include "xtc_thread.h"
#include "bufmgr.h"
#include "btree.h"
#include "t_tmp.h"

#define PAGE_SZ    4096
#define N_FRAMES   4096          /* large enough to hold the whole warm set */
#define MAX_LOOPS  8
#define READERS_PER_LOOP 4
#define MAX_PIN    512

/* Pinned mode: the CPU each loop runs on, and how many loops pinned. */
static int g_pin_cpu[MAX_PIN];
static int g_pin_n;
static int g_pinned;

static bm_t   *g_bm;
static bt_t   *g_bt;
static long    g_n_keys;
static long    g_iters_per_reader;    /* fixed lookup budget per reader */
static int g_go;                      /* release readers together */
static long long g_reads;             /* total lookups performed */
static long long g_hits;              /* lookups that found the key */
static int g_readers_left; /* readers still running (last stops provider) */

static void
mkkey(long i, char *k)
{
	/* Fixed-width so key comparison cost is uniform across the sweep. */
	snprintf(k, 24, "k%010ld", i);
}

/* Reader fiber: perform a FIXED budget of random-key lookups, then
 * exit.  Wall time is measured by the host around xtc_exec_run, so no
 * on-loop timer fiber is needed (which would be starved by the
 * busy-yielding readers on a saturated loop -- itself a real runtime
 * observation, but not what this bench is measuring).  The last reader
 * to finish stops the buffer-manager provider so the run quiesces. */
static void
reader_proc(void *arg)
{
	uint64_t rng = (uint64_t)(uintptr_t)arg * 0x9E3779B97F4A7C15ull + 1;
	char k[24], buf[40];
	uint16_t vl;
	long long local_reads = 0, local_hits = 0;
	long i;

	while (!xtc_atomic_load_i32(&g_go, xtc_mo_acquire) ||
	    xtc_atomic_load_i32(&g_pinned, xtc_mo_acquire) < g_pin_n)
		xtc_yield();

	for (i = 0; i < g_iters_per_reader; i++) {
		long idx;
		rng = rng * 6364136223846793005ull + 1442695040888963407ull;
		idx = (long)((rng >> 33) % (uint64_t)g_n_keys);
		mkkey(idx, k);
		if (bt_lookup(g_bt, k, (uint16_t)strlen(k), buf,
		    sizeof buf, &vl) == XTC_OK)
			local_hits++;
		local_reads++;
		if ((i & 63) == 63)
			xtc_yield();   /* stay cooperative */
	}

	xtc_atomic_fetch_add_llong(&g_reads, local_reads, xtc_mo_relaxed);
	xtc_atomic_fetch_add_llong(&g_hits, local_hits, xtc_mo_relaxed);
	if (xtc_atomic_fetch_sub_i32(&g_readers_left, 1, xtc_mo_acq_rel) == 1)
		bm_provider_stop(g_bm);   /* last reader releases the provider */
}

/* Pinned mode: move this loop's thread to its CPU, then let the
 * readers go once every loop is in place. */
static void
pin_proc(void *arg)
{
	int i = (int)(intptr_t)arg;

	if (xtc_thread_set_cpus(&g_pin_cpu[i], 1) != XTC_OK)
		fprintf(stderr, "pin loop %d to cpu %d failed\n", i,
		    g_pin_cpu[i]);
	xtc_atomic_fetch_add_i32(&g_pinned, 1, xtc_mo_acq_rel);
}

/* The first core of node n (pin_plan's census), or -1. */
static int g_node_first[2] = { -1, -1 };

/* Choose g_pin_cpu: one CPU per physical core, alternating nodes, or
 * all on node only_node when it is 0 or 1. */
static int
pin_plan(int nloops, int only_node)
{
	static xtc_topology_cpu_t t[MAX_PIN];
	int per[2][MAX_PIN], cnt[2] = { 0, 0 }, n, i;

	t[0].size = sizeof t[0];
	n = xtc_topology(t, MAX_PIN);
	for (i = 0; i < n && i < MAX_PIN; i++)
		if (t[i].core == t[i].cpu && t[i].node >= 0 && t[i].node < 2)
			per[t[i].node][cnt[t[i].node]++] = t[i].cpu;
	if (cnt[0] == 0)
		return -1;
	g_node_first[0] = per[0][0];
	g_node_first[1] = cnt[1] > 0 ? per[1][0] : -1;
	if (only_node == 1 && cnt[1] == 0)
		return -1;
	for (i = 0; i < nloops; i++) {
		int node = cnt[1] > 0 ? i % 2 : 0;
		int k = cnt[1] > 0 ? i / 2 : i;
		if (only_node == 0 || only_node == 1) {
			node = only_node;
			k = i;
		}
		if (k >= cnt[node])
			return -1;
		g_pin_cpu[i] = per[node][k];
	}
	g_pin_n = nloops;
	return 0;
}

/* Run one sweep point: `nloops` loops, READERS_PER_LOOP readers each,
 * each reader doing a FIXED lookup budget.  Times the whole run from
 * the host thread and returns reads/sec. */
static double
run_point(int nloops)
{
	xtc_exec_t *e = NULL;
	int readers = nloops * READERS_PER_LOOP;
	int64_t t0, t1;
	int i;

	xtc_atomic_store_i32(&g_go, 0, xtc_mo_seq_cst);
	xtc_atomic_store_llong(&g_reads, 0, xtc_mo_seq_cst);
	xtc_atomic_store_llong(&g_hits, 0, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_readers_left, readers, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_pinned, 0, xtc_mo_seq_cst);

	if (xtc_exec_create(&(xtc_exec_opts_t){
	    .size = sizeof(xtc_exec_opts_t), .n_loops = nloops }, &e) != XTC_OK)
		return -1;
	/* The buffer-manager provider proc lives on loop 0. */
	if (bm_provider_spawn(g_bm, xtc_exec_loop(e, 0), 1LL * 1000 * 1000,
	    NULL) != XTC_OK)
		return -1;
	for (i = 0; i < g_pin_n; i++)
		(void)xtc_proc_spawn(xtc_exec_loop(e, i), pin_proc,
		    (void *)(intptr_t)i, NULL, NULL);
	for (i = 0; i < readers; i++)
		(void)xtc_proc_spawn(xtc_exec_loop(e, i % nloops), reader_proc,
		    (void *)(intptr_t)(i + 1), NULL, NULL);

	t0 = xtc_clock_mono();
	xtc_atomic_store_i32(&g_go, 1, xtc_mo_release);          /* release */
	(void)xtc_exec_run(e);                                   /* blocks */
	t1 = xtc_clock_mono();
	xtc_exec_destroy(e);

	{
		long long reads =
		    xtc_atomic_load_llong(&g_reads, xtc_mo_seq_cst);
		double secs = (double)(t1 - t0) / 1e9;
		return secs > 0 ? (double)reads / secs : 0.0;
	}
}

int
main(int argc, char **argv)
{
	bm_opts_t bo = BM_OPTS_DEFAULT;
	char path[256];
	int fd, i;
	long n = argc > 1 ? atol(argv[1]) : 50000;
	long iters = argc > 2 ? atol(argv[2]) : 2000000;
	const int sweep[] = { 1, 2, 4, 8 };
	double base = 0.0;
	int one = argc > 3 ? atoi(argv[3]) : 0;

	g_n_keys = n < 1 ? 1 : n;
	g_iters_per_reader = iters < 1 ? 1 : iters;
	if (one > 0) {
		const char *numa = argc > 4 ? argv[4] : "off";
		int build_cpu;

		bo.numa = strcmp(numa, "local") == 0 ? BM_NUMA_LOCAL :
		    strcmp(numa, "interleave") == 0 ? BM_NUMA_INTERLEAVE :
		    BM_NUMA_OFF;
		int loop_node = argc > 6 ? atoi(argv[6]) : -1;
		int build_node = argc > 7 ? atoi(argv[7]) : -1;

		bo.huge = argc > 5 && atoi(argv[5]) != 0;
		if (one > MAX_PIN || pin_plan(one, loop_node) != 0) {
			fprintf(stderr, "cannot place %d loops\n", one);
			return 1;
		}
		build_cpu = g_pin_cpu[0];
		if ((build_node == 0 || build_node == 1) &&
		    g_node_first[build_node] >= 0)
			build_cpu = g_node_first[build_node];
		(void)xtc_thread_set_cpus(&build_cpu, 1);
		printf("# pinned: %d loops on node %s, built on cpu %d, numa %s, "
		    "huge %d\n", one, loop_node == 0 ? "0" : loop_node == 1 ?
		    "1" : "0 and 1 alternating", build_cpu, numa, bo.huge);
	}

	t_tmpl(path, sizeof path, "sqlxtc-btree-bench");   /* under TMPDIR */
	fd = mkstemp(path);
	if (fd < 0) { perror("mkstemp"); return 1; }
	close(fd);
	bo.path = path; bo.page_size = PAGE_SZ; bo.n_frames = N_FRAMES;
	/* About 100 keys fit a page; leave room so nothing is evicted. */
	if ((long)bo.n_frames < g_n_keys / 40 + 1024)
		bo.n_frames = (uint32_t)(g_n_keys / 40 + 1024);
	bo.cool_pct = 25;
	if (bm_create(&bo, &g_bm) != XTC_OK) { fprintf(stderr, "bm_create\n"); return 1; }
	if (bt_open(g_bm, &g_bt) != XTC_OK) { fprintf(stderr, "bt_open\n"); return 1; }

	/* Warm the tree: insert every key (single-threaded, off a loop --
	 * bt_insert works standalone; no provider needed for the warm-up
	 * because the small warm set stays resident). */
	{
		char k[24], v[32];
		for (i = 0; i < g_n_keys; i++) {
			mkkey(i, k);
			snprintf(v, sizeof v, "v%010d", i);
			if (bt_insert(g_bt, k, (uint16_t)strlen(k), v,
			    (uint16_t)strlen(v)) != XTC_OK) {
				fprintf(stderr, "warm insert failed at %d\n", i);
				return 1;
			}
		}
	}

	{
		bt_stats_t ts;
		bt_get_stats(g_bt, &ts);
		printf("# warm tree: %ld keys, height=%llu\n", g_n_keys,
		    (unsigned long long)ts.height);
	}
	printf("# read-scaling sweep (%ld lookups/reader, %d readers/loop, "
	    "pure random lookups, read-only tree)\n", g_iters_per_reader,
	    READERS_PER_LOOP);
	printf("# loops   reads/sec      ns/read   scaling(x vs 1 loop)  "
	    "efficiency\n");

	for (i = 0; i < (int)(sizeof sweep / sizeof sweep[0]); i++) {
		int L = one > 0 ? one : sweep[i];
		double rps;
		if (one == 0 && L > MAX_LOOPS) break;
		if (one > 0 && i > 0) break;
		rps = run_point(L);
		if (rps < 0) { fprintf(stderr, "run_point(%d) failed\n", L); return 1; }
		if (i == 0) base = rps;
		printf("  %4d  %12.0f  %10.2f  %14.2fx  %8.0f%%\n",
		    L, rps, rps > 0 ? 1e9 / rps : 0.0,
		    base > 0 ? rps / base : 0.0,
		    base > 0 ? 100.0 * (rps / base) / L : 0.0);
	}

	printf("#\n# READ THE SCALING COLUMN: efficiency near 100%% at L=8 "
	    "means reads scale\n# (the shared latch is not the wall -- OLC "
	    "would buy little here).  Efficiency\n# collapsing toward 100/L%% "
	    "means reads contend on a shared write (the per-frame\n# latch is "
	    "the prime suspect) -- OLC is worth building, and this is its "
	    "before-number.\n");

	{
		bm_stats_t st;
		bm_get_stats(g_bm, &st);
		printf("# pool %u frames, evicted %llu, loads %llu\n",
		    bo.n_frames, (unsigned long long)st.evicted,
		    (unsigned long long)st.loads);
	}
	bt_close(g_bt);
	bm_destroy(g_bm);
	unlink(path);
	return 0;
}
