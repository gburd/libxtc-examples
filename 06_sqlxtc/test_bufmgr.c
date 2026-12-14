/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_bufmgr.c
 *	In-process test of the cooling buffer manager.  A worker
 *	process allocates far more pages than the resident pool holds --
 *	forcing the cool -> write-out -> evict cycle -- while
 *	the page-provider process concurrently cools and flushes.  Every
 *	page is then fixed back and its content verified, proving that
 *	evicted pages were written and reloaded intact and that the
 *	concurrent state machine never corrupts a frame.  No daemon.
 */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/syscall.h>
#endif

#include "bufmgr.h"
#include "xtc.h"
#include "xtc_loop.h"
#include "xtc_proc.h"
#include "t_tmp.h"

#define N_PAGES   200
#define N_FRAMES  16
#define PAGE_SZ   4096

static bm_t       *g_bm;
static bm_pid_t    g_pid[N_PAGES];
static int g_result; /* 0 = not run, 1 = pass, -1 = fail */

/* page content: [u64 pid][u64 k][fill byte at 100..] */
static void
fill_page(void *p, bm_pid_t pid, uint64_t k)
{
	uint64_t *u = p;
	u[0] = pid;
	u[1] = k;
	((unsigned char *)p)[100] = (unsigned char)(k & 0xff);
	((unsigned char *)p)[PAGE_SZ - 1] = (unsigned char)((k >> 8) & 0xff);
}
static int
check_page(const void *p, bm_pid_t pid, uint64_t k)
{
	const uint64_t *u = p;
	return u[0] == pid && u[1] == k &&
	    ((const unsigned char *)p)[100] == (unsigned char)(k & 0xff) &&
	    ((const unsigned char *)p)[PAGE_SZ - 1] == (unsigned char)((k >> 8) & 0xff);
}

static void
worker_proc(void *arg)
{
	int k, ok = 1;
	bm_frame_t *f;
	(void)arg;

	/* Allocate N_PAGES pages into a pool of N_FRAMES: forces eviction. */
	for (k = 0; k < N_PAGES; k++) {
		if (bm_alloc_pid(g_bm, &f, &g_pid[k]) != XTC_OK) { ok = 0; break; }
		fill_page(bm_page(f), g_pid[k], (uint64_t)k);
		bm_unfix(g_bm, f, 1);                 /* dirty */
	}

	/* Fix every page back -- most were evicted, so they reload from the
	 * backing file -- and verify content survived the round trip. */
	for (k = 0; ok && k < N_PAGES; k++) {
		if (bm_fix_pid(g_bm, g_pid[k], &f) != XTC_OK) { ok = 0; break; }
		if (!check_page(bm_page(f), g_pid[k], (uint64_t)k)) ok = 0;
		bm_unfix(g_bm, f, 0);
	}

	/* Re-touch a hot working set repeatedly: exercises HOT hits and
	 * COOL rescues against the concurrent provider. */
	for (k = 0; ok && k < 500; k++) {
		int idx = k % 12;
		if (bm_fix_pid(g_bm, g_pid[idx], &f) != XTC_OK) { ok = 0; break; }
		if (!check_page(bm_page(f), g_pid[idx], (uint64_t)idx)) ok = 0;
		bm_unfix(g_bm, f, (k & 1));            /* sometimes dirty */
	}

	xtc_atomic_store_i32(&g_result, ok ? 1 : -1, xtc_mo_seq_cst);
	bm_provider_stop(g_bm);                        /* let the loop drain */
}

#if defined(__linux__)
/* The NUMA node page p is on (move_pages query), -1 when unknown. */
static int
node_of(void *p)
{
	void *pages[1];
	int st[1] = { -1 };

	pages[0] = p;
	if (syscall(SYS_move_pages, 0, 1UL, pages, NULL, st, 0) != 0)
		return -1;
	return st[0];
}
#endif

/*
 * An interleaved pool puts frames on every node: allocate as many
 * pages as the pool has frames, write each, and count the nodes their
 * pages are on.  Linux with two nodes or more; elsewhere a skip.
 */
static int
check_interleave(void)
{
#if defined(__linux__)
	bm_opts_t bo = BM_OPTS_DEFAULT;
	bm_t *bm = NULL;
	bm_frame_t *f;
	bm_pid_t pid;
	char path[256]; t_tmpl(path, sizeof path, "sqlxtc-bm-numa");
	int fd, k, seen[8] = { 0 }, nodes = 0, n;

	if (xtc_numa_nnodes() < 2) {
		printf("  skip interleaved pool: one NUMA node\n");
		return 0;
	}
	fd = mkstemp(path);
	if (fd < 0) { perror("mkstemp"); return 1; }
	close(fd);
	bo.path = path;
	bo.page_size = PAGE_SZ;
	bo.n_frames = N_FRAMES;
	bo.numa = BM_NUMA_INTERLEAVE;
	if (bm_create(&bo, &bm) != XTC_OK) { fprintf(stderr, "bm_create\n"); return 1; }
	for (k = 0; k < N_FRAMES; k++) {
		if (bm_alloc_pid(bm, &f, &pid) != XTC_OK) break;
		fill_page(bm_page(f), pid, (uint64_t)k);
		n = node_of(bm_page(f));
		if (n >= 0 && n < 8 && seen[n]++ == 0)
			nodes++;
		bm_unfix(bm, f, 0);
	}
	bm_destroy(bm);
	unlink(path);
	if (nodes < 2) {
		fprintf(stderr, "FAIL: an interleaved pool's frames are on %d "
		    "node(s)\n", nodes);
		return 1;
	}
	printf("  ok   interleaved pool: frames on %d NUMA nodes\n", nodes);
#endif
	return 0;
}

/* The eviction workload, with the pool placed as numa/huge say. */
static int
run_pool(int numa, int huge)
{
	xtc_loop_t *loop = NULL;
	xtc_proc_opts_t opts = XTC_PROC_OPTS_INIT;
	bm_opts_t bo = BM_OPTS_DEFAULT;
	xtc_pid_t w, pp;
	bm_stats_t st;
	char path[256]; t_tmpl(path, sizeof path, "sqlxtc-bm-test");
	int fd;

	fd = mkstemp(path);
	if (fd < 0) { perror("mkstemp"); return 1; }
	close(fd);

	bo.path = path;
	bo.page_size = PAGE_SZ;
	bo.n_frames = N_FRAMES;
	bo.cool_pct = 25;
	bo.numa = (uint8_t)numa;
	bo.huge = (uint8_t)huge;
	if (bm_create(&bo, &g_bm) != XTC_OK) { fprintf(stderr, "bm_create\n"); return 1; }

	xtc_atomic_store_i32(&g_result, 0, xtc_mo_seq_cst);
	if (xtc_loop_create(&loop) != XTC_OK) return 1;
	if (bm_provider_spawn(g_bm, loop, 1LL * 1000 * 1000, &pp) != XTC_OK) return 1;
	opts.name = "worker";
	if (xtc_proc_spawn(loop, worker_proc, NULL, &opts, &w) != XTC_OK) return 1;
	if (xtc_loop_run(loop) != XTC_OK) { fprintf(stderr, "loop_run\n"); return 1; }
	xtc_loop_destroy(loop);

	bm_get_stats(g_bm, &st);
	bm_destroy(g_bm);
	unlink(path);

	if (xtc_atomic_load_i32(&g_result, xtc_mo_seq_cst) != 1) {
		fprintf(stderr, "FAIL: workload result=%d\n",
		    xtc_atomic_load_i32(&g_result, xtc_mo_seq_cst));
		return 1;
	}
	if (st.resident > N_FRAMES) {
		fprintf(stderr, "FAIL: resident %llu > pool %d\n",
		    (unsigned long long)st.resident, N_FRAMES);
		return 1;
	}
	if (st.evicted == 0 || st.cooled == 0 || st.loads == 0) {
		fprintf(stderr, "FAIL: eviction cycle did not run "
		    "(cooled=%llu evicted=%llu loads=%llu)\n",
		    (unsigned long long)st.cooled, (unsigned long long)st.evicted,
		    (unsigned long long)st.loads);
		return 1;
	}
	if (st.flushed == 0) {
		fprintf(stderr, "FAIL: no dirty pages were written before eviction\n");
		return 1;
	}

	printf("  ok   %d pages cycled through a %d-frame pool (numa %d, "
	    "huge %d); all content survived eviction + reload\n", N_PAGES,
	    N_FRAMES, numa, huge);
	printf("  ok   cooling-stage eviction "
	    "(hits=%llu rescues=%llu loads=%llu cooled=%llu flushed=%llu "
	    "evicted=%llu resident=%llu)\n",
	    (unsigned long long)st.hits, (unsigned long long)st.rescues,
	    (unsigned long long)st.loads, (unsigned long long)st.cooled,
	    (unsigned long long)st.flushed, (unsigned long long)st.evicted,
	    (unsigned long long)st.resident);
	return 0;
}

int
main(void)
{
	if (run_pool(BM_NUMA_OFF, 0) != 0 || run_pool(BM_NUMA_LOCAL, 0) != 0 ||
	    run_pool(BM_NUMA_INTERLEAVE, 1) != 0 || check_interleave() != 0)
		return 1;
	printf("All sqlxtc buffer-manager tests passed.\n");
	return 0;
}
