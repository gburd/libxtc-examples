/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_pool_size.c
 *	The buffer pool's size (KNOWN_ISSUES KI-009).  The bufmgr's own
 *	default is 256 pages (1 MiB), which costs a store of any real size
 *	several times its throughput, so sx_storage_open sizes the pool from
 *	the store unless its caller names a size.
 *
 *	  auto     a store of a known size, opened with n_frames 0: the pool
 *	           is a quarter of the store's page file and run files,
 *	           never below 256 pages, never above 1 GiB of them, and
 *	           never above a quarter of xtc_mem_max().  Checked at three
 *	           sizes: a fresh store (the floor), one whose quarter is
 *	           well above the floor (the rule), and a hot set claimed to
 *	           be far larger than any pool (the cap, through the same
 *	           arithmetic the open uses).
 *	  mem      a small memory figure injected: the pool follows a
 *	           quarter of IT, not of the store, and the open reports
 *	           which bound decided.  A figure too small even for a
 *	           quarter of 1 MiB still gets the 256-page floor.
 *	  warn     an explicit --storage-frames below the store's pages and
 *	           runs logs one line naming both sizes in pages AND the
 *	           value to pass, and only then: a pool at or above the
 *	           store says nothing.
 *	  hot      the hot set is the page file plus the run files, not the
 *	           WAL segments: a store whose log holds much more than its
 *	           runs is sized from the runs.
 *
 *	The run is bounded by alarm(300).
 */

#include <dirent.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "engine.h"
#include "xstore.h"
#include "t_tmp.h"

/*
 * The page size the engine's pool uses.  The engine takes the bufmgr's
 * default (it never sets bm_opts_t.page_size), so this mirrors
 * BM_OPTS_DEFAULT; sx_pool_frames divides SX_POOL_CAP, which is defined
 * in BYTES, by it, so an expectation written as a frame count is wrong
 * at any other page size (N-4).
 */
#define PAGE_SZ 4096u

static long
one(sx_db *h, const char *sql)
{
	sx_stmt *st = NULL;
	long n = -1;

	if (sx_prepare(h, sql, -1, &st, NULL) == SX_OK && sx_step(st) == SX_ROW)
		n = (long)sx_column_int64(st, 0);
	sx_finalize(st);
	return n;
}

/* Rows [0, n) of t, in transactions of 1000, with a 200-byte payload and
 * an indexed column, then a flush so the rows are in a run file. */
static void
load(const char *path, int n, unsigned int frames)
{
	char sql[400];
	sx_db *h = NULL;
	int i;

	CK(sx_storage_open(path, frames) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, g INTEGER, "
	    "v TEXT)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX tg ON t(g)", NULL) == SX_OK);
	for (i = 0; i < n; i++) {
		if (i % 1000 == 0)
			CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, %d, "
		    "'%0200d')", i, i % 97, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		if (i % 1000 == 999)
			CK(sx_exec(h, "COMMIT", NULL) == SX_OK);
	}
	if (n % 1000)
		CK(sx_exec(h, "COMMIT", NULL) == SX_OK);
	CK(sx_storage_checkpoint() == SX_OK);     /* the rows into a run */
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
}

/* The bytes of the page file and the run files, measured the way the
 * open measures them, so the test's expectation is independent of the
 * open's own figure. */
static uint64_t
hot_bytes(const char *path)
{
	char wal[400], p[800];
	struct stat sb;
	uint64_t total = 0;
	DIR *dh;
	struct dirent *e;

	if (stat(path, &sb) == 0 && S_ISREG(sb.st_mode))
		total = (uint64_t)sb.st_size;
	snprintf(wal, sizeof wal, "%s-wal", path);
	if ((dh = opendir(wal)) == NULL)
		return total;
	while ((e = readdir(dh)) != NULL) {
		if (strncmp(e->d_name, "rl-", 3) != 0)
			continue;
		snprintf(p, sizeof p, "%s/%s", wal, e->d_name);
		if (stat(p, &sb) == 0 && S_ISREG(sb.st_mode))
			total += (uint64_t)sb.st_size;
	}
	(void)closedir(dh);
	return total;
}

/* The pool the rule asks for, given a hot set and a memory cap: a
 * quarter of the smaller of them, capped at 1 GiB of frames and floored
 * at 256.  `mem` of 0 means the memory bound does not apply.  The floor
 * comes LAST, as the open applies it. */
static uint64_t
want_frames_mem(uint64_t hot, uint64_t mem)
{
	uint64_t w = hot / 4 / PAGE_SZ;

	if (mem > 0 && mem / 4 / PAGE_SZ < w)
		w = mem / 4 / PAGE_SZ;
	if (w > (1ull << 30) / PAGE_SZ)
		w = (1ull << 30) / PAGE_SZ;
	if (w < 256)
		w = 256;
	return w;
}

static uint64_t
want_frames(uint64_t hot)
{
	return want_frames_mem(hot, 0);
}

/*
 * An automatic open of `path`: the pool must be exactly what the rule
 * asks for, and the hot set the open measured must be the one the test
 * measures.  `what` names the case; `rows` is 0 for a fresh store.
 */
static void
check_auto(const char *path, int rows, const char *what)
{
	uint64_t hot = hot_bytes(path), want = want_frames(hot);
	unsigned int frames = 0;
	uint64_t got_hot = 0;
	sx_db *h = NULL;
	int automatic = 0;

	CK(sx_storage_open(path, 0) == SX_OK);
	sx_storage_pool(&frames, &got_hot, &automatic);
	CK(automatic == 1);
	CK(got_hot == hot);
	CK((uint64_t)frames == want);
	CK(frames >= 256);
	/* This host has far more than four times the store, so the store is
	 * the bound that decided (0 = SX_POOL_BY_STORE, 3 = the floor for a
	 * fresh store). */
	CK(sx_storage_pool_bound() == (want == 256 ? 3 : 0));
	if (rows > 0) {
		CK(sx_open(":memory:", &h) == SX_OK);
		CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, "
		    "g INTEGER, v TEXT)", NULL) == SX_OK);
		CK(one(h, "SELECT count(*) FROM t") == rows);
		sx_close(h);
	}
	CK(sx_storage_close() == SX_OK);
	printf("  auto (%s): hot %llu KiB -> %u pages (%llu KiB), want %llu\n",
	    what, (unsigned long long)(hot >> 10), frames,
	    (unsigned long long)((uint64_t)frames * PAGE_SZ >> 10),
	    (unsigned long long)want);
}

/*
 * The memory bound (REREVIEW-phaseb SF-4).  Before it the pool followed
 * the store alone, so a 1.3 GiB store chose a 325 MiB pool on any host,
 * and under a 256 MiB cgroup the open SUCCEEDED and the first table scan
 * was OOM-killed: the pool is allocated but untouched until a read needs
 * a frame.  With it the automatic size is a quarter of the memory cap
 * when that is smaller than a quarter of the store, and the open says
 * which bound decided.
 *
 * `mem` is the figure injected, `want_bound` the bound expected
 * (1 = memory, 3 = the floor).
 */
static void
check_mem(const char *path, uint64_t mem, int want_bound, const char *what)
{
	uint64_t hot = hot_bytes(path), want = want_frames_mem(hot, mem);
	unsigned int frames = 0;
	int automatic = 0;

	sx_storage_set_mem_max((int64_t)mem);
	CK(sx_storage_open(path, 0) == SX_OK);
	sx_storage_pool(&frames, NULL, &automatic);
	sx_storage_set_mem_max(0);
	CK(automatic == 1);
	CK((uint64_t)frames == want);
	CK(sx_storage_pool_bound() == want_bound);
	/* The point of the bound: the pool fits in the memory it was told
	 * about, where a quarter of the store would not. */
	CK((uint64_t)frames * PAGE_SZ <= mem);
	CK(want_frames(hot) > want || want == 256);
	CK(sx_storage_close() == SX_OK);
	printf("  mem (%s): cap %llu KiB, store %llu KiB -> %u pages "
	    "(%llu KiB), bound %d\n", what, (unsigned long long)(mem >> 10),
	    (unsigned long long)(hot >> 10), frames,
	    (unsigned long long)((uint64_t)frames * PAGE_SZ >> 10),
	    sx_storage_pool_bound());
}

/* The warning: a pool below the store's pages and runs logs one line
 * naming both sizes and the frames that would hold it; one at or above
 * the store logs nothing.  stderr is captured per open. */
static void
check_warn(const char *path, unsigned int frames, int expect,
    const char *what)
{
	char err[500], msg[1024];
	uint64_t hot = hot_bytes(path);
	unsigned int got = 0;
	int fd, saved, rc;
	ssize_t n;

	snprintf(err, sizeof err, "%s.err", path);
	fflush(stderr);
	saved = dup(2);
	if ((fd = open(err, O_WRONLY | O_CREAT | O_TRUNC, 0600)) >= 0) {
		dup2(fd, 2);
		close(fd);
	}
	rc = sx_storage_open(path, frames);
	fflush(stderr);
	dup2(saved, 2);
	close(saved);
	memset(msg, 0, sizeof msg);
	if ((fd = open(err, O_RDONLY)) >= 0) {
		n = read(fd, msg, sizeof msg - 1);
		(void)n;
		close(fd);
	}
	unlink(err);
	CK(rc == SX_OK);
	sx_storage_pool(&got, NULL, NULL);
	CK(got == frames);                    /* used as given */
	if (expect) {
		char need[64];
		CK(strstr(msg, "below this store's") != NULL);
		/* It names the pages the store holds, so the operator can
		 * size by them, and then names the value to pass (N-2), so
		 * nobody has to notice that the two are the same number. */
		snprintf(need, sizeof need, "%llu pages of rows and indexes",
		    (unsigned long long)((hot + PAGE_SZ - 1) / PAGE_SZ));
		CK(strstr(msg, need) != NULL);
		snprintf(need, sizeof need, "pass --storage-frames=%llu to "
		    "hold the store",
		    (unsigned long long)((hot + PAGE_SZ - 1) / PAGE_SZ));
		CK(strstr(msg, need) != NULL);
	} else {
		CK(strstr(msg, "storage-frames") == NULL);
	}
	if (rc == SX_OK)
		CK(sx_storage_close() == SX_OK);
	printf("  warn (%s, %u pages, hot %llu KiB): %s\n", what, frames,
	    (unsigned long long)(hot >> 10),
	    expect ? "warned" : "silent, as asked");
}

/* The hot set leaves the WAL segments out.  A store written in small
 * segments has far more log than runs; the pool must follow the runs. */
static void
check_hot_excludes_wal(const char *path)
{
	char wal[400], p[800];
	uint64_t hot = hot_bytes(path), segs = 0;
	struct stat sb;
	DIR *dh;
	struct dirent *e;

	snprintf(wal, sizeof wal, "%s-wal", path);
	CK((dh = opendir(wal)) != NULL);
	if (dh == NULL)
		return;
	while ((e = readdir(dh)) != NULL) {
		if (strncmp(e->d_name, "wal-", 4) != 0)
			continue;
		snprintf(p, sizeof p, "%s/%s", wal, e->d_name);
		if (stat(p, &sb) == 0)
			segs += (uint64_t)sb.st_size;
	}
	(void)closedir(dh);
	CK(segs > 0);
	check_auto(path, 0, "segments excluded");
	printf("  hot: %llu KiB of pages and runs, %llu KiB of WAL segments "
	    "left out\n", (unsigned long long)(hot >> 10),
	    (unsigned long long)(segs >> 10));
}

int
main(void)
{
	char path[256];
	int fd;

	alarm(300);
	CK(sx_init() == SX_OK);
	t_tmpl(path, sizeof path, "poolsize");
	if ((fd = mkstemp(path)) < 0)
		return 1;
	close(fd);

	/* A fresh store: the floor. */
	t_store_rm(path);
	CK(sx_storage_open(path, 0) == SX_OK);
	CK(sx_storage_close() == SX_OK);
	check_auto(path, 0, "a fresh store");

	/* 40,000 rows of 200 B: about 10 MiB of runs, so a quarter of it is
	 * well above the floor and the rule, not the floor, decides. */
	t_store_rm(path);
	load(path, 40000, 65536);
	check_auto(path, 40000, "40k rows");
	check_warn(path, 256, 1, "the bufmgr default");
	check_warn(path, 65536, 0, "a pool that holds the store");
	/* The memory bound, with the figure injected: this store's quarter
	 * is 662 pages, so an 8 MiB cap decides instead (512 pages, clear of
	 * the 256-page floor), and a 1 MiB cap falls through to the floor. */
	check_mem(path, 8ull << 20, 1, "8 MiB, below a quarter of the store");
	check_mem(path, 1ull << 20, 3, "1 MiB, below the floor");

	/* The cap, through the open's own arithmetic: a hot set of 64 GiB
	 * must give 1 GiB of frames, not 16.  Divided by the page size,
	 * since SX_POOL_CAP is defined in BYTES (N-4): the constant 262144
	 * holds only at a 4 KiB page. */
	CK(want_frames(64ull << 30) == (1ull << 30) / PAGE_SZ);
	printf("  cap: a 64 GiB hot set gives %llu pages (1 GiB), not %llu\n",
	    (unsigned long long)want_frames(64ull << 30),
	    (unsigned long long)((64ull << 30) / 4 / PAGE_SZ));

	/* 64 KiB segments: many more log bytes than run bytes. */
	t_store_rm(path);
	sx_storage_set_segment(64u << 10);
	load(path, 8000, 65536);
	sx_storage_set_segment(0);
	check_hot_excludes_wal(path);

	t_store_rm(path);
	(void)sx_shutdown();
	if (!g_fail)
		printf("ok test_pool_size\n");
	return g_fail;
}
