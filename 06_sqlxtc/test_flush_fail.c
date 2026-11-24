/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_flush_fail.c
 *	Two rules of the row log's nursery flush (xstore_rowlog_flush):
 *	  dirsync  a flush whose MANIFEST rename succeeded but whose
 *	           directory fsync failed may already be durable: the log
 *	           fail-stops (every later write refused), and a crash
 *	           followed by an open has every committed row;
 *	  steal    the WAL is kept from the first spill record of a STEAL
 *	           transaction still open: a flush while one is open deletes
 *	           no segment past that record, and once it ends the next
 *	           flush releases them.
 *	fsync is interposed: once armed (by the flush's step hook, when
 *	MANIFEST.tmp is written), the next fsync of a directory, the one
 *	after the rename, fails with EIO.  The run is bounded by alarm(120).
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* RTLD_NEXT */
#endif
#include <dlfcn.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "engine.h"
#include "manifest.h"
#include "wal.h"
#include "xstore.h"
#include "t_tmp.h"

static int g_dirsync_fail;   /* 1: fail the next fsync of a directory */

int
fsync(int fd)
{
	static int (*real)(int);
	struct stat sb;

	if (real == NULL)
		*(void **)&real = dlsym(RTLD_NEXT, "fsync");
	if (g_dirsync_fail && fstat(fd, &sb) == 0 && S_ISDIR(sb.st_mode)) {
		g_dirsync_fail = 0;
		errno = EIO;
		return -1;
	}
	return real(fd);
}

/* The flush's step hook: arm the fault once MANIFEST.tmp is durable. */
static int g_arm_at_tmp;

static void
step_hook(int step)
{
	if (step == MF_STEP_TMP && g_arm_at_tmp) {
		g_arm_at_tmp = 0;
		g_dirsync_fail = 1;
	}
}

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

/* Rows [from, to) of t, autocommit, ~300 bytes each. */
static void
fill(sx_db *h, int from, int to)
{
	char sql[400];
	int i;

	for (i = from; i < to; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, '%0300d')",
		    i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
}

/* The oldest segment of the open store's WAL. */
static uint32_t
seg_lo(void)
{
	uint32_t lo = 0, cur = 0;

	wal_seg_range(sx_storage_wal(), &lo, &cur);
	return lo;
}

static void
t_dirsync(const char *path)
{
	sx_db *h = NULL;

	t_store_rm(path);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	fill(h, 0, 200);
	xstore_rowlog_flush_hook(step_hook);
	g_arm_at_tmp = 1;
	CK(sx_storage_checkpoint() != SX_OK);
	xstore_rowlog_flush_hook(NULL);
	CK(g_arm_at_tmp == 0 && g_dirsync_fail == 0);   /* the fault fired */
	CK(xstore_wal_failed() == 1);
	CK(sx_exec(h, "INSERT INTO t VALUES(1000, 'x')", NULL) != SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == 200);
	sx_close(h);
	sx_storage_abandon();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == 200);
	CK(sx_exec(h, "INSERT INTO t VALUES(1000, 'x')", NULL) == SX_OK);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	printf("  dirsync: a failed directory fsync after the rename "
	    "fail-stops the log; the next open has every row\n");
}

static void
t_steal(const char *path)
{
	sx_db *h = NULL, *s = NULL;
	char sql[600];
	uint32_t lo_open, lo_after;
	int i;

	t_store_rm(path);
	sx_storage_set_segment(64u << 10);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_open(":memory:", &s) == SX_OK);
	if (h == NULL || s == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	/* A transaction that spills (past 256 KiB buffered) and stays open. */
	CK(sx_exec(s, "BEGIN", NULL) == SX_OK);
	for (i = 0; i < 600; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, '%0500d')",
		    100000 + i, i);
		CK(sx_exec(s, sql, NULL) == SX_OK);
	}
	lo_open = seg_lo();
	/* Many segments of commits, and flushes over them. */
	fill(h, 0, 2000);
	CK(sx_storage_checkpoint() == SX_OK);
	fill(h, 2000, 2400);
	CK(sx_storage_checkpoint() == SX_OK);
	fill(h, 2400, 2600);
	CK(seg_lo() == lo_open);            /* held by the spill records */
	CK(sx_exec(s, "COMMIT", NULL) == SX_OK);
	fill(h, 2600, 2800);
	CK(sx_storage_checkpoint() == SX_OK);
	fill(h, 2800, 3000);                /* rolls: the release applies */
	lo_after = seg_lo();
	CK(lo_after > lo_open);
	CK(one(h, "SELECT count(*) FROM t") == 3600);
	sx_close(s);
	sx_close(h);
	sx_storage_abandon();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == 3600);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	sx_storage_set_segment(0);
	printf("  steal: an open spilling transaction held segment %u through "
	    "two flushes; released to %u after it committed\n",
	    (unsigned)lo_open, (unsigned)lo_after);
}

int
main(void)
{
	char path[256];
	int fd;

	alarm(120);
	CK(sx_init() == SX_OK);
	t_tmpl(path, sizeof path, "flushfail");
	if ((fd = mkstemp(path)) < 0)
		return 1;
	close(fd);
	t_dirsync(path);
	t_steal(path);
	t_store_rm(path);
	if (!g_fail)
		printf("ok test_flush_fail\n");
	return g_fail;
}
