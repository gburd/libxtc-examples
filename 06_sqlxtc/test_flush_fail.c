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
 *	           flush releases them;
 *	  release  the WAL is released to the flush boundary, never to the
 *	           WAL end: commits acknowledged while a flush runs (after
 *	           its freeze) have their rows in the new nursery and their
 *	           frames past the boundary, so a crash after later rolls
 *	           must still find them (64 KiB segments, the commits made
 *	           from the flush's step hook);
 *	  enospc   a flush that keeps failing (every run write fails, as on
 *	           a full disk: rl_flush_fail_at re-armed before every
 *	           statement) does not let the nursery grow without bound or
 *	           every statement retry it forever: once the nursery is at
 *	           twice its bound the log fail-stops, every later write is
 *	           refused with the read-only I/O error, and after a crash
 *	           every acknowledged row is there;
 *	  reopen   the segments below the flush boundary are released at
 *	           open (no snapshot or STEAL transaction survives a
 *	           restart): a flush, a crash before any roll, then an open
 *	           and a roll, and the oldest segment left is the boundary's;
 *	  close    a clean close flushes a nursery past a sixteenth of its
 *	           bound, so the next open replays nothing; a close whose
 *	           flush fails (rl_flush_fail_at) is still clean: the next
 *	           open replays the nursery from the WAL, trusts the page
 *	           file and keeps its indexes (no rebuild), and has every
 *	           row.
 *	The first open of t_dirsync's new store also checks that the WAL
 *	directory's name is durable when the open returns: its parent was
 *	fsynced after the mkdir (mkdir and fsync are interposed).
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

#include "btree.h"        /* bt_user */
#include "engine.h"
#include "manifest.h"
#include "rowlog.h"
#include "wal.h"
#include "xstore.h"
#include "t_tmp.h"

static int g_dirsync_fail;   /* 1: fail the next fsync of a directory */
static struct stat g_wal_parent; /* parent of a new "-wal" directory */
static int g_wal_mkdir_pending;  /* made, parent not fsynced since */

int
fsync(int fd)
{
	static int (*real)(int);
	struct stat sb;
	int rc;

	if (real == NULL)
		*(void **)&real = dlsym(RTLD_NEXT, "fsync");
	if (g_dirsync_fail && fstat(fd, &sb) == 0 && S_ISDIR(sb.st_mode)) {
		g_dirsync_fail = 0;
		errno = EIO;
		return -1;
	}
	rc = real(fd);
	if (rc == 0 && g_wal_mkdir_pending && fstat(fd, &sb) == 0 &&
	    sb.st_dev == g_wal_parent.st_dev && sb.st_ino == g_wal_parent.st_ino)
		g_wal_mkdir_pending = 0;
	return rc;
}

/* A new store's WAL directory: its name is durable only once its parent
 * is fsynced (POSIX does not order a mkdir before a later fsync of
 * another file). */
int
mkdir(const char *path, mode_t mode)
{
	static int (*real)(const char *, mode_t);
	char parent[300], *slash;
	size_t n = strlen(path);

	if (real == NULL)
		*(void **)&real = dlsym(RTLD_NEXT, "mkdir");
	if (real(path, mode) != 0)
		return -1;
	snprintf(parent, sizeof parent, "%s", path);
	if (n > 4 && strcmp(path + n - 4, "-wal") == 0 &&
	    (slash = strrchr(parent, '/')) != NULL) {
		*slash = '\0';
		if (stat(parent, &g_wal_parent) == 0)
			g_wal_mkdir_pending = 1;
	}
	return 0;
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

static long one(sx_db *h, const char *sql);

/* t_release's step hook: once the flush's run is written (the nursery
 * frozen, the boundary set), commit g_rel_n rows into table b on
 * g_rel_h, once. */
static sx_db *g_rel_h;
static int g_rel_n;

static void
release_hook(int step)
{
	char sql[400];
	int i, n = g_rel_n;

	if (step != MF_STEP_RUN || n == 0)
		return;
	g_rel_n = 0;
	for (i = 0; i < n; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO b VALUES(%d, '%0200d')",
		    i, i);
		CK(sx_exec(g_rel_h, sql, NULL) == SX_OK);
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
	CK(g_wal_parent.st_ino != 0 && g_wal_mkdir_pending == 0);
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

static void
t_release(const char *path)
{
	char sql[400];
	sx_db *h = NULL;
	int i;

	t_store_rm(path);
	sx_storage_set_segment(64u << 10);
	/* No flush but the test's own. */
	sx_storage_set_nursery(1u << 20, 1ull << 30);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE a(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	CK(sx_exec(h, "CREATE TABLE b(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	for (i = 0; i < 300; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO a VALUES(%d, '%0200d')",
		    i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	/* 1200 commits during the flush: several segments past its
	 * boundary. */
	g_rel_h = h;
	g_rel_n = 1200;
	xstore_rowlog_flush_hook(release_hook);
	CK(sx_storage_checkpoint() == SX_OK);
	xstore_rowlog_flush_hook(NULL);
	CK(g_rel_n == 0);
	/* Later commits roll the log, which applies the release. */
	for (i = 300; i < 900; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO a VALUES(%d, '%0200d')",
		    i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	sx_close(h);
	sx_storage_abandon();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM a") == 900);
	CK(one(h, "SELECT count(*) FROM b") == 1200);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	sx_storage_set_segment(0);
	sx_storage_set_nursery(0, 0);
	printf("  release: 1200 commits acknowledged during a flush survive a "
	    "crash after the release took effect\n");
}

static void
t_enospc(const char *path)
{
	char sql[200];
	sx_db *h = NULL;
	int i, ok = 0, refused = 0;

	t_store_rm(path);
	sx_storage_set_nursery(200, 1ull << 30);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	for (i = 0; i < 2000; i++) {
		(void)rl_flush_fail_at(1);
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, '%0100d')",
		    i, i);
		if (sx_exec(h, sql, NULL) == SX_OK) {
			CK(refused == 0);         /* no write once read-only */
			ok++;
		} else {
			CK(strstr(sx_errmsg(h), "read-only until restart") !=
			    NULL);
			refused++;
		}
		CK(xstore_rowlog_nursery_rows(sx_storage_bt()) <= 2 * 200);
	}
	(void)rl_flush_fail_at(0);
	CK(xstore_wal_failed() == 1);
	CK(ok >= 400 && ok < 1000 && refused == 2000 - ok);
	sx_close(h);
	sx_storage_abandon();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == ok);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	sx_storage_set_nursery(0, 0);
	printf("  enospc: flushes that keep failing made the store read-only "
	    "after %d commits (nursery bound 200); all %d there after a "
	    "crash\n", ok, ok);
}

static void
t_reopen(const char *path)
{
	sx_db *h = NULL;
	uint32_t bseg;

	t_store_rm(path);
	sx_storage_set_segment(64u << 10);
	sx_storage_set_nursery(1u << 20, 1ull << 30);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	fill(h, 0, 600);
	CK(sx_storage_checkpoint() == SX_OK);
	bseg = WAL_WA_SEG(rl_boundary(bt_user(sx_storage_bt())));
	CK(bseg > 2 && seg_lo() < bseg);     /* no roll since the flush */
	sx_close(h);
	sx_storage_abandon();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(wal_roll(sx_storage_wal()) == XTC_OK);
	CK(seg_lo() == bseg);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == 600);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	sx_storage_set_segment(0);
	sx_storage_set_nursery(0, 0);
	printf("  reopen: the first roll after an open released the segments "
	    "below the boundary's (%u)\n", (unsigned)bseg);
}

static void
t_close(const char *path)
{
	char sql[400];
	sx_db *h = NULL;
	uint64_t r0;

	t_store_rm(path);
	/* A bound of 1600 rows: the close flushes from 100 (a sixteenth). */
	sx_storage_set_nursery(1600, 1ull << 30);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	CK(sx_exec(h, "CREATE INDEX tv ON t(v)", NULL) == SX_OK);
	fill(h, 0, 300);
	sx_close(h);
	/* The close's flush fails at its first row: the close is clean. */
	(void)rl_flush_fail_at(1);
	CK(sx_storage_close() == SX_OK);
	CK(rl_flush_fail_at(0) == 0);              /* the fault fired */
	r0 = xstore_index_rebuild_count();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(xstore_rowlog_nursery_rows(sx_storage_bt()) >= 300);   /* replayed */
	CK(xstore_index_rebuild_count() == r0);   /* trusted, indexes kept */
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == 300);
	snprintf(sql, sizeof sql, "SELECT k FROM t WHERE v = '%0300d'", 17);
	CK(one(h, sql) == 17);              /* through the index */
	sx_close(h);
	/* A close whose flush works: the next open replays no row. */
	CK(sx_storage_close() == SX_OK);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(xstore_rowlog_nursery_rows(sx_storage_bt()) == 0);
	CK(xstore_index_rebuild_count() == r0);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == 300);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	sx_storage_set_nursery(0, 0);
	printf("  close: a clean close whose nursery flush failed reopened "
	    "trusted with its indexes, the nursery replayed; one whose flush "
	    "worked replayed nothing\n");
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
	t_release(path);
	t_enospc(path);
	t_reopen(path);
	t_close(path);
	t_store_rm(path);
	if (!g_fail)
		printf("ok test_flush_fail\n");
	return g_fail;
}
