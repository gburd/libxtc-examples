/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_page_enospc.c
 *	A page file that cannot be written (a full disk) must stop the
 *	store, not wedge it.  pwrite is interposed: once armed, every write
 *	to the page file fails with ENOSPC, as a full file system does.  A
 *	small pool (64 frames) under writes that dirty more pages than it
 *	holds: every frame becomes dirty and none can be written back.
 *	Before the fix each failed write-back re-dirtied its frame and the
 *	next eviction wrote it again: every commit waited in
 *	get_free_frame for a frame forever (REVIEW-phaseb S2, and so did the
 *	close's GC).  Now:
 *	  - the first failed write-back fail-stops the log: within a bound,
 *	    every statement that changes a row fails with the I/O error and
 *	    xstore_wal_failed() is 1, and no statement waits forever;
 *	  - a write acknowledged before it stays: after the restart (pwrite
 *	    disarmed) every acknowledged row is there;
 *	  - the close returns, and does not mark the store clean.
 *	The run is bounded by alarm(120): a hang is a failure.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* RTLD_NEXT */
#endif
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "engine.h"
#include "xstore.h"
#include "xtc.h"
#include "t_tmp.h"

#define ROWS 4000

static char g_path[256];
static int g_armed;
static dev_t g_dev;
static ino_t g_ino;
static long g_hits;

/* The page file's writes fail with ENOSPC once armed. */
ssize_t
pwrite(int fd, const void *buf, size_t n, off_t off)
{
	static ssize_t (*real)(int, const void *, size_t, off_t);
	struct stat sb;

	if (real == NULL)
		*(void **)&real = dlsym(RTLD_NEXT, "pwrite");
	if (g_armed && fstat(fd, &sb) == 0 && sb.st_dev == g_dev &&
	    sb.st_ino == g_ino) {
		g_hits++;
		errno = ENOSPC;
		return -1;
	}
	return real(fd, buf, n, off);
}

/* Off a loop xtc_aio_pwrite runs pwrite inline, so every page write of
 * this test reaches the interposer whatever the I/O backend.  A build
 * whose page writes did not would report 0 hits and fail the test rather
 * than pass vacuously. */

static void
on_alarm(int sig)
{
	static const char m[] = "FAIL: test_page_enospc: timed out (a hang)\n";
	ssize_t n;

	(void)sig;
	n = write(2, m, sizeof m - 1);
	(void)n;
	_exit(1);
}

static long
count_rows(void)
{
	sx_db *h = NULL;
	sx_stmt *st = NULL;
	long n = -1;

	if (sx_open(":memory:", &h) != SX_OK)
		return -1;
	if (sx_prepare(h, "SELECT count(*) FROM t", -1, &st, NULL) == SX_OK) {
		if (sx_step(st) == SX_ROW)
			n = (long)sx_column_int64(st, 0);
		sx_finalize(st);
	}
	sx_close(h);
	return n;
}

/* The clean flag in the page file's superblock (struct bt_super:
 * magic:4 page_size:4 root_pid:8 height:8 clean:8). */
static long
super_clean(void)
{
	uint64_t c = 99;
	int fd;

	if ((fd = open(g_path, O_RDONLY)) < 0)
		return -1;
	if (pread(fd, &c, sizeof c, 24) != (ssize_t)sizeof c)
		c = 99;
	close(fd);
	return (long)c;
}

int
main(void)
{
	struct stat sb;
	sx_db *h = NULL;
	char sql[400];
	long acked = 0, failed = 0, n;
	int fd, i, rc;

	signal(SIGALRM, on_alarm);
	alarm(120);
	t_tmpl(g_path, sizeof g_path, "pgenospc");
	if ((fd = mkstemp(g_path)) >= 0)
		close(fd);
	CK(sx_storage_open(g_path, 64) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return 1;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	CK(sx_exec(h, "CREATE INDEX t_v ON t(v)", NULL) == SX_OK);
	CK(stat(g_path, &sb) == 0);
	g_dev = sb.st_dev;
	g_ino = sb.st_ino;
	/* The disk fills.  Index inserts dirty more pages than the pool
	 * holds, so eviction must write some back, and every write fails. */
	g_armed = 1;
	for (i = 0; i < ROWS; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, 'v%07d-%0180d')",
		    i, (i * 7919) % ROWS, 0);
		rc = sx_exec(h, sql, NULL);
		if (rc == SX_OK) {
			acked = i + 1;
			if (failed > 0)
				CK(!"a write succeeded after the fail-stop");
		} else {
			failed++;
			if (failed == 1)
				printf("  first refused write: row %d: %s\n", i,
				    sx_errmsg(h));
			if (failed >= 20)
				break;      /* refused promptly, every time */
		}
	}
	CK(g_hits > 0);
	CK(failed > 0);
	CK(xstore_wal_failed() == 1);
	printf("  %ld rows acknowledged, %ld refused, %ld page writes failed\n",
	    acked, failed, g_hits);
	/* Reads still work while failed. */
	CK((n = count_rows()) >= acked);
	sx_close(h);
	CK(sx_storage_close() != SX_OK);   /* the store is not marked clean */
	g_armed = 0;
	CK(super_clean() != 1);
	/* The disk has room again: the restart replays the log. */
	CK(sx_storage_open(g_path, 64) == SX_OK);
	n = count_rows();
	CK(n >= acked);
	printf("  restart: %ld rows (%ld acknowledged)\n", n, acked);
	(void)sx_storage_close();
	t_store_rm(g_path);
	if (g_fail) {
		fprintf(stderr, "FAIL: test_page_enospc\n");
		return 1;
	}
	printf("ok   a page file that cannot be written stops the store; "
	    "nothing acknowledged is lost\n");
	return 0;
}
