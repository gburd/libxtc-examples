/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_run_damage.c
 *	A damaged page of a row-log run file (REVIEW-phaseb S3).  A run
 *	holds the only copy of the rows flushed into it, so unlike a page
 *	of the page file no restart can rebuild it.  A store of ROWS rows
 *	flushed into one run and closed cleanly; one byte of a data page of
 *	the run flipped on disk.  Every start opens (the header and
 *	directories are intact); a read of a row on that page must be an
 *	error, never data, and the error must name the run file and say
 *	that a restart does not repair it (it named "the page file" and
 *	promised a rebuild); the server's stderr must name the file.  Rows
 *	read before it are served; after it every read fails until restart
 *	(rl_broken), with the same message.  A damaged page holding catalog rows
 *	(which every open reads) refuses the open, naming the file and the
 *	page (it said nothing).  With the page put back every row reads.
 */

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "engine.h"
#include "t_tmp.h"

#define ROWS    2000
#define PS      4096
#define DATA_PG 30      /* of about 55 data pages: rows of t only */

static char g_path[256], g_wal[300];

/* SELECT v of row k: 1 with the right value, 0 refused (errmsg copied
 * into err), -1 anything else. */
static int
read_row(sx_db *h, int k, char *err, size_t cap)
{
	char sql[80], want[64];
	sx_stmt *st = NULL;
	const char *v;
	int rc, r = -1;

	snprintf(sql, sizeof sql, "SELECT v FROM t WHERE k = %d", k);
	snprintf(want, sizeof want, "row%06d", k);
	if (sx_prepare(h, sql, -1, &st, NULL) != SX_OK)
		return -1;
	rc = sx_step(st);
	if (rc == SX_ROW) {
		v = sx_column_text(st, 0);
		r = v != NULL && strncmp(v, want, strlen(want)) == 0 ? 1 : -1;
	} else if (rc == SX_ERROR) {
		snprintf(err, cap, "%s", sx_errmsg(h));
		r = 0;
	}
	sx_finalize(st);
	return r;
}

/* Run `fn` with stderr captured into buf (cap bytes). */
static void
with_stderr(void (*fn)(void *), void *arg, char *buf, size_t cap)
{
	char log[300];
	int fd, saved;
	ssize_t got;

	snprintf(log, sizeof log, "%s.err", g_path);
	fflush(stderr);
	saved = dup(2);
	fd = open(log, O_WRONLY | O_CREAT | O_TRUNC, 0600);
	if (fd >= 0) { dup2(fd, 2); close(fd); }
	fn(arg);
	fflush(stderr);
	dup2(saved, 2);
	close(saved);
	memset(buf, 0, cap);
	if ((fd = open(log, O_RDONLY)) >= 0) {
		got = read(fd, buf, cap - 1);
		(void)got;
		close(fd);
	}
	unlink(log);
}

/* What one start saw: the open's rc, rows served right, rows refused
 * (the last refusal's message in err), wrong answers, the close's rc. */
struct start {
	int  op, good, refused, wrong, cl;
	char err[1400];
};

static void
one_start(void *arg)
{
	struct start *st = arg;
	sx_db *h = NULL;
	char e[1400];
	int i, r;

	memset(st, 0, sizeof *st);
	if ((st->op = sx_storage_open(g_path, 64)) != SX_OK)
		return;
	if (sx_open(":memory:", &h) == SX_OK) {
		for (i = 0; i < ROWS; i++) {
			r = read_row(h, i, e, sizeof e);
			if (r == 1) {
				st->good++;
			} else if (r == 0) {
				st->refused++;
				snprintf(st->err, sizeof st->err, "%s", e);
			} else {
				st->wrong++;
			}
		}
		sx_close(h);
	}
	st->cl = sx_storage_close();
}

/* Flip one byte in the middle of page `pg` of rl-1.run, saving the page
 * in g_keep. */
static unsigned char g_keep[PS];

static void
damage(int pg, int undo)
{
	char run[400];
	unsigned char b[PS];
	int fd;

	snprintf(run, sizeof run, "%s/rl-1.run", g_wal);
	CK((fd = open(run, O_RDWR)) >= 0);
	if (fd < 0)
		return;
	if (undo) {
		CK(pwrite(fd, g_keep, PS, (off_t)pg * PS) == PS);
	} else {
		CK(pread(fd, g_keep, PS, (off_t)pg * PS) == PS);
		memcpy(b, g_keep, PS);
		b[PS / 2] ^= 0x40;
		CK(pwrite(fd, b, PS, (off_t)pg * PS) == PS);
	}
	(void)fsync(fd);
	close(fd);
}

int
main(void)
{
	char sql[200], log[4096];
	struct start st;
	sx_db *h = NULL;
	int fd, i;

	alarm(120);
	t_tmpl(g_path, sizeof g_path, "rundamage");
	if ((fd = mkstemp(g_path)) >= 0)
		close(fd);
	snprintf(g_wal, sizeof g_wal, "%s-wal", g_path);
	CK(sx_storage_open(g_path, 64) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return 1;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
	for (i = 0; i < ROWS; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, 'row%06d-%0100d')",
		    i, i, 0);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	CK(sx_exec(h, "COMMIT", NULL) == SX_OK);
	sx_close(h);
	CK(sx_storage_checkpoint() == SX_OK);   /* the rows go to rl-1.run */
	CK(sx_storage_close() == SX_OK);
	/* A data page in the middle of t's rows: every start opens, the
	 * rows on that page are refused with the run named, every other row
	 * is served, and the close does not mark the store clean. */
	damage(DATA_PG, 0);
	for (i = 1; i <= 2; i++) {
		with_stderr(one_start, &st, log, sizeof log);
		CK(st.op == SX_OK);
		CK(st.wrong == 0);
		/* Rows read before the damaged page are served; from the
		 * first refusal on every read fails (rl_broken: the row log
		 * may miss a version), with the same message. */
		CK(st.refused > 0 && st.good > 0);
		CK(st.good + st.refused == ROWS);
		CK(strstr(st.err, "page checksum mismatch at page ") != NULL &&
		    strstr(st.err, "-wal/rl-1.run: the row log is damaged") !=
		    NULL && strstr(st.err, "a restart does not repair it") !=
		    NULL);
		CK(st.cl != SX_OK);
		CK(strstr(log, "sqlxtc: page checksum mismatch at page ") !=
		    NULL && strstr(log, "rl-1.run") != NULL);
		printf("  data page, start %d: %d rows served, %d refused: %s\n",
		    i, st.good, st.refused, st.err);
	}
	damage(DATA_PG, 1);
	/* Page 1 holds the catalog's rows, which the open reads: the open
	 * is refused and says which file and page. */
	damage(1, 0);
	for (i = 1; i <= 2; i++) {
		with_stderr(one_start, &st, log, sizeof log);
		CK(st.op != SX_OK);
		CK(strstr(log, "sqlxtc row log: page 1 of ") != NULL &&
		    strstr(log, "-wal/rl-1.run fails its checksum") != NULL &&
		    strstr(log, "restore that file from a backup") != NULL);
		printf("  catalog page, start %d: refused: %s", i, log);
	}
	damage(1, 1);
	/* The file restored: every row reads. */
	one_start(&st);
	CK(st.op == SX_OK && st.good == ROWS);
	printf("  restored: %d/%d rows\n", st.good, ROWS);
	(void)sx_shutdown();
	t_store_rm(g_path);
	if (g_fail) {
		fprintf(stderr, "FAIL: test_run_damage\n");
		return 1;
	}
	printf("ok   a damaged run page is refused, named, and not "
	    "\"repaired\" by a restart\n");
	return 0;
}
