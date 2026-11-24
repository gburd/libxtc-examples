/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_clean_restart.c
 *	The two halves of a store and what each one restarts from.  The rows
 *	live in the row log (the run files and the WAL in <path>-wal); the
 *	page file holds the indexes and catalogs and a copy of the rows.  We
 *	populate a store and shut it down cleanly (which flushes the page
 *	file and marks its superblock clean), flush part of the rows into a
 *	run first, then:
 *	  - DELETE the page file and reopen: every row is still there, the
 *	    page file refilled from the row log (its run and its WAL);
 *	  - commit more and reopen normally: the trusted page file and the
 *	    row log serve all of them;
 *	  - DELETE the row log's directory and reopen over the trusted page
 *	    file: refused, since that page file is not the data.
 *	Plain asserts; off-loop (synchronous bufmgr I/O).
 */

#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include "engine.h"
#include "t_tmp.h"


/* Open a fresh handle, count rows in t (creating the vtab binding). -1 on err. */
static int
count_rows(void)
{
	sx_db *h = NULL;
	sx_stmt *st = NULL;
	int n = -1;
	if (sx_open(":memory:", &h) != SX_OK)
		return -1;
	(void)sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v)", NULL);
	if (sx_prepare(h, "SELECT count(*) FROM t", -1, &st, NULL) == SX_OK) {
		if (sx_step(st) == SX_ROW) n = (int)sx_column_int64(st, 0);
		sx_finalize(st);
	}
	sx_close(h);
	return n;
}

int
main(void)
{
	char path[256], wal[300];
	sx_db *h = NULL;
	int i;

	t_tmpl(path, sizeof path, "cleanrestart");
	{ int fd = mkstemp(path); if (fd >= 0) close(fd); }
	snprintf(wal, sizeof wal, "%s-wal", path);

	CK(sx_init() == SX_OK);

	/* ---- populate, then shut down cleanly ---- */
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v)", NULL) == SX_OK);
	for (i = 0; i < 50; i++) {
		char sql[64];
		snprintf(sql, sizeof sql, "INSERT INTO t(k,v) VALUES(%d,'row%d');", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	sx_close(h);
	sx_storage_close();                       /* flushes base + marks clean */

	/* ---- delete the page file: the row log alone rebuilds it ---- */
	CK(unlink(path) == 0);
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 50);

	/* new commits after the rebuild are durable too, half of them in a
	 * run (the flush), half in the WAL */
	CK(sx_open(":memory:", &h) == SX_OK);
	for (i = 50; i < 60; i++) {
		char sql[64];
		snprintf(sql, sizeof sql, "INSERT INTO t(k,v) VALUES(%d,'row%d');", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		if (i == 54)
			CK(sx_storage_checkpoint() == SX_OK);
	}
	sx_close(h);
	sx_storage_close();

	/* ---- ordinary clean reopen serves all 60 ---- */
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 60);
	sx_storage_close();

	/* ---- the row log gone: the trusted page file is refused ---- */
	{
		char d[300];
		snprintf(d, sizeof d, "%s.keep", path);
		CK(rename(wal, d) == 0);
		CK(sx_storage_open(path, 64) != SX_OK);
		CK(rename(d, wal) == 0);
	}
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 60);
	sx_storage_close();

	(void)sx_shutdown();

	t_store_rm(path);

	if (g_fail) { fprintf(stderr, "test_clean_restart: FAILED\n"); return 1; }
	printf("test_clean_restart: the row log rebuilds a lost page file; a lost "
	    "row log is refused\n");
	return 0;
}
