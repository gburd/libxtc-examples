/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_read_errors.c
 *	A read of the tree that fails is an error, never "absent", "no
 *	newer version" or "no such id".  The store reads one row's or one
 *	catalog entry's versions outside a scan in many places; with the
 *	n-th such read failing (xstore_row_read_fail_at), for every n until
 *	no read is left, each statement below must fail with "cannot read
 *	table ...", or succeed with the right answer, and leave the store
 *	as a whole run would.  No daemon; plain checks, off a loop.
 *
 *	Proves:
 *	  1. An autocommit INSERT of an existing primary key whose key
 *	     check cannot read the row fails; it never puts in a duplicate
 *	     key (before: the row read as absent, and the INSERT went in).
 *	  2. The write-write check of an UPDATE (autocommit, at its write
 *	     intent in a transaction, and at COMMIT) and the serializable
 *	     check of a COMMIT that cannot read the row fail the statement;
 *	     an update never goes in on a check that could not run (before:
 *	     the row had "no newer version", the lost-update guard).
 *	  3. A COMMIT whose spilled (STEAL) payload cannot be read back
 *	     fails, says why, and commits nothing (before: the log record
 *	     encoder refused the NULL payload, and the client got "commit
 *	     failed" with no cause).
 *	  4. SELECT max(rowid) (one descent per rowid, no scan) fails when a
 *	     read fails (before: the table read as empty, or the MAX as an
 *	     older rowid).  An auto-rowid INSERT in a transaction whose
 *	     max rowid read fails fails (before: the table read as empty,
 *	     the INSERT took rowid 1, and COMMIT overwrote committed row 1).
 *	  5. In a transaction whose rows were spilled, a statement that is
 *	     undone rebuilds the own-write UNIQUE map, reading the spilled
 *	     rows back; one that cannot be read back still guards its value
 *	     (before: it was left out of the map, and a duplicate of it in
 *	     the same transaction went in).
 *	  6. Catalog reads: CREATE TABLE, CREATE INDEX, DROP INDEX, DROP
 *	     TABLE and ALTER TABLE RENAME whose catalog or id read fails
 *	     fail, and leave the catalog as it was; no id is ever handed out
 *	     twice (before: a failed read was "no such name" or "max id 0",
 *	     so a CREATE could take an id in use, and a DROP or RENAME report
 *	     success; a DROP INDEX cleared the index and left its catalog
 *	     row, so the next open trusted an empty index).  Each failed
 *	     DDL says why (before: "", or the previous statement's
 *	     message).
 *	  7. An index rebuild whose index catalog cannot be read fails, and
 *	     the indexes it did not load are not trusted; a whole one puts
 *	     every index back (before: the indexes past the failed read were
 *	     dropped from the cache, silently neither maintained nor used).
 *	     The engine's open (sx_storage_open) fails the same way, and a
 *	     later open has every index.
 *	  8. Version GC that cannot read stops early and counts the read in
 *	     xstore_read_errors() (the metric); no row is lost, and a later
 *	     GC reclaims what it left.
 *	  9. The reap of a superseded UNIQUE entry whose row carries the
 *	     value again keeps the entry when a read fails (before: a failed
 *	     cursor step read as "not reused", the entry was deleted, and a
 *	     duplicate of the value went in).
 *	 10. With more tables than the catalog cache holds, a statement whose
 *	     table resolve (a catalog read) fails fails with "cannot read the
 *	     catalog" (before: the table was "unknown", so MAX(k) and a
 *	     parallel count(*) read it as empty and returned NULL and 0).
 *	 11. A correlated subquery (EXISTS, NOT EXISTS, scalar) whose inner
 *	     run fails a read fails the statement (before: the inner result
 *	     was NULL / no row, and the statement answered with it).
 */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "engine.h"
#include "bufmgr.h"
#include "btree.h"
#include "xstore.h"
#include "xtc.h"
#include "wal.h"
#include "rowlog.h"
#include "t_tmp.h"

#define PAGE_SZ 4096

static int g_fail;
#ifdef CK
#undef CK
#endif
#define CK(x) do { if (!(x)) { \
	fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #x); \
	g_fail = 1; } } while (0)

/* The single integer of `sql`'s first row, or -1 (no row) / -2 (error). */
static int64_t
one_int(sx_db *db, const char *sql)
{
	sx_stmt *st = NULL;
	int64_t v = -1;
	int rc;
	if (sx_prepare(db, sql, -1, &st, NULL) != SX_OK)
		return -2;
	rc = sx_step(st);
	if (rc == SX_ROW)
		v = sx_column_int64(st, 0);
	else if (rc != SX_DONE)
		v = -2;
	sx_finalize(st);
	return v;
}

/* A run that a failed read ended must say so. */
static void
ck_read_msg(sx_db *db, const char *sql, int n)
{
	if ((strncmp(sx_errmsg(db), "cannot read table ", 18) == 0 ||
	    strncmp(sx_errmsg(db), "cannot read the catalog", 23) == 0) &&
	    strstr(sx_errmsg(db), ": I/O error") != NULL)
		return;
	fprintf(stderr, "  %s: read %d failed: \"%s\"\n", sql, n,
	    sx_errmsg(db));
	g_fail = 1;
}

/*
 * Sweep the n-th row read failing over `sql`, for n = 1, 2, ... until a
 * run fails no read.  A run whose read failed must return SX_ERROR with
 * the read message; `ok_rc` is the code of the run with no failed read.
 * `check` (may be NULL) runs after every run and returns 0 when the
 * store is as it should be.  Returns the number of failed runs.
 */
static int
sweep(sx_db *db, const char *sql, int ok_rc, int (*check)(sx_db *))
{
	int n, rc, errs = 0;
	for (n = 1; n < 1000; n++) {
		xstore_row_read_fail_at(n);
		rc = sx_exec(db, sql, NULL);
		if (xstore_row_read_fail_at(0) > 0) {   /* no read failed */
			if (rc != ok_rc) {
				fprintf(stderr, "  %s: no read failed, rc %d (%s)\n",
				    sql, rc, sx_errmsg(db));
				g_fail = 1;
			}
			break;
		}
		errs++;
		if (rc != SX_ERROR) {
			fprintf(stderr, "  %s: read %d failed, rc %d\n", sql, n,
			    rc);
			g_fail = 1;
		} else {
			ck_read_msg(db, sql, n);
		}
		if (check != NULL && check(db) != 0) {
			fprintf(stderr, "  %s: read %d failed: store changed\n",
			    sql, n);
			g_fail = 1;
		}
	}
	CK(n < 1000);
	return errs;
}

/* Table p holds key 1 once. */
static int
p_has_one(sx_db *db)
{
	return one_int(db, "SELECT count(*) FROM p WHERE k || '' = '1'") == 1
	    ? 0 : -1;
}

/* 1: the autocommit INSERT's primary-key check, under the commit lock.
 * The SQL INSERT checks the key first by a point read (a scan read), so
 * this check decides only when another INSERT of the key commits
 * between the two; call the store's insert directly, as that INSERT
 * would reach it. */
static void
case_pk(sx_db *db, bt_t *bt)
{
	uint8_t rec[16];
	uint32_t tid = 0;
	int n, rc, errs = 0, len;
	CK(sx_exec(db, "CREATE TABLE p(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "INSERT INTO p VALUES(1, 10)", NULL) == SX_OK);
	CK(xstore_table_id(bt, "p", &tid) == 1);
	rec[0] = 1;
	len = xstore_rec_put(rec, 1, (int)sizeof rec, XSTORE_C_INT, 11, 0,
	    NULL, 0);
	CK(len > 0);
	for (n = 1; n < 1000; n++) {
		xstore_row_read_fail_at(n);
		rc = xstore_insert_txn((struct xsql *)db, tid, 1, rec, len);
		if (xstore_row_read_fail_at(0) > 0)
			break;
		errs++;
		CK(rc == -1);
		CK(strncmp(xstore_read_err((struct xsql *)db),
		    "cannot read table p: I/O error", 30) == 0);
		CK(p_has_one(db) == 0);
	}
	CK(n < 1000 && errs > 0);
	CK(rc == 1);                       /* the read made: a duplicate */
	CK(one_int(db, "SELECT v FROM p WHERE k = 1") == 10);
	/* In a transaction the statement checks the key against the tree
	 * and its own writes (xstore_row_exists_txn). */
	CK(sx_exec(db, "BEGIN", NULL) == SX_OK);
	errs += sweep(db, "INSERT INTO p VALUES(1, 12)", SX_CONSTRAINT, NULL);
	CK(sx_exec(db, "COMMIT", NULL) == SX_OK);
	CK(one_int(db, "SELECT v FROM p WHERE k = 1") == 10);
	printf("  ok   read errors: INSERT of an existing key with each of %d "
	    "key reads failing fails, no duplicate\n", errs);
}

/* v of p's row 1, as the runs that committed left it. */
static int64_t g_v;

static int
p_v_is(sx_db *db)
{
	return one_int(db, "SELECT v FROM p WHERE k = 1") == g_v ? 0 : -1;
}

/* Run `body` (statements separated by ';', no binds) with the n-th row
 * read failing, for every n until none fails.  A failed read must fail
 * some statement with the read message, and the transaction then rolls
 * back; a run whose every statement succeeded adds `inc` to g_v.  p's
 * row 1 must hold g_v after each run.  Returns the failed runs. */
static int
sweep_txn(sx_db *db, const char *const *body, int nbody, int inc)
{
	int n, i, rc = SX_OK, errs = 0, faults;
	for (n = 1; n < 1000; n++) {
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		for (i = 0; i < nbody; i++) {
			rc = sx_exec(db, body[i], NULL);
			if (rc != SX_OK)
				break;
		}
		if (rc != SX_OK && i > 0)
			ck_read_msg(db, body[i], n);
		if (rc != SX_OK)
			(void)sx_exec(db, "ROLLBACK", NULL);
		xstore_row_read_fail_at(0);
		if (xstore_row_read_faults() == faults) {   /* none failed */
			CK(rc == SX_OK);
			g_v += inc;
			CK(p_v_is(db) == 0);
			break;
		}
		errs++;
		if (rc == SX_OK) {
			fprintf(stderr, "  %s: read %d failed, the transaction "
			    "committed\n", body[nbody - 2], n);
			g_fail = 1;
			g_v += inc;
		}
		CK(p_v_is(db) == 0);
	}
	CK(n < 1000);
	return errs;
}

/* 2: the write-write and serializable checks. */
static void
case_ww(sx_db *db)
{
	static const char *const snap[] = { "BEGIN",
		"UPDATE p SET v = v + 1 WHERE k = 1", "COMMIT" };
	static const char *const ser[] = {
		"BEGIN ISOLATION LEVEL SERIALIZABLE",
		"SELECT v FROM p WHERE k = 1",
		"UPDATE p SET v = v + 1 WHERE k = 1", "COMMIT" };
	int a, b, c;
	g_v = one_int(db, "SELECT v FROM p WHERE k = 1");
	a = sweep(db, "UPDATE p SET v = v + 1 WHERE k = 1", SX_OK, p_v_is);
	g_v++;
	CK(p_v_is(db) == 0);
	b = sweep_txn(db, snap, 3, 1);
	c = sweep_txn(db, ser, 4, 1);
	CK(a > 0 && b > 0 && c > b);
	printf("  ok   read errors: UPDATE with each of %d (autocommit), %d "
	    "(transaction) and %d (serializable) check reads failing fails, "
	    "no update lost\n", a, b, c);
}

/* No row of s is visible. */
static int
s_empty(sx_db *db)
{
	return one_int(db, "SELECT count(*) FROM s") == 0 ? 0 : -1;
}

/* 3: COMMIT brings a large transaction's spilled payloads back. */
static void
case_spill(sx_db *db)
{
	sx_stmt *st = NULL;
	char pad[1001];
	int n, i, rc = SX_OK, errs = 0, faults;
	memset(pad, 'p', sizeof pad - 1);
	pad[sizeof pad - 1] = '\0';
	CK(sx_exec(db, "CREATE TABLE s(k INTEGER PRIMARY KEY, pad TEXT)",
	    NULL) == SX_OK);
	/* Each run reloads a few hundred payloads and builds 400 rows: fail
	 * the first reads, then every 61st. */
	for (n = 1; n < 1000; n += n < 4 ? 1 : 61) {
		CK(sx_exec(db, "BEGIN", NULL) == SX_OK);
		CK(sx_prepare(db, "INSERT INTO s VALUES(?, ?)", -1, &st,
		    NULL) == SX_OK);
		for (i = 1; i <= 400; i++) {   /* 400 KB: past the spill mark */
			sx_bind_int64(st, 1, i);
			sx_bind_text(st, 2, pad, -1);
			CK(sx_step(st) == SX_DONE);
			sx_reset(st);
		}
		sx_finalize(st);
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		rc = sx_exec(db, "COMMIT", NULL);
		xstore_row_read_fail_at(0);
		if (xstore_row_read_faults() == faults)
			break;
		errs++;
		CK(rc == SX_ERROR);
		ck_read_msg(db, "COMMIT", n);
		CK(s_empty(db) == 0);
		if (rc == SX_OK)
			break;
	}
	CK(rc == SX_OK && errs > 0);
	CK(one_int(db, "SELECT count(*) FROM s WHERE length(pad) = 1000") ==
	    400);
	printf("  ok   read errors: COMMIT with each of %d spilled payload "
	    "reads failing fails and commits nothing\n", errs);
}

/* Sweep the n-th row read failing over `sql`, whose first column must
 * be `want` in every run that succeeds.  With `may_pass`, a run whose
 * failed read only filled a cache may succeed (with `want`), and n
 * steps by 7 past the first 8 (a catalog walk of hundreds of entries).
 * Returns the failed runs. */
static int
sweep_val_ex(sx_db *db, const char *sql, int64_t want, int may_pass)
{
	int n, errs = 0, faults;
	int64_t got;
	for (n = 1; n < 4000; n += may_pass && n >= 8 ? 7 : 1) {
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		got = one_int(db, sql);
		xstore_row_read_fail_at(0);
		if (xstore_row_read_faults() == faults) {
			CK(got == want);
			break;
		}
		errs++;
		if (got == want && may_pass)
			continue;
		if (got != -2) {
			fprintf(stderr, "  %s: read %d failed, got %lld\n", sql, n,
			    (long long)got);
			g_fail = 1;
		} else {
			ck_read_msg(db, sql, n);
		}
	}
	CK(n < 4000);
	return errs;
}

/* sweep_val_ex where every failed read must fail the statement. */
static int
sweep_val(sx_db *db, const char *sql, int64_t want)
{
	return sweep_val_ex(db, sql, want, 0);
}

/* 4: MAX(rowid) by descent. */
static void
case_maxrowid(sx_db *db)
{
	int n;
	CK(sx_exec(db, "CREATE TABLE m(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "INSERT INTO m VALUES(1, 1), (2, 2), (3, 3)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "DELETE FROM m WHERE k = 3", NULL) == SX_OK);
	n = sweep_val(db, "SELECT max(k) FROM m", 2);
	CK(n > 2);                /* the deleted rowid's reads, then 2's */
	printf("  ok   read errors: MAX(rowid) with each of %d reads failing "
	    "fails\n", n);
}

/* Rows 1 and 2 of a hold their first values. */
static int
a_intact(sx_db *db)
{
	return one_int(db, "SELECT v FROM a WHERE k = 1") == 1 &&
	    one_int(db, "SELECT v FROM a WHERE k = 2") == 2 ? 0 : -1;
}

/* 4b: the auto-rowid base of an INSERT in a transaction.  The INSERT
 * names no key, so nothing probes the key it takes: a max rowid read as
 * 0 would take rowid 1, and COMMIT would replace committed row 1. */
static void
case_autorowid(sx_db *db)
{
	static const char *const ins[] = { "BEGIN",
		"INSERT INTO a(v) VALUES(9)", "COMMIT" };
	sx_vx_result *r = NULL;
	int n, i, rc = SX_OK, errs = 0, faults;
	CK(sx_exec(db, "CREATE TABLE a(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "INSERT INTO a VALUES(1, 1), (2, 2)", NULL) == SX_OK);
	for (n = 1; n < 1000; n++) {
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		for (i = 0; i < 3; i++)
			if ((rc = sx_exec(db, ins[i], NULL)) != SX_OK)
				break;
		if (rc != SX_OK)
			ck_read_msg(db, ins[i], n);
		if (rc != SX_OK)
			(void)sx_exec(db, "ROLLBACK", NULL);
		xstore_row_read_fail_at(0);
		CK(a_intact(db) == 0);
		if (xstore_row_read_faults() == faults)
			break;
		errs++;
		CK(rc != SX_OK);
	}
	CK(n < 1000 && errs > 0 && rc == SX_OK);
	CK(one_int(db, "SELECT count(*) FROM a") == 3);
	/* A failed attempt may have used up an auto-rowid (as SQLite's
	 * may), so the row is found by its value, past the two others. */
	CK(one_int(db, "SELECT count(*) FROM a WHERE v = 9 AND k > 2") == 1);
	/* The morsel-parallel scan bounds its rowid span by the same read:
	 * failed, it is an error, never an empty table. */
	xstore_row_read_fail_at(1);
	rc = sx_vexec_try(db, "SELECT count(*) FROM a", 4, &r);
	xstore_row_read_fail_at(0);
	CK(rc < 0 && r == NULL);
	if (r != NULL)
		sx_vexec_free(r);
	CK(sx_vexec_try(db, "SELECT count(*) FROM a", 4, &r) == 1 && r != NULL &&
	    sx_vexec_int64(r, 0, 0) == 3);
	if (r != NULL)
		sx_vexec_free(r);
	/* Its workers keep nothing of a row they are done with: 2 GiB of text
	 * goes through this filter, and a statement may use 256 MiB. */
	CK(sx_exec(db, "CREATE TABLE wide(k INTEGER PRIMARY KEY, v INT)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "INSERT INTO wide VALUES(0, 1)", NULL) == SX_OK);
	for (i = 1; i < 4096; i *= 2) {
		char sql[80];
		(void)snprintf(sql, sizeof sql,
		    "INSERT INTO wide SELECT k + %d, v FROM wide", i);
		CK(sx_exec(db, sql, NULL) == SX_OK);
	}
	r = NULL;
	CK(sx_vexec_try(db, "SELECT k FROM wide WHERE k || "
	    "replace(printf('%1000s', ''), ' ', printf('%500s', '')) "
	    "LIKE '7 %'", 4, &r) == 1 && r != NULL && sx_vexec_int64(r, 0, 0) == 7);
	if (r != NULL)
		sx_vexec_free(r);
	CK(sx_exec(db, "DROP TABLE wide", NULL) == SX_OK);
	printf("  ok   read errors: an auto-rowid INSERT in a transaction with "
	    "each of %d reads failing fails, no row overwritten; a parallel "
	    "scan whose bound read fails fails\n", errs);
}

/* 5: the own-write UNIQUE map after an undo in a spilled transaction. */
static void
case_umap(sx_db *db)
{
	static const int fail_at[] = { 1, 2, 3, 50, 199 };
	sx_stmt *st = NULL;
	char pad[1001], sql[96];
	int r, i, rc, bad = 0;
	memset(pad, 'p', sizeof pad - 1);
	pad[sizeof pad - 1] = '\0';
	CK(sx_exec(db, "CREATE TABLE u(k INTEGER PRIMARY KEY, c INTEGER UNIQUE, "
	    "pad TEXT)", NULL) == SX_OK);
	for (r = 0; r < (int)(sizeof fail_at / sizeof fail_at[0]); r++) {
		CK(sx_exec(db, "BEGIN", NULL) == SX_OK);
		CK(sx_prepare(db, "INSERT INTO u VALUES(?, ?, ?)", -1, &st,
		    NULL) == SX_OK);
		for (i = 1; i <= 300; i++) {   /* 300 KB: past the spill mark */
			sx_bind_int64(st, 1, i);
			sx_bind_int64(st, 2, i);
			sx_bind_text(st, 3, pad, -1);
			CK(sx_step(st) == SX_DONE);
			sx_reset(st);
		}
		sx_finalize(st);
		/* The second row is a duplicate: the statement is undone, and
		 * the map is rebuilt from the buffer with a reload failing. */
		xstore_row_read_fail_at(fail_at[r]);
		CK(sx_exec(db, "INSERT INTO u VALUES(1001, 1001, 'x'), "
		    "(1002, 3, 'x')", NULL) != SX_OK);
		xstore_row_read_fail_at(0);
		for (i = 1; i <= 300; i++) {
			snprintf(sql, sizeof sql,
			    "INSERT INTO u VALUES(%d, %d, 'y')", 2000 + i, i);
			rc = sx_exec(db, sql, NULL);
			if (rc == SX_OK) bad++;
		}
		CK(sx_exec(db, "ROLLBACK", NULL) == SX_OK);
	}
	CK(bad == 0);
	if (bad != 0)
		fprintf(stderr, "  %d duplicates of spilled rows went in\n", bad);
	printf("  ok   read errors: an unreadable spilled row still guards its "
	    "UNIQUE value\n");
}

/* 9, one run: on a fresh table, row 1's UNIQUE value goes 10 -> 20 ->
 * 10 while a snapshot pins the first entry, so the reap of (10, 1) is
 * queued; then the pin ends, and the next commits reap it with the n-th
 * row read failing.  The entry is live again (row 1 carries 10), so the
 * reap must keep it whatever it could read.  Returns 1 when a read
 * failed, 0 when none did, and checks the index and the constraint. */
static int
reuse_run(sx_db *db, bt_t *bt, int n)
{
	sx_db *pin = NULL;
	uint64_t miss = 0, stale = 0;
	char sql[96];
	int i, faults, failed;
	snprintf(sql, sizeof sql, "CREATE TABLE r%d(k INTEGER PRIMARY KEY, "
	    "c INTEGER UNIQUE)", n);
	CK(sx_exec(db, sql, NULL) == SX_OK);
	snprintf(sql, sizeof sql, "INSERT INTO r%d VALUES(1, 10)", n);
	CK(sx_exec(db, sql, NULL) == SX_OK);
	CK(sx_open_bt(bt, &pin) == SX_OK);
	CK(sx_exec(pin, "BEGIN ISOLATION LEVEL REPEATABLE READ", NULL) == SX_OK);
	snprintf(sql, sizeof sql, "SELECT c FROM r%d WHERE k = 1", n);
	CK(one_int(pin, sql) == 10);
	snprintf(sql, sizeof sql, "UPDATE r%d SET c = 20 WHERE k = 1", n);
	CK(sx_exec(db, sql, NULL) == SX_OK);
	snprintf(sql, sizeof sql, "UPDATE r%d SET c = 10 WHERE k = 1", n);
	CK(sx_exec(db, sql, NULL) == SX_OK);
	CK(sx_exec(pin, "COMMIT", NULL) == SX_OK);
	sx_close(pin);
	faults = xstore_row_read_faults();
	xstore_row_read_fail_at(n);
	for (i = 0; i < 4; i++) {          /* may fail on the read: fine */
		snprintf(sql, sizeof sql, "INSERT INTO r%d VALUES(%d, %d)", n,
		    100 + i, 100 + i);
		(void)sx_exec(db, sql, NULL);
	}
	xstore_row_read_fail_at(0);
	failed = xstore_row_read_faults() != faults;
	CK(xstore_index_check(bt, &miss, &stale) >= 0 && miss == 0);
	snprintf(sql, sizeof sql, "INSERT INTO r%d VALUES(2, 10)", n);
	CK(sx_exec(db, sql, NULL) == SX_CONSTRAINT);
	return failed;
}

/* 9: the reap of a superseded UNIQUE entry that a later version uses
 * again. */
static void
case_reuse(sx_db *db, bt_t *bt)
{
	uint64_t e0 = xstore_read_errors();
	int n, errs = 0;
	for (n = 1; n < 100 && reuse_run(db, bt, n); n++)
		errs++;
	CK(n < 100 && errs > 0);
	CK(xstore_read_errors() > e0);
	printf("  ok   read errors: a reap with each of %d reads failing keeps "
	    "a reused UNIQUE entry\n", errs);
}

/* Is index zt_v<n> in zt's index list? */
static int
zt_has_index(sx_db *db, int n)
{
	xstore_index_info_t ix[64];
	char name[32];
	int i, k = xstore_index_list(xstore_bt_of((struct xsql *)db), "zt",
	    ix, 64);
	snprintf(name, sizeof name, "zt_v%d", n);
	for (i = 0; i < k; i++)
		if (strcmp(ix[i].name, name) == 0)
			return 1;
	return 0;
}

/* 10: more tables than the catalog cache holds (256), so each statement
 * resolves its table from the catalog tree.  A failed resolve is an
 * error, never "no such table" taken for an empty one. */
static void
case_catcache(sx_db *db)
{
	sx_vx_result *r = NULL;
	char sql[80];
	int i, n, rc, errs, perrs = 0, faults;
	for (i = 0; i < 260; i++) {
		snprintf(sql, sizeof sql, "CREATE TABLE z%d(k INTEGER PRIMARY KEY)",
		    i);
		CK(sx_exec(db, sql, NULL) == SX_OK);
	}
	CK(sx_exec(db, "CREATE TABLE zt(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "INSERT INTO zt VALUES(1, 1), (2, 2), (3, 3)",
	    NULL) == SX_OK);
	/* The resolve primes the cache from the catalog value; that read
	 * failing only leaves the cache cold. */
	errs = sweep_val_ex(db, "SELECT max(k) FROM zt", 3, 1);
	errs += sweep_val_ex(db, "SELECT count(*) FROM zt", 3, 1);
	errs += sweep_val_ex(db, "SELECT count(*) FROM zt JOIN z1 ON zt.k = z1.k",
	    0, 1);
	for (n = 1; n < 4000; n += n >= 8 ? 7 : 1) {
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		rc = sx_vexec_try(db, "SELECT count(*) FROM zt", 4, &r);
		xstore_row_read_fail_at(0);
		if (xstore_row_read_faults() == faults) {
			CK(rc == 1 && r != NULL && sx_vexec_int64(r, 0, 0) == 3);
			if (r != NULL) sx_vexec_free(r);
			r = NULL;
			break;
		}
		perrs++;
		if (rc == 1 && r != NULL && sx_vexec_int64(r, 0, 0) != 3) {
			fprintf(stderr, "  parallel count(*): read %d failed, got "
			    "%lld\n", n, (long long)sx_vexec_int64(r, 0, 0));
			g_fail = 1;
		}
		if (r != NULL) sx_vexec_free(r);
		r = NULL;
	}
	CK(n < 4000 && errs > 0 && perrs > 0);
	/* CREATE INDEX resolves the table again to enter its cache: a run
	 * that succeeded has the index in use. */
	for (n = 1; n < 4000; n += n >= 8 ? 7 : 1) {
		snprintf(sql, sizeof sql, "CREATE INDEX zt_v%d ON zt(v)", n);
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		rc = sx_exec(db, sql, NULL);
		xstore_row_read_fail_at(0);
		if (rc == SX_OK && one_int(db, "SELECT count(*) FROM zt "
		    "WHERE v = 2") != 1)
			CK(0);
		CK(rc != SX_OK || zt_has_index(db, n));
		if (rc == SX_OK) {            /* keep zt's index list short */
			snprintf(sql, sizeof sql, "DROP INDEX zt_v%d", n);
			CK(sx_exec(db, sql, NULL) == SX_OK);
		}
		if (xstore_row_read_faults() == faults)
			break;
		errs++;
	}
	CK(n < 4000);
	printf("  ok   read errors: with the catalog cache full, %d statement "
	    "and %d parallel runs with a failed catalog read fail\n", errs,
	    perrs);
}

/* 11: a correlated subquery's inner run reads with the n-th base-scan
 * read failing (xstore_scan_read_fail_at).  The inner run cannot fail
 * its outer expression, so the statement must fail at its end; it never
 * answers with the inner result taken for NULL or "no row". */
static void
case_corr(sx_db *db)
{
	static const struct { const char *sql; int64_t want; } q[] = {
		{ "SELECT count(*) FROM co WHERE EXISTS (SELECT 1 FROM cw "
		    "WHERE cw.x = co.j)", 3 },
		{ "SELECT count(*) FROM co WHERE NOT EXISTS (SELECT 1 FROM cw "
		    "WHERE cw.x = co.j)", 0 },
		{ "SELECT sum((SELECT x FROM cw WHERE cw.x = co.j)) FROM co", 6 },
	};
	int i, n, errs = 0;
	int64_t got;
	CK(sx_exec(db, "CREATE TABLE co(k INTEGER PRIMARY KEY, j INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "INSERT INTO co VALUES(1, 1), (2, 2), (3, 3)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "CREATE TABLE cw(k INTEGER PRIMARY KEY, x INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "INSERT INTO cw VALUES(1, 1), (2, 2), (3, 3)",
	    NULL) == SX_OK);
	for (i = 0; i < (int)(sizeof q / sizeof q[0]); i++)
		for (n = 1; n < 100; n++) {
			xstore_scan_read_fail_at(n);
			got = one_int(db, q[i].sql);
			if (xstore_scan_read_fail_at(0) > 0) {   /* none failed */
				CK(got == q[i].want);
				break;
			}
			errs++;
			if (got != -2) {
				fprintf(stderr, "  %s: scan read %d failed, got %lld\n",
				    q[i].sql, n, (long long)got);
				g_fail = 1;
			} else {
				ck_read_msg(db, q[i].sql, n);
			}
		}
	CK(errs > 0);
	printf("  ok   read errors: correlated subqueries with each of %d scan "
	    "reads failing fail\n", errs);
}

/* The catalog as a string: every table's id, then every index. */
static void
cat_snap(sx_db *db, bt_t *bt, char *out, size_t cap)
{
	static const char *const names[] = { "p", "m", "s", "u", "c1", "c2",
		"c3" };
	xstore_index_info_t ix[8];
	size_t off = 0;
	uint32_t id;
	int i, j, n;
	(void)db;
	out[0] = '\0';
	for (i = 0; i < (int)(sizeof names / sizeof names[0]); i++) {
		if (xstore_table_id(bt, names[i], &id) != 1)
			id = 0;
		off += (size_t)snprintf(out + off, cap - off, "%s=%u:", names[i],
		    (unsigned)id);
		n = xstore_index_list(bt, names[i], ix, 8);
		for (j = 0; j < n && off < cap; j++)
			off += (size_t)snprintf(out + off, cap - off, "%s/%u,",
			    ix[j].name, (unsigned)ix[j].idx_id);
	}
}

/* Sweep the n-th row read failing over DDL `sql`.  A failed run must
 * leave the catalog as it was before; the run with no failed read must
 * succeed.  Returns the failed runs. */
static int
sweep_ddl(sx_db *db, bt_t *bt, const char *sql)
{
	char before[1024], after[1024];
	int n, rc, errs = 0, faults;
	cat_snap(db, bt, before, sizeof before);
	for (n = 1; n < 1000; n++) {
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		rc = sx_exec(db, sql, NULL);
		xstore_row_read_fail_at(0);
		if (xstore_row_read_faults() == faults) {
			CK(rc == SX_OK);
			break;
		}
		errs++;
		cat_snap(db, bt, after, sizeof after);
		if (rc != SX_OK && strstr(sx_errmsg(db), "I/O error") == NULL) {
			fprintf(stderr, "  %s: read %d failed: \"%s\"\n", sql, n,
			    sx_errmsg(db));
			g_fail = 1;
		}
		if (rc == SX_OK || strcmp(before, after) != 0) {
			fprintf(stderr, "  %s: read %d failed: rc %d\n    before %s\n"
			    "    after  %s\n", sql, n, rc, before, after);
			g_fail = 1;
		}
	}
	CK(n < 1000);
	return errs;
}

/* 6: the catalog. */
static void
case_catalog(sx_db *db, bt_t *bt)
{
	uint32_t a = 0, b = 0, c = 0;
	int n = 0;
	CK(sx_exec(db, "CREATE TABLE c1(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(db, "DROP TABLE c1", NULL) == SX_OK);
	/* A CREATE of a new name, the index id allocation, RENAME and DROP
	 * all read the catalog tree (the name cache cannot say a name is
	 * free, or that an id is unused). */
	n += sweep_ddl(db, bt, "CREATE TABLE c2(k INTEGER PRIMARY KEY, "
	    "v INTEGER)");
	n += sweep_ddl(db, bt, "CREATE INDEX c2_v ON c2(v)");
	CK(sx_exec(db, "CREATE INDEX c2_w ON c2(v, k)", NULL) == SX_OK);
	n += sweep_ddl(db, bt, "DROP INDEX c2_w");
	n += sweep_ddl(db, bt, "ALTER TABLE c2 RENAME TO c3");
	CK(xstore_table_id(bt, "c3", &b) == 1 && one_int(db,
	    "SELECT count(*) FROM c3") == 0);
	n += sweep_ddl(db, bt, "DROP TABLE c3");
	CK(sx_exec(db, "CREATE TABLE c1(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	CK(xstore_table_id(bt, "c1", &a) == 1);
	CK(xstore_table_id(bt, "p", &c) == 1);
	CK(a > b && b > c);      /* each CREATE took a new id */
	printf("  ok   read errors: DDL with each of %d catalog reads failing "
	    "fails and leaves the catalog as it was\n", n);
}

/* 7: the index catalog load of a rebuild (and of the open). */
static void
case_idxcat(sx_db *db, bt_t *bt)
{
	xstore_index_info_t ix[4];
	char sql[96];
	int n, rc, errs = 0, faults;
	/* Two definitions, so a failed read can land between them. */
	CK(sx_exec(db, "CREATE INDEX p_v ON p(v)", NULL) == SX_OK);
	CK(sx_exec(db, "CREATE INDEX p_kv ON p(k, v)", NULL) == SX_OK);
	CK(xstore_index_list(bt, "p", ix, 4) == 2);
	for (n = 1; n < 1000; n++) {
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		rc = xstore_index_rebuild_all(bt);
		xstore_row_read_fail_at(0);
		if (xstore_row_read_faults() == faults) {
			CK(rc == 0);
			break;
		}
		errs++;
		CK(rc == XTC_E_IO);
		CK(xstore_index_trust_tag(bt) == 0);
	}
	CK(n < 1000 && errs > 2);
	CK(xstore_index_list(bt, "p", ix, 4) == 2);
	snprintf(sql, sizeof sql, "SELECT count(*) FROM p WHERE v = %lld",
	    (long long)g_v);
	CK(one_int(db, sql) == 1);         /* through the index */
	printf("  ok   read errors: an index rebuild with each of %d catalog "
	    "reads failing fails\n", errs);
}

/* 8: version GC. */
static void
case_gc(sx_db *db)
{
	uint64_t e0;
	int n, r, errs = 0, faults, i;
	char sql[80];
	CK(sx_exec(db, "CREATE TABLE g(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	for (i = 1; i <= 50; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO g VALUES(%d, 0)", i);
		CK(sx_exec(db, sql, NULL) == SX_OK);
	}
	xstore_gc_set_batch(8);            /* several batches */
	for (n = 1; n < 1000; n++) {
		CK(sx_exec(db, "UPDATE g SET v = v + 1", NULL) == SX_OK);
		e0 = xstore_read_errors();
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		r = xstore_gc_run((struct xsql *)db);
		xstore_row_read_fail_at(0);
		CK(r >= 0);
		if (xstore_row_read_faults() == faults)
			break;
		errs++;
		CK(xstore_read_errors() > e0);
		CK(one_int(db, "SELECT count(*) FROM g") == 50);
		CK(one_int(db, "SELECT sum(v) FROM g") == 50 * n);
	}
	xstore_gc_set_batch(0);
	CK(n < 1000 && errs > 0);
	CK(xstore_gc_run((struct xsql *)db) >= 0);
	CK(one_int(db, "SELECT sum(v) FROM g") == 50 * n);
	printf("  ok   read errors: GC with each of %d reads failing stops, "
	    "counts the error, loses nothing\n", errs);
}

/* 8, the engine: GC of deleted rows in 1-key batches with the n-th read
 * failing, then a clean restart.  A GC stopped by the error must leave
 * each deleted row's tombstone while any older version stays under it:
 * the restart reloads the rows from the tree's newest versions, and a
 * version left without its tombstone comes back as a live row. */
static void
case_gc_restart(void)
{
	char path[256], walp[300], sql[64];
	sx_db *h = NULL;
	int n, i, errs = 0, faults, fd;
	t_tmpl(path, sizeof path, "sqlxtc-read-errors-gc");
	fd = mkstemp(path);
	if (fd < 0) { g_fail = 1; return; }
	close(fd);
	snprintf(walp, sizeof walp, "%s-wal", path);
	for (n = 1; n < 1000; n++) {
		t_store_rm(path);
		CK(sx_storage_open(path, 256) == SX_OK);
		CK(sx_open(":memory:", &h) == SX_OK);
		CK(sx_exec(h, "CREATE TABLE d(k INTEGER PRIMARY KEY, v INTEGER)",
		    NULL) == SX_OK);
		for (i = 1; i <= 6; i++) {
			snprintf(sql, sizeof sql, "INSERT INTO d VALUES(%d, %d)",
			    i, i);
			CK(sx_exec(h, sql, NULL) == SX_OK);
		}
		CK(sx_exec(h, "UPDATE d SET v = v + 100", NULL) == SX_OK);
		CK(sx_exec(h, "DELETE FROM d", NULL) == SX_OK);
		xstore_gc_set_batch(1);
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		CK(xstore_gc_run((struct xsql *)h) >= 0);
		xstore_row_read_fail_at(0);
		xstore_gc_set_batch(0);
		CK(one_int(h, "SELECT count(*) FROM d") == 0);
		sx_close(h);
		CK(sx_storage_close() == SX_OK);
		CK(sx_storage_open(path, 256) == SX_OK);
		CK(sx_open(":memory:", &h) == SX_OK);
		if (one_int(h, "SELECT count(*) FROM d") != 0) {
			fprintf(stderr, "  GC read %d failed: %lld deleted rows "
			    "back after a restart\n", n,
			    (long long)one_int(h, "SELECT count(*) FROM d"));
			g_fail = 1;
		}
		sx_close(h);
		CK(sx_storage_close() == SX_OK);
		if (xstore_row_read_faults() == faults)
			break;
		errs++;
	}
	CK(n < 1000 && errs > 0);
	t_store_rm(path);
	printf("  ok   read errors: GC with each of %d reads failing leaves no "
	    "deleted row to come back at a restart\n", errs);
}

/* 9, the engine: a row-log install that fails (out of memory) after the
 * commit's log record is durable.  The commit has happened: it reports
 * success, the store fail-stops (writes refused), and after a crash the
 * next open has the row, through its index too.  Once for an autocommit
 * INSERT, once for a COMMIT. */
static void
case_install(void)
{
	static const char *const how[2] = { "INSERT INTO i VALUES(2, 20)",
		"COMMIT" };
	char path[256], walp[300];
	sx_db *h = NULL;
	int t, fd;
	t_tmpl(path, sizeof path, "sqlxtc-read-errors-install");
	fd = mkstemp(path);
	if (fd < 0) { g_fail = 1; return; }
	close(fd);
	snprintf(walp, sizeof walp, "%s-wal", path);
	for (t = 0; t < 2; t++) {
		t_store_rm(path);
		CK(sx_storage_open(path, 256) == SX_OK);
		CK(sx_open(":memory:", &h) == SX_OK);
		CK(sx_exec(h, "CREATE TABLE i(k INTEGER PRIMARY KEY, v INTEGER)",
		    NULL) == SX_OK);
		CK(sx_exec(h, "CREATE INDEX i_v ON i(v)", NULL) == SX_OK);
		CK(sx_exec(h, "INSERT INTO i VALUES(1, 10)", NULL) == SX_OK);
		if (t == 1) {
			CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
			CK(sx_exec(h, "INSERT INTO i VALUES(2, 20)", NULL) ==
			    SX_OK);
		}
		(void)rl_install_fail_at(1);
		if (sx_exec(h, how[t], NULL) != SX_OK) {
			fprintf(stderr, "  %s: a durable commit reported \"%s\"\n",
			    how[t], sx_errmsg(h));
			g_fail = 1;
		}
		(void)rl_install_fail_at(0);
		CK(xstore_wal_failed() == 1);
		CK(sx_exec(h, "INSERT INTO i VALUES(3, 30)", NULL) != SX_OK);
		sx_close(h);
		sx_storage_abandon();
		CK(sx_storage_open(path, 256) == SX_OK);
		CK(sx_open(":memory:", &h) == SX_OK);
		CK(one_int(h, "SELECT count(*) FROM i") == 2);
		CK(one_int(h, "SELECT count(*) FROM i WHERE v = 20") == 1);
		CK(one_int(h, "SELECT count(*) FROM i WHERE v + 0 = 20") == 1);
		sx_close(h);
		CK(sx_storage_close() == SX_OK);
	}
	t_store_rm(path);
	printf("  ok   read errors: a failed row-log install after a durable "
	    "commit reports it, fail-stops, and the next open has it\n");
}

/* 7, the engine: sx_storage_open with the n-th catalog read failing. */
static void
case_open(void)
{
	char path[256], sql[64];
	sx_db *h = NULL;
	xstore_index_info_t ix[4];
	int n, rc, errs = 0, faults, fd;
	t_tmpl(path, sizeof path, "sqlxtc-read-errors-open");
	fd = mkstemp(path);
	if (fd < 0) { g_fail = 1; return; }
	close(fd);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE o(k INTEGER PRIMARY KEY, v INTEGER UNIQUE)",
	    NULL) == SX_OK);
	CK(sx_exec(h, "INSERT INTO o VALUES(1, 1)", NULL) == SX_OK);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	for (n = 1; n < 1000; n++) {
		faults = xstore_row_read_faults();
		xstore_row_read_fail_at(n);
		rc = sx_storage_open(path, 256);
		xstore_row_read_fail_at(0);
		if (xstore_row_read_faults() == faults) {
			CK(rc == SX_OK);
			break;
		}
		if (rc == SX_OK) {      /* the read was not the index catalog's */
			CK(xstore_index_list(sx_storage_bt(), "o", ix, 4) == 1);
			CK(sx_storage_close() == SX_OK);
			continue;
		}
		errs++;
	}
	CK(n < 1000 && errs > 0);
	CK(xstore_index_list(sx_storage_bt(), "o", ix, 4) == 1);
	CK(sx_open(":memory:", &h) == SX_OK);
	snprintf(sql, sizeof sql, "INSERT INTO o VALUES(2, 1)");
	CK(sx_exec(h, sql, NULL) == SX_CONSTRAINT);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	t_store_rm(path);
	printf("  ok   read errors: an open with each of %d catalog reads "
	    "failing fails; the next has every index\n", errs);
}

int
main(void)
{
	bm_t *bm = NULL;
	bt_t *bt = NULL;
	sx_db *db = NULL;
	bm_opts_t bo = BM_OPTS_DEFAULT;
	char path[256], logp[300];
	wal_t *wal = NULL;
	wal_opts_t wo;
	int fd;

	t_tmpl(path, sizeof path, "sqlxtc-read-errors");
	fd = mkstemp(path);
	if (fd < 0) return 1;
	close(fd);
	/* A log, so a large transaction spills to the staging area. */
	snprintf(logp, sizeof logp, "%s-wal", path);
	memset(&wo, 0, sizeof wo);
	wo.path = logp; wo.window_ns = 500000; wo.max_batch = 256;
	if (wal_open(&wo, &wal) != XTC_OK) return 1;
	bo.path = path; bo.page_size = PAGE_SZ; bo.n_frames = 256;
	if (bm_create(&bo, &bm) != XTC_OK || bt_open(bm, &bt) != XTC_OK)
		return 1;
	xstore_set_wal((struct wal *)wal);
	if (sx_open_bt(bt, &db) != SX_OK)
		return 1;
	case_pk(db, bt);
	case_ww(db);
	case_spill(db);
	case_maxrowid(db);
	case_autorowid(db);
	case_umap(db);
	case_catalog(db, bt);
	case_idxcat(db, bt);
	case_gc(db);
	case_reuse(db, bt);
	case_catcache(db);
	case_corr(db);
	sx_close(db);
	xstore_set_wal(NULL);
	bt_close(bt); bm_destroy(bm);
	wal_close(wal);
	unlink(path); unlink(logp);
	case_open();
	case_gc_restart();
	case_install();
	if (g_fail) return 1;
	printf("test_read_errors: OK\n");
	return 0;
}
