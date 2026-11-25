/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_drop_id.c
 *	A dropped table's or index's id is never handed out again, and a
 *	new table never shows a dropped table's rows.  Ids were allocated
 *	as one past the largest catalog rowid; DROP TABLE only tombstoned
 *	the catalog row and left the rows, and both the clean close's
 *	version GC and the log dump of a crash rebuild removed the
 *	tombstone.  The next CREATE then took the dropped id and read the
 *	dropped table's rows as its own.
 *
 *	Eight cases, each on a fresh store: a clean close and reopen; a
 *	crash after a log compaction (the rebuild replays the dump); a
 *	crash with the whole log (the rebuild replays the DROP itself);
 *	and a store that already lost a dropped table's tombstone while
 *	its rows stayed (what an older release leaves), whose next CREATE
 *	must still get a fresh id; and a tombstone written without the
 *	high-water row (a DROP by an older release), which neither a crash
 *	rebuild nor GC may forget, with and without index entries in the
 *	store; a catalog tombstone above the mark, which GC keeps; and a
 *	scan of a transaction that began before the DROP, which GC must
 *	leave whole.  The first three also check that the
 *	dropped table's rows are gone once the store has closed cleanly.
 *	Off a loop.
 */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "btree.h"
#include "engine.h"
#include "rowlog.h"
#include "xstore.h"
#include "xtc.h"
#include "t_tmp.h"

/* The index catalog's table id (xstore.c XS_IDXCAT_TABLEID). */
#define IDXCAT 0xFFFFFFFDu

enum { REOPEN_CLEAN, REOPEN_CRASH_DUMP, REOPEN_CRASH_LOG };

static const char *const k_mode[] = { "clean close", "crash after a dump",
	"crash with the whole log" };

/* First column of the first row as an integer; -2 when the statement
 * fails (at prepare or at step). */
static int64_t
one(sx_db *h, const char *sql)
{
	sx_stmt *st = NULL;
	int64_t v = -2;
	if (sx_prepare(h, sql, -1, &st, NULL) != SX_OK) return -2;
	if (sx_step(st) == SX_ROW) v = sx_column_int64(st, 0);
	sx_finalize(st);
	return v;
}

/* The id of table `name`, or 0 if it is unknown. */
static uint32_t
table_id(const char *name)
{
	uint32_t id = 0;
	return xstore_table_id(sx_storage_bt(), name, &id) > 0 ? id : 0;
}

/* The largest rowid of table `tid` (any version), or -1 when it cannot
 * be read. */
static int64_t
max_rowid(uint32_t tid)
{
	int64_t mx = 0;
	return xstore_max_rowid(sx_storage_bt(), tid, &mx) == XTC_OK ? mx : -1;
}

/* The id of index `name` on `table`, or 0 if there is none. */
static uint32_t
index_id(const char *table, const char *name)
{
	xstore_index_info_t ix[8];
	int n = xstore_index_list(sx_storage_bt(), table, ix, 8), i;
	for (i = 0; i < n; i++)
		if (strcmp(ix[i].name, name) == 0) return ix[i].idx_id;
	return 0;
}

/* Whether catalog row (`cat`, `rid`) is live: its current version, in
 * the store's row log, is not a tombstone.  -1 if the row log cannot
 * be read. */
static int
cat_has(uint32_t cat, int64_t rid)
{
	rowlog_t *rl = bt_user(sx_storage_bt());
	rl_ver_t v;
	int rc;

	if (rl == NULL)
		return -1;
	rc = rl_get(rl, cat, rid, &v, NULL, 0);
	return rc == 1 ? !(v.flags & RL_F_DELETED) : rc;
}

/* 1 if catalog `cat` row `rid`'s current version is a tombstone, 0 if
 * it is live or absent, or a read's negative code. */
static int
cat_tomb(uint32_t cat, int64_t rid)
{
	rowlog_t *rl = bt_user(sx_storage_bt());
	rl_ver_t v;
	int rc;

	if (rl == NULL)
		return -1;
	rc = rl_get(rl, cat, rid, &v, NULL, 0);
	return rc == 1 ? (v.flags & RL_F_DELETED) != 0 : rc;
}

/* Close the store the way `mode` names, then open it again. */
static void
reopen(const char *path, int mode)
{
	if (mode == REOPEN_CLEAN)
		CK(sx_storage_close() == SX_OK);
	else {
		if (mode == REOPEN_CRASH_DUMP)
			CK(sx_storage_checkpoint() == SX_OK);
		sx_storage_abandon();
	}
	CK(sx_storage_open(path, 256) == SX_OK);
}

/* Remove a store's files. */
static void
unlink_store(const char *path)
{
	char p[320];
	unlink(path);
	t_store_rm(path);
	snprintf(p, sizeof p, "%s.dwb", path); unlink(p);
}

/*
 * Tables a and b (b holds a row and an index), an extra index on a;
 * drop b and the extra index, close and reopen as `mode` says, then a
 * new table and a new index must take ids past every one handed out,
 * and the new table must be empty.
 */
static void
drop_case(int mode)
{
	char path[256];
	sx_db *h = NULL;
	uint32_t ta, tb, ia, ib, ix, td, inew;
	int fd;

	t_tmpl(path, sizeof path, "sqlxtc-dropid");
	if ((fd = mkstemp(path)) < 0) { CK(0); return; }
	close(fd);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE a(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE b(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	CK(sx_exec(h, "INSERT INTO a VALUES(1, 'live-a-row')", NULL) == SX_OK);
	CK(sx_exec(h, "INSERT INTO b VALUES(1, 'old-b-row')", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX a_v ON a(v)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX b_v ON b(v)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX a_k ON a(k)", NULL) == SX_OK);
	ta = table_id("a"); tb = table_id("b");
	ia = index_id("a", "a_v"); ib = index_id("b", "b_v");
	ix = index_id("a", "a_k");
	CK(ta != 0 && tb > ta && ia != 0 && ib > ia && ix > ib);
	CK(sx_exec(h, "DROP TABLE b", NULL) == SX_OK);
	CK(sx_exec(h, "DROP INDEX a_k", NULL) == SX_OK);
	sx_close(h);
	reopen(path, mode);

	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE d(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX a_k2 ON a(k)", NULL) == SX_OK);
	td = table_id("d");
	inew = index_id("a", "a_k2");
	printf("  %-24s dropped table %u, index %u; new table %u, index %u\n",
	    k_mode[mode], tb, ix, td, inew);
	CK(td > tb);
	CK(inew > ix);
	CK(one(h, "SELECT count(*) FROM d") == 0);
	CK(one(h, "SELECT count(*) FROM b") == -2);
	CK(one(h, "SELECT count(*) FROM a") == 1);
	sx_close(h);
	/* Space: once the store has closed cleanly, the dropped table's
	 * rows are gone (GC).  The live table keeps its row.  The dropped
	 * catalog rows are not live, and the new index's is.  NB: their
	 * tombstones are NOT gone, unlike before the row log: they sit in a
	 * run, and the row log forgets nothing a run holds (rl_forget)
	 * until phase (d)'s merge rewrites the runs.  A leak of two catalog
	 * rows per DROP, never a wrong answer; cat_tomb() pins it so that
	 * phase (d) turns the check around. */
	CK(sx_storage_close() == SX_OK);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(max_rowid(tb) == 0);
	CK(max_rowid(ta) == 1);
	CK(cat_has(0, tb) == 0);
	CK(cat_has(IDXCAT, ix) == 0);
	CK(cat_has(IDXCAT, inew) == 1);
	CK(cat_tomb(0, tb) == 1);
	CK(cat_tomb(IDXCAT, ix) == 1);
	CK(sx_storage_close() == SX_OK);
	unlink_store(path);
}

/*
 * A store whose dropped table already lost its tombstone with its rows
 * left behind: rows under an id the catalog does not name.  The next
 * CREATE must not take that id, and GC must not remove the rows (no
 * tombstone says the table was dropped).
 */
static void
orphan_case(void)
{
	char path[256];
	sx_db *h = NULL;
	uint8_t rec[8] = { 0 };
	uint32_t ta, td;
	int fd;

	t_tmpl(path, sizeof path, "sqlxtc-dropid");
	if ((fd = mkstemp(path)) < 0) { CK(0); return; }
	close(fd);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE a(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	ta = table_id("a");
	CK(xstore_put_rec(sx_storage_bt(), ta + 4, 1, rec, (int)sizeof rec) == 0);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE d(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	td = table_id("d");
	printf("  %-24s rows left under table %u; new table %u\n",
	    "lost tombstone", ta + 4, td);
	CK(td > ta + 4);
	CK(one(h, "SELECT count(*) FROM d") == 0);
	sx_close(h);
	CK(max_rowid(ta + 4) == 1);
	CK(sx_storage_close() == SX_OK);
	unlink_store(path);
}

/*
 * A DROP made by a release without the high-water row: a catalog
 * tombstone the mark does not cover, here written directly.  The store
 * then goes through a clean close (GC, which runs because the tombstones
 * were logged), a crash rebuild (the log dump) and another clean close.
 * With `live_a`, table a keeps a row, so the store holds index entries;
 * without, it holds none, and GC must still reach the index catalog
 * (it sorts after the index entries).  None of them may drop either
 * tombstone or b's rows (the mark would not record the id), so the next
 * CREATE takes a fresh id; once a later DROP raises the mark past it,
 * the rows go.
 */
static void
unmarked_case(int live_a)
{
	char path[256];
	sx_db *h = NULL;
	uint32_t tb, td, ix, inew;
	int fd;

	t_tmpl(path, sizeof path, "sqlxtc-dropid");
	if ((fd = mkstemp(path)) < 0) { CK(0); return; }
	close(fd);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE a(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE b(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	if (live_a)
		CK(sx_exec(h, "INSERT INTO a VALUES(1, 'live-a-row')", NULL) ==
		    SX_OK);
	CK(sx_exec(h, "INSERT INTO b VALUES(1, 'old-b-row')", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX a_v ON a(v)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX a_k ON a(k)", NULL) == SX_OK);
	tb = table_id("b");
	ix = index_id("a", "a_k");
	CK(xstore_delete_rec(sx_storage_bt(), 0, (int64_t)tb) == 0);
	CK(xstore_delete_rec(sx_storage_bt(), IDXCAT, (int64_t)ix) == 0);
	sx_close(h);
	reopen(path, REOPEN_CLEAN);
	reopen(path, REOPEN_CRASH_DUMP);
	reopen(path, REOPEN_CLEAN);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE d(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX a_k2 ON a(k)", NULL) == SX_OK);
	td = table_id("d");
	inew = index_id("a", "a_k2");
	printf("  %-24s dropped table %u, index %u; new table %u, index %u\n",
	    live_a ? "unmarked tombstone" : "unmarked, no index entry",
	    tb, ix, td, inew);
	CK(td > tb);
	CK(inew > ix);
	CK(one(h, "SELECT count(*) FROM d") == 0);
	CK(max_rowid(tb) == 1);
	CK(sx_exec(h, "DROP TABLE d", NULL) == SX_OK);
	sx_close(h);
	reopen(path, REOPEN_CLEAN);
	CK(max_rowid(tb) == 0);
	CK(sx_storage_close() == SX_OK);
	unlink_store(path);
}

/*
 * A catalog tombstone above the high-water mark (an older release's DROP
 * of an id the mark never recorded, here written directly) is the only
 * record that its id was handed out, so GC must keep it in the row log
 * (xs_gc_interim_forget's mark clause) and the next CREATE must take an
 * id past it.  Unlike unmarked_case, no CREATE runs between the
 * tombstone and the GC to raise the mark over it first.
 */
static void
above_mark_case(void)
{
	char path[256];
	sx_db *h = NULL;
	uint32_t ta, gone, tn;
	int fd;

	t_tmpl(path, sizeof path, "sqlxtc-dropid");
	if ((fd = mkstemp(path)) < 0) { CK(0); return; }
	close(fd);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE a(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	ta = table_id("a");
	gone = ta + 5;
	CK(xstore_delete_rec(sx_storage_bt(), 0, (int64_t)gone) == 0);
	CK(cat_tomb(0, gone) == 1);
	CK(xstore_gc_run(h) >= 0);
	CK(cat_tomb(0, gone) == 1);
	CK(sx_exec(h, "CREATE TABLE n(k INTEGER PRIMARY KEY)", NULL) == SX_OK);
	tn = table_id("n");
	printf("  %-24s a tombstone for id %u above the mark (%u); new table %u\n",
	    "above the mark", gone, ta, tn);
	CK(tn > gone);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	unlink_store(path);
}

/*
 * The reclaim must not take rows a live snapshot still reads: a
 * transaction scans b, another connection drops b and runs GC, and the
 * scan must still see every row.  Once the transaction ends, GC takes
 * them.
 */
static void
snapshot_case(void)
{
	char path[256], sql[64];
	sx_db *h = NULL, *h2 = NULL;
	xstore_scan_t *s = NULL;
	const uint8_t *rec;
	int64_t rid;
	uint32_t tb;
	int fd, i, n = 0, rl;

	t_tmpl(path, sizeof path, "sqlxtc-dropid");
	if ((fd = mkstemp(path)) < 0) { CK(0); return; }
	close(fd);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_open(":memory:", &h2) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE b(k INTEGER PRIMARY KEY, v TEXT)", NULL) == SX_OK);
	for (i = 1; i <= 200; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO b VALUES(%d, 'row')", i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	tb = table_id("b");
	CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
	s = xstore_scan_open_txn(h, "b", 0, 0, 0, 0, 0);
	CK(s != NULL);
	if (s == NULL) return;
	while (n < 10 && xstore_scan_next(s, &rid, &rec, &rl) == 1)
		n++;
	CK(sx_exec(h2, "DROP TABLE b", NULL) == SX_OK);
	CK(xstore_gc_run(h2) >= 0);
	while (xstore_scan_next(s, &rid, &rec, &rl) == 1)
		n++;
	printf("  %-24s a scan open across DROP and GC read %d of 200 rows\n",
	    "snapshot held", n);
	CK(n == 200);
	xstore_scan_close(s);
	CK(sx_exec(h, "COMMIT", NULL) == SX_OK);
	CK(xstore_gc_run(h2) >= 0);
	CK(max_rowid(tb) == 0);
	sx_close(h);
	sx_close(h2);
	CK(sx_storage_close() == SX_OK);
	unlink_store(path);
}

int
main(void)
{
	CK(sx_init() == SX_OK);
	drop_case(REOPEN_CLEAN);
	drop_case(REOPEN_CRASH_DUMP);
	drop_case(REOPEN_CRASH_LOG);
	orphan_case();
	unmarked_case(1);
	unmarked_case(0);
	above_mark_case();
	snapshot_case();
	if (g_fail) { fprintf(stderr, "FAIL: test_drop_id\n"); return 1; }
	printf("  ok   a dropped table's or index's id is never reused\n");
	return 0;
}
