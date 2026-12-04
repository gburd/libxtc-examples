/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_txn_twice.c
 *	A transaction that writes one row more than once commits its LAST
 *	write, and a reopen must find that write, not an earlier one.  The
 *	commit used to log every write the transaction buffered, all under
 *	its one commit timestamp, while it applied only the last; the open's
 *	replay installed the frame's records in order and kept the first of
 *	a row's (an equal timestamp is not newer), so the store reopened
 *	with the transaction's first write of the row.
 *
 *	One transaction writes rows of table a several times over:
 *	  row 1   five UPDATEs (v + 1 each)
 *	  row 2   INSERT, then UPDATE
 *	  row 3   UPDATE, then DELETE
 *	  row 4   DELETE, then INSERT of the same rowid
 *	  rows 5, 6  UPDATE 5, UPDATE 6, UPDATE 5, UPDATE 6
 *	  row 7   two UPDATEs
 *	and a second one rewrites rows of table b with 3000-byte pads until
 *	its buffered writes spill (STEAL), so the commit reads its spilled
 *	payloads back.  Then the store is closed cleanly, or crashed
 *	(sx_storage_abandon), and reopened: every row must be the last
 *	write, row 3 absent, the index on a(v) complete and agreeing with
 *	the rows.  A second reopen must find the same.
 *
 *	Logs already on disk hold such frames (every engine with the row
 *	log, examples a9ad4b4 through 8484024, wrote them), so the last
 *	part appends one in that shape to a crashed store's WAL: a frame
 *	that writes row 1 three times and row 2 twice under one timestamp.
 *	The open must install each row's last record.
 *	And the log holds what the commit applied: a transaction that
 *	updates one row 100 times logs no more than two autocommit UPDATEs
 *	of it do.
 *
 *	A store that those engines reopened, and then flushed, holds the
 *	first write for good, and no open can bring the later ones back.
 *	Their clean close kept the indexes, which name the last write, under
 *	the index format 3 trust tag.  The fixed engine's first open of such
 *	a store checks those indexes against the rows before it rebuilds
 *	them, logs each table that disagrees at ERROR and counts it
 *	(sx_storage_index_mismatches), and opens.  The last part builds that
 *	state (the row put back to an earlier write at its own timestamp,
 *	flushed, the tag rewritten to format 3) and checks the error, and
 *	that a format 3 store with no such row opens silently.
 *	Off a loop (synchronous log).
 */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "btnode.h"
#include "btree.h"
#include "bufmgr.h"
#include "engine.h"
#include "rowlog.h"
#include "wal.h"
#include "xlog.h"
#include "xstore.h"
#include "xstore_share.h"
#include "xtc.h"
#include "xtc_log.h"
#include "t_tmp.h"

#define FRAMES 256
#define NPAD   3000
#define NSTEAL 120         /* 120 x 3000 bytes: past the 256 KiB spill mark */
/* The index trust tag v2026.11.29 to v2026.12.03 write at a clean close
 * ("XIDX", index format 3). */
#define TAG_V3 ((0x58494458ull << 32) | 3u)

static sx_db *g_h;

/* Run one statement; a failure is reported with its text. */
static void
ex(const char *sql)
{
	if (sx_exec(g_h, sql, NULL) != SX_OK) {
		fprintf(stderr, "FAIL: %s\n", sql);
		g_fail = 1;
	}
}

/* First column of the first row; -1 when there is no row, -2 when the
 * statement fails. */
static int64_t
one(const char *sql)
{
	sx_stmt *st = NULL;
	int64_t v = -1;
	int rc;

	if (sx_prepare(g_h, sql, -1, &st, NULL) != SX_OK)
		return -2;
	rc = sx_step(st);
	if (rc == SX_ROW)
		v = sx_column_int64(st, 0);
	else if (rc != SX_DONE)
		v = -2;
	sx_finalize(st);
	return v;
}

/* Check one query's value, naming the phase. */
static void
want(const char *when, const char *sql, int64_t v)
{
	int64_t got = one(sql);

	if (got != v) {
		fprintf(stderr, "FAIL %s: %s is %lld, want %lld\n", when, sql,
		    (long long)got, (long long)v);
		g_fail = 1;
	}
}

static void
populate(void)
{
	char sql[NPAD + 128], pad[NPAD + 1];
	int i;

	memset(pad, 'p', NPAD);
	pad[NPAD] = '\0';
	ex("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER)");
	ex("CREATE INDEX a_v ON a(v)");
	ex("CREATE TABLE b(id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)");
	ex("INSERT INTO a VALUES(1, 0)");
	for (i = 3; i <= 7; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO a VALUES(%d, %d)", i, i);
		ex(sql);
	}
	for (i = 1; i <= 4; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO b VALUES(%d, 0, '%s')", i,
		    pad);
		ex(sql);
	}
}

/* The two transactions that write rows more than once. */
static void
rewrite(void)
{
	char sql[NPAD + 128], pad[NPAD + 1];
	int i;

	ex("BEGIN");
	for (i = 0; i < 5; i++)
		ex("UPDATE a SET v = v + 1 WHERE id = 1");
	ex("INSERT INTO a VALUES(2, 20)");
	ex("UPDATE a SET v = 21 WHERE id = 2");
	ex("UPDATE a SET v = 30 WHERE id = 3");
	ex("DELETE FROM a WHERE id = 3");
	ex("DELETE FROM a WHERE id = 4");
	ex("INSERT INTO a VALUES(4, 40)");
	ex("UPDATE a SET v = 51 WHERE id = 5");
	ex("UPDATE a SET v = 61 WHERE id = 6");
	ex("UPDATE a SET v = 52 WHERE id = 5");
	ex("UPDATE a SET v = 62 WHERE id = 6");
	ex("UPDATE a SET v = 71 WHERE id = 7");
	ex("UPDATE a SET v = 72 WHERE id = 7");
	ex("COMMIT");

	ex("BEGIN");
	for (i = 1; i <= NSTEAL; i++) {
		memset(pad, 'a' + i % 26, NPAD);
		pad[NPAD] = '\0';
		snprintf(sql, sizeof sql, "UPDATE b SET v = %d, pad = '%s' "
		    "WHERE id = %d", i, pad, 1 + i % 4);
		ex(sql);
	}
	ex("COMMIT");
}

/* Every row is its transaction's last write, and the index agrees. */
static void
check(const char *when)
{
	uint64_t miss = 0, stale = 0;
	char sql[128];
	int i;

	want(when, "SELECT v FROM a WHERE id = 1", 5);
	want(when, "SELECT v FROM a WHERE id = 2", 21);
	want(when, "SELECT count(*) FROM a WHERE id = 3", 0);
	want(when, "SELECT v FROM a WHERE id = 4", 40);
	want(when, "SELECT v FROM a WHERE id = 5", 52);
	want(when, "SELECT v FROM a WHERE id = 6", 62);
	want(when, "SELECT v FROM a WHERE id = 7", 72);
	want(when, "SELECT count(*) FROM a", 6);
	/* Through the index: the last write's entry finds its row, and no
	 * row carries an earlier write's value. */
	want(when, "SELECT count(*) FROM a WHERE v = 5", 1);
	want(when, "SELECT count(*) FROM a WHERE v = 1", 0);
	want(when, "SELECT count(*) FROM a WHERE v = 51", 0);
	want(when, "SELECT count(*) FROM a WHERE v = 20", 0);
	/* b: row 1 + i % 4 last took v = i, for i = NSTEAL - 3 .. NSTEAL. */
	for (i = NSTEAL - 3; i <= NSTEAL; i++) {
		snprintf(sql, sizeof sql, "SELECT v FROM b WHERE id = %d",
		    1 + i % 4);
		want(when, sql, i);
		snprintf(sql, sizeof sql, "SELECT length(pad) FROM b WHERE "
		    "id = %d AND pad LIKE '%c%%'", 1 + i % 4, 'a' + i % 26);
		want(when, sql, NPAD);
	}
	if (xstore_index_check(sx_storage_bt(), &miss, &stale) < 1 ||
	    miss != 0) {
		fprintf(stderr, "FAIL %s: %llu rows missing from the index\n",
		    when, (unsigned long long)miss);
		g_fail = 1;
	}
}

/* Payload bytes the store's log has taken so far. */
static uint64_t
logged(void)
{
	wal_stats_t ws;

	memset(&ws, 0, sizeof ws);
	wal_get_stats(sx_storage_wal(), &ws);
	return ws.bytes;
}

/* One row updated 100 times in a transaction is one record in its
 * commit's frame, not 100. */
static void
frame_size(void)
{
	uint64_t b0, one, txn;
	int i;

	b0 = logged();
	ex("UPDATE a SET v = v + 1 WHERE id = 7");
	one = logged() - b0;
	b0 = logged();
	ex("BEGIN");
	for (i = 0; i < 100; i++)
		ex("UPDATE a SET v = v + 1 WHERE id = 7");
	ex("COMMIT");
	txn = logged() - b0;
	if (one == 0 || txn > 2 * one) {
		fprintf(stderr, "FAIL: a transaction that updated one row 100 "
		    "times logged %llu bytes, one UPDATE %llu\n",
		    (unsigned long long)txn, (unsigned long long)one);
		g_fail = 1;
	}
	ex("UPDATE a SET v = 72 WHERE id = 7");
}

/* Reopen after a clean close (crash 0) or a crash (crash 1). */
static void
reopen(const char *path, int crash)
{
	sx_close(g_h);
	g_h = NULL;
	if (crash)
		sx_storage_abandon();
	else
		CK(sx_storage_close() == SX_OK);
	CK(sx_storage_open(path, FRAMES) == SX_OK);
	CK(sx_open(":memory:", &g_h) == SX_OK);
}

static void
round_trip(const char *path, int crash)
{
	const char *how = crash ? "after a crash" : "after a clean close";

	t_store_rm(path);
	CK(sx_storage_open(path, FRAMES) == SX_OK);
	CK(sx_open(":memory:", &g_h) == SX_OK);
	populate();
	rewrite();
	if (!crash)
		frame_size();
	check("before the close");
	reopen(path, crash);
	check(how);
	reopen(path, crash);
	check(crash ? "after a second crash" : "after a second clean close");
	sx_close(g_h);
	g_h = NULL;
	CK(sx_storage_close() == SX_OK);
}

/* Append to p one XL_UPDATE of a's row rid at ts: v, or a tombstone
 * for v < 0.  Returns the new cursor, or NULL. */
static uint8_t *
put_upd(uint8_t *p, size_t cap, uint32_t tid, int64_t rid, uint64_t ts,
    int64_t v)
{
	uint8_t rec[16];
	xl_hdr_t h;
	xl_body_t b;
	int n, rl;

	rec[0] = 1;            /* one payload column: v */
	rl = xstore_rec_put(rec, 1, (int)sizeof rec, XSTORE_C_INT, v, 0,
	    NULL, 0);
	if (rl < 0)
		return NULL;
	h.type = XL_UPDATE; h.txn_id = ts; h.prev_lsn = 0;
	memset(&b, 0, sizeof b);
	b.tableid = tid; b.rowid = rid; b.commit_ts = ts;
	b.flags = v < 0 ? XS_F_DELETED : 0;
	b.redo = v < 0 ? NULL : rec;
	b.redo_len = v < 0 ? 0 : (uint16_t)rl;
	if ((n = xl_enc_update(p, cap, &h, &b)) < 0)
		return NULL;
	return p + n;
}

/*
 * A frame as the engines before the fix wrote it: row 1 written three
 * times (v 1, 2, 3), row 2 inserted and deleted, row 5 written twice,
 * interleaved, under one timestamp, appended to a crashed store's WAL.
 */
static void
old_frame(const char *path)
{
	char dir[600];
	uint8_t fr[1024], *p = fr, *e = fr + sizeof fr;
	wal_opts_t wo;
	wal_t *w = NULL;
	xl_hdr_t h;
	uint32_t tid = 0;
	uint64_t ts, lsn = 0;
	int n;

	t_store_rm(path);
	CK(sx_storage_open(path, FRAMES) == SX_OK);
	CK(sx_open(":memory:", &g_h) == SX_OK);
	ex("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER)");
	ex("INSERT INTO a VALUES(1, 0)");
	ex("INSERT INTO a VALUES(5, 50)");
	CK(xstore_table_id(sx_storage_bt(), "a", &tid) == 1);
	ts = xstore_clock() + 1000;
	sx_close(g_h);
	g_h = NULL;
	sx_storage_abandon();

	p = put_upd(p, (size_t)(e - p), tid, 1, ts, 1);
	if (p != NULL) p = put_upd(p, (size_t)(e - p), tid, 2, ts, 20);
	if (p != NULL) p = put_upd(p, (size_t)(e - p), tid, 1, ts, 2);
	if (p != NULL) p = put_upd(p, (size_t)(e - p), tid, 5, ts, 51);
	if (p != NULL) p = put_upd(p, (size_t)(e - p), tid, 2, ts, -1);
	if (p != NULL) p = put_upd(p, (size_t)(e - p), tid, 1, ts, 3);
	if (p != NULL) p = put_upd(p, (size_t)(e - p), tid, 5, ts, 52);
	CK(p != NULL);
	if (p == NULL)
		return;
	h.type = XL_COMMIT; h.txn_id = ts; h.prev_lsn = 0;
	CK((n = xl_enc_simple(p, (size_t)(e - p), &h)) > 0);
	p += n > 0 ? n : 0;

	snprintf(dir, sizeof dir, "%s-wal", path);
	memset(&wo, 0, sizeof wo);
	wo.path = dir;
	wo.window_ns = 500LL * 1000;
	wo.max_batch = 256;
	wo.append = 1;
	wo.segment_bytes = 64ull << 20;
	CK(wal_open(&wo, &w) == XTC_OK);
	if (w == NULL)
		return;
	CK(wal_commit_sync(w, fr, (uint32_t)(p - fr), &lsn) == XTC_OK);
	wal_close(w);

	CK(sx_storage_open(path, FRAMES) == SX_OK);
	CK(sx_open(":memory:", &g_h) == SX_OK);
	want("an old-format frame", "SELECT v FROM a WHERE id = 1", 3);
	want("an old-format frame", "SELECT count(*) FROM a WHERE id = 2", 0);
	want("an old-format frame", "SELECT v FROM a WHERE id = 5", 52);
	want("an old-format frame", "SELECT count(*) FROM a", 2);
	sx_close(g_h);
	g_h = NULL;
	CK(sx_storage_close() == SX_OK);
}

/* The ERROR lines an open writes, through a log sink (they go to the
 * default logger).  g_err holds the first, g_nerr counts them. */
static char g_err[1024];
static int  g_nerr;

static int
err_sink(void *user, xtc_log_level_t lvl, const char *buf, size_t len)
{
	(void)user;
	if (lvl < XTC_LOG_ERROR)
		return 0;
	if (g_nerr++ == 0)
		snprintf(g_err, sizeof g_err, "%.*s", (int)len, buf);
	return 0;
}

/* Open path with the ERROR lines captured, and an sx_db on it. */
static void
open_logged(const char *path)
{
	xtc_log_opts_t o = XTC_LOG_OPTS_INIT;
	xtc_log_t *log = NULL;

	g_err[0] = '\0';
	g_nerr = 0;
	o.floor = XTC_LOG_WARN;
	o.sink = err_sink;
	CK(xtc_log_create(&o, &log) == XTC_OK);
	CK(xtc_log_set_default(log) == XTC_OK);
	CK(sx_storage_open(path, FRAMES) == SX_OK);
	(void)xtc_log_drain(log);
	(void)xtc_log_set_default(NULL);
	xtc_log_destroy(log);
	CK(sx_open(":memory:", &g_h) == SX_OK);
}

/* Rewrite the closed store's index trust tag (superblock word 0) to tag,
 * the way the engine opens its page file. */
static void
set_tag(const char *path, uint64_t tag)
{
	bm_opts_t o = BM_OPTS_DEFAULT;
	bm_t *bm = NULL;
	bt_t *bt = NULL;

	o.path = path;
	o.reopen = 1;
	o.lsn_off = 0;
	o.cksum_off = BTNODE_CKSUM_OFF;
	o.cksum = wal_crc32c;
	CK(bm_create(&o, &bm) == XTC_OK);
	if (bm == NULL)
		return;
	CK(bt_reopen(bm, &bt) == XTC_OK);
	if (bt != NULL) {
		CK(bt_get_ext(bt, 0) != 0);         /* the close trusted them */
		bt_set_ext(bt, 0, tag);
		CK(bt_write_super(bt) == XTC_OK && bm_sync(bm) == XTC_OK);
		bt_close(bt);
	}
	bm_destroy(bm);
}

/*
 * A store a release from v2026.11.29 to v2026.12.03 reopened and flushed
 * (revert 1), or one with no such row (revert 0), as the fixed engine
 * first opens it.  The row log holds the reverted row at its own commit
 * timestamp, as that replay left it, while the indexes the close kept
 * name the transaction's last write: the open reports the mismatch,
 * rebuilds the indexes and serves the row as it is.  With nothing
 * reverted it reports nothing.  The next open trusts the rebuilt
 * indexes (format 4) and reports nothing either way.
 */
static void
format3(const char *path, int revert)
{
	const char *when = revert ? "a reverted format 3 store"
	    : "a format 3 store";
	uint8_t rec[16];
	uint32_t tid = 0;
	uint64_t r0;
	rl_ver_t v;
	int i, n;

	t_store_rm(path);
	CK(sx_storage_open(path, FRAMES) == SX_OK);
	CK(sx_open(":memory:", &g_h) == SX_OK);
	ex("CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER)");
	ex("CREATE INDEX a_v ON a(v)");
	ex("INSERT INTO a VALUES(1, 0)");
	ex("BEGIN");
	for (i = 0; i < 5; i++)
		ex("UPDATE a SET v = v + 1 WHERE id = 1");
	ex("COMMIT");
	if (revert) {
		rowlog_t *rl = bt_user(sx_storage_bt());

		CK(xstore_table_id(sx_storage_bt(), "a", &tid) == 1);
		CK(rl != NULL && rl_get(rl, tid, 1, &v, NULL, 0) == 1);
		rec[0] = 1;
		n = xstore_rec_put(rec, 1, (int)sizeof rec, XSTORE_C_INT, 1, 0,
		    NULL, 0);
		CK(n > 0 && rl != NULL &&
		    rl_install(rl, tid, 1, v.ts, 0, rec, (uint32_t)n, v.ts) == 1);
	}
	CK(sx_storage_checkpoint() == SX_OK);
	sx_close(g_h);
	g_h = NULL;
	CK(sx_storage_close() == SX_OK);
	set_tag(path, TAG_V3);

	r0 = xstore_index_rebuild_count();
	open_logged(path);
	CK(xstore_index_rebuild_count() == r0 + 1);
	if (revert) {
		CK(sx_storage_index_mismatches() > 0);
		CK(g_nerr == 1 && strstr(g_err, "table a: index a_v") != NULL &&
		    strstr(g_err, "KNOWN_ISSUES") != NULL);
		want(when, "SELECT v FROM a WHERE id = 1", 1);
		want(when, "SELECT count(*) FROM a WHERE v = 1", 1);
		printf("  %s: %s\n", when, g_err);
	} else {
		CK(sx_storage_index_mismatches() == 0 && g_nerr == 0);
		want(when, "SELECT v FROM a WHERE id = 1", 5);
		want(when, "SELECT count(*) FROM a WHERE v = 5", 1);
	}
	if (g_fail)
		fprintf(stderr, "FAIL %s: %llu mismatches, %d ERROR lines: %s\n",
		    when, (unsigned long long)sx_storage_index_mismatches(),
		    g_nerr, g_err);
	sx_close(g_h);
	g_h = NULL;
	CK(sx_storage_close() == SX_OK);

	r0 = xstore_index_rebuild_count();
	open_logged(path);
	CK(xstore_index_rebuild_count() == r0);
	CK(sx_storage_index_mismatches() == 0 && g_nerr == 0);
	sx_close(g_h);
	g_h = NULL;
	CK(sx_storage_close() == SX_OK);
}

int
main(void)
{
	char path[256];
	int fd;

	t_tmpl(path, sizeof path, "sqlxtc-twice");
	if ((fd = mkstemp(path)) < 0)
		return 1;
	close(fd);
	CK(sx_init() == SX_OK);
	round_trip(path, 0);
	round_trip(path, 1);
	old_frame(path);
	format3(path, 0);
	format3(path, 1);
	(void)sx_shutdown();
	t_store_rm(path);
	if (g_fail) {
		fprintf(stderr, "FAIL: test_txn_twice\n");
		return 1;
	}
	printf("  ok   a row written twice in a transaction reopens with its "
	    "last write\n");
	return 0;
}
