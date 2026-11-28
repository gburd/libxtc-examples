/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_interim_races.c
 *	The MVCC interim's race windows, forced by hand.  An engine store
 *	keeps each row's current version in the row log and the versions
 *	it superseded in the tree; an apply copies the current version into
 *	the tree, then installs the new one.  The version GC and the prune
 *	on write decide what a held snapshot still needs from the tree.
 *	Each case below sets up one interleaving single-threaded, with
 *	hooks on the B-tree calls, and checks what a held snapshot reads.
 *
 *	tombcopy MODE: a row is deleted (tombstone T current, live version
 *	L in the tree under it) while a snapshot S >= T is held; a re-INSERT
 *	has copied T into the tree and not yet installed.  The GC (or the
 *	prune) runs at S's horizon, and then the install lands.  S must
 *	read no row throughout.  MODE is where the install lands, or how
 *	the GC stops:
 *	  full      after the GC finished;
 *	  between   between two of the GC's deletes;
 *	  fault     after the GC stopped at its 2nd batch (a read fault,
 *	            batch size 1);
 *	  race      as fault, then the GC runs again;
 *	  prune     the prune, over 20 versions (its 16-entry cap stops it
 *	            inside the row), before and after the install;
 *	  boundary  at the GC's 2nd batch open.
 *	Deleting T's copy ahead of L shows L to S (REVIEW-step7 B1; plant
 *	117 plants exactly that).
 *
 *	copyfail SHAPE RESTART: the tree write of an apply (the copy of the
 *	superseded version) fails after the commit's log record is durable,
 *	in an autocommit UPDATE or in a two-row transaction (the second
 *	row's copy).  The commit has happened: the client is told it
 *	succeeded, every row of it reads its new value, a snapshot older
 *	than it that needs the tree gets an error instead of a wrong answer,
 *	and a later write is refused as read-only until restart.  After a
 *	clean or a crash restart the commit is there and the store takes
 *	writes again (REVIEW-step7 B2).
 *
 *	prunefail: a deleted row (T current, L in the tree) is pruned while
 *	a snapshot S >= T is held, and the prune's delete of L fails.  The
 *	prune must keep T: forgotten, the next INSERT of the rowid has no
 *	current version to copy, and S reads L (REVIEW-step7 S2).
 *
 *	reuse: a row's indexed value goes 10 -> 20 -> 10 while a snapshot
 *	is held, so the 10 entry is queued for the reap at the first UPDATE
 *	and reaped only after the second.  The reap's reuse check must see
 *	that the current version, which is in the row log only, carries 10
 *	again, and keep the entry: the index then finds the row, before and
 *	after a clean reopen (REVIEW-step7 S3; plant 118 skips the check).
 *
 *	retry: two applies of one row interleave.  A (stamp a) has copied
 *	the current version C into the tree; before A installs, B (stamp
 *	b < a, a blind write applied out of order) applies whole.  A's
 *	install, which expects C, must fail, and A must copy B and install
 *	again, so a snapshot in [b, a) reads B (REVIEW-step7 S4).  Only
 *	blind writes (the C API's xstore_put_rec, the catalog rows) can
 *	overlap like this: a SQL write of a row waits out any commit in
 *	flight on it (the write-write check), so no sim tier reaches it.
 *
 *	#includes xstore.c to call the GC and the apply directly and to
 *	interpose on bt_insert, bt_delete and bt_cursor_open.
 */

#include "xtc_atomic.h"
#include <unistd.h>

#define bt_cursor_open t_bt_cursor_open
#define bt_delete t_bt_delete
#define bt_insert t_bt_insert
#include "xstore.c"
#undef bt_cursor_open
#undef bt_delete
#undef bt_insert

#include "engine.h"
#include "t_tmp.h"

int bt_delete(bt_t *, const void *, uint16_t);
int bt_insert(bt_t *, const void *, uint16_t, const void *, uint16_t);
int bt_cursor_open(bt_t *, const void *, uint16_t, bt_cursor_t **);

/* bt_delete: fail the next one with XTC_E_IO, once. */
static int g_fail_del;

/* The hooks: each runs its action once its countdown reaches 0. */
static int g_open_left = -1, g_del_left = -1;
static void (*g_at_open)(void), (*g_at_del)(void);

int
t_bt_cursor_open(bt_t *bt, const void *k, uint16_t kl, bt_cursor_t **c)
{
	if (g_open_left > 0 && --g_open_left == 0 && g_at_open != NULL)
		g_at_open();
	return bt_cursor_open(bt, k, kl, c);
}

int
t_bt_delete(bt_t *bt, const void *k, uint16_t kl)
{
	int rc;

	if (g_fail_del) {
		g_fail_del = 0;
		return XTC_E_IO;
	}
	rc = bt_delete(bt, k, kl);

	if (g_del_left > 0 && --g_del_left == 0 && g_at_del != NULL)
		g_at_del();
	return rc;
}

/* bt_insert: fail the next version-key insert of row (g_fail_tid,
 * g_fail_rid) with XTC_E_IO, once; or, with g_race_arm, apply B whole
 * (stamp g_race_b) right after the next insert succeeds. */
static uint32_t g_fail_tid;
static int64_t g_fail_rid = -1;
static int g_race_arm;
static uint64_t g_race_b;

int
t_bt_insert(bt_t *bt, const void *k, uint16_t kl, const void *v,
    uint16_t vl)
{
	int rc;

	if (g_fail_rid >= 0 && kl == XS_VKLEN &&
	    dec_tableid(k) == g_fail_tid && dec_rowid(k) == g_fail_rid) {
		g_fail_rid = -1;
		return XTC_E_IO;
	}
	rc = bt_insert(bt, k, kl, v, vl);
	if (g_race_arm) {
		uint8_t b[2] = { 0, 'B' };

		g_race_arm = 0;
		CK(xs_apply_version(bt, g_fail_tid, 1, g_race_b, b, 2) ==
		    XTC_OK);
	}
	return rc;
}

static long
count_rows(sx_db *h)
{
	sx_stmt *st = NULL;
	long n = -1;

	if (sx_prepare(h, "SELECT count(*) FROM t", -1, &st, NULL) == SX_OK &&
	    sx_step(st) == SX_ROW)
		n = (long)sx_column_int64(st, 0);
	sx_finalize(st);
	return n;
}

/* The racing re-INSERT's state: its row, its stamp d and the tombstone's
 * stamp b it expects to replace. */
static rowlog_t *g_rl;
static uint32_t g_tid;
static uint64_t g_b, g_d;
static sx_db *g_reader;
static long g_mid_count = -2;     /* the held snapshot's count mid-GC */
static int g_installed;

static void
install_now(void)
{
	g_installed = rl_install(g_rl, g_tid, 1, g_d, 0, "N", 1, g_b) == 1;
}

static void
install_and_read(void)
{
	install_now();
	g_mid_count = count_rows(g_reader);
}

/* Open a fresh store with table t, autovacuum off on both connections. */
static void
open_store(char *path, size_t cap, const char *tag, sx_db **h, sx_db **r)
{
	int fd;

	t_tmpl(path, cap, tag);
	if ((fd = mkstemp(path)) >= 0) {
		close(fd);
		unlink(path);
	}
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", h) == SX_OK);
	CK(sx_open(":memory:", r) == SX_OK);
	(void)xstore_autovacuum_set(*h, 0);
	(void)xstore_autovacuum_set(*r, 0);
	CK(sx_exec(*h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
}

static void
close_store(const char *path, sx_db *h, sx_db *r)
{
	sx_close(r);
	sx_close(h);
	(void)sx_storage_close();
	t_store_rm(path);
}

/* One tombcopy case (the file header). */
static void
tombcopy(const char *mode)
{
	char path[256];
	sx_db *h = NULL, *r = NULL;
	bt_t *bt;
	rl_ver_t c;
	uint8_t key[XS_VKLEN], tomb = XS_F_DELETED;
	uint64_t hz;
	int rec = 0, u, prune = strcmp(mode, "prune") == 0;

	open_store(path, sizeof path, "t-tombcopy", &h, &r);
	bt = sx_storage_bt();
	CK(xstore_table_id(bt, "t", &g_tid) == 1);
	CK(sx_exec(h, "INSERT INTO t VALUES(1, 'L')", NULL) == SX_OK);
	for (u = 0; prune && u < 20; u++)
		CK(sx_exec(h, "UPDATE t SET v = 'L' WHERE k = 1", NULL) == SX_OK);
	CK(sx_exec(h, "DELETE FROM t WHERE k = 1", NULL) == SX_OK);
	g_rl = bt_user(bt);
	CK(rl_get(g_rl, g_tid, 1, &c, NULL, 0) == 1 &&
	    (c.flags & RL_F_DELETED));
	g_b = c.ts;

	/* Step 1: a snapshot S >= b, where the row is deleted. */
	CK(sx_exec(r, "BEGIN", NULL) == SX_OK);
	CK(count_rows(r) == 0);

	/* Step 2: the re-INSERT (stamp d > S) has copied the tombstone into
	 * the tree, as xs_apply_version does, and not yet installed. */
	g_d = hlc_tick();
	enc_vkey(g_tid, 1, g_b, key);
	CK(bt_insert(bt, key, XS_VKLEN, &tomb, 1) == XTC_OK);

	/* Step 3: the GC or the prune at S's horizon, the install landing
	 * where the mode says. */
	hz = snap_horizon(xs_visible());
	g_reader = r;
	g_mid_count = -2;
	g_installed = 0;
	g_at_open = g_at_del = NULL;
	g_open_left = g_del_left = -1;
	xstore_gc_set_batch(1);
	if (strcmp(mode, "between") == 0) {
		g_at_del = install_and_read;
		g_del_left = 1;
		xstore_gc_set_batch(0);
	} else if (strcmp(mode, "boundary") == 0) {
		g_at_open = install_now;
		g_open_left = 2;
		xstore_gc_set_batch(0);
	} else if (strcmp(mode, "fault") == 0 || strcmp(mode, "race") == 0)
		(void)xstore_row_read_fail_at(2);
	if (prune)
		rec = xs_prune_rowid(bt, g_tid, 1, hz);
	else
		(void)xs_gc(bt, hz, &rec);
	(void)xstore_row_read_fail_at(0);
	xstore_gc_set_batch(0);
	g_at_open = g_at_del = NULL;

	/* Step 4: the install, unless a hook made it; a lost race re-reads
	 * and installs over what it finds, as the apply does. */
	if (!g_installed && rl_install(g_rl, g_tid, 1, g_d, 0, "N", 1,
	    g_b) != 1)
		CK(rl_get(g_rl, g_tid, 1, &c, NULL, 0) == 0 &&
		    rl_install(g_rl, g_tid, 1, g_d, 0, "N", 1, 0) == 1);
	if (prune)
		rec += xs_prune_rowid(bt, g_tid, 1, snap_horizon(xs_visible()));
	if (strcmp(mode, "race") == 0)
		(void)xs_gc(bt, snap_horizon(xs_visible()), &rec);

	/* S still reads no row, mid-GC included. */
	if (g_mid_count != -2 && g_mid_count != 0)
		fprintf(stderr, "tombcopy %s: the held snapshot read %ld rows "
		    "between two GC deletes\n", mode, g_mid_count);
	CK(g_mid_count == -2 || g_mid_count == 0);
	u = (int)count_rows(r);
	if (u != 0)
		fprintf(stderr, "tombcopy %s: the held snapshot reads %d rows "
		    "of a deleted row (reclaimed %d)\n", mode, u, rec);
	CK(u == 0);
	CK(sx_exec(r, "COMMIT", NULL) == SX_OK);
	/* The re-INSERT is the row's current version. */
	CK(rl_get(g_rl, g_tid, 1, &c, NULL, 0) == 1 && c.ts == g_d);
	close_store(path, h, r);
}

/* The prunefail case (the file header). */
static void
prunefail(void)
{
	char path[256];
	sx_db *h = NULL, *r = NULL;
	bt_t *bt;
	rl_ver_t c;
	uint32_t tid = 0;
	long n;

	open_store(path, sizeof path, "t-prunefail", &h, &r);
	bt = sx_storage_bt();
	CK(xstore_table_id(bt, "t", &tid) == 1);
	CK(sx_exec(h, "INSERT INTO t VALUES(1, 'L')", NULL) == SX_OK);
	CK(sx_exec(h, "DELETE FROM t WHERE k = 1", NULL) == SX_OK);
	CK(sx_exec(r, "BEGIN", NULL) == SX_OK);
	CK(count_rows(r) == 0);
	g_fail_del = 1;
	(void)xs_prune_rowid(bt, tid, 1, snap_horizon(xs_visible()));
	CK(g_fail_del == 0);                /* the failure was injected */
	g_fail_del = 0;
	CK(rl_get(bt_user(bt), tid, 1, &c, NULL, 0) == 1 &&
	    (c.flags & RL_F_DELETED));
	CK(sx_exec(h, "INSERT INTO t VALUES(1, 'N')", NULL) == SX_OK);
	n = count_rows(r);
	if (n != 0)
		fprintf(stderr, "prunefail: the held snapshot reads %ld rows of "
		    "a deleted row\n", n);
	CK(n == 0);
	CK(sx_exec(r, "COMMIT", NULL) == SX_OK);
	close_store(path, h, r);
}

/* The first column of the first row of `sql` on h, or -1. */
static long
one(sx_db *h, const char *sql)
{
	sx_stmt *st = NULL;
	long v = -1;

	if (sx_prepare(h, sql, -1, &st, NULL) == SX_OK && sx_step(st) == SX_ROW)
		v = (long)sx_column_int64(st, 0);
	sx_finalize(st);
	return v;
}

/* The reuse case (the file header). */
static void
reuse(void)
{
	char path[256], q[80];
	sx_db *h = NULL, *r = NULL;
	long n;
	int i;

	open_store(path, sizeof path, "t-reuse", &h, &r);
	(void)xstore_autovacuum_set(h, 1);
	CK(sx_exec(h, "CREATE TABLE u(k INTEGER PRIMARY KEY, v INT)", NULL) ==
	    SX_OK);
	CK(sx_exec(h, "CREATE INDEX u_v ON u(v)", NULL) == SX_OK);
	CK(sx_exec(h, "INSERT INTO u VALUES(1, 10)", NULL) == SX_OK);
	/* The held snapshot keeps the horizon below the 10 -> 20 commit, so
	 * its queued 10 entry is reaped only after 20 -> 10. */
	CK(sx_exec(r, "BEGIN", NULL) == SX_OK);
	CK(one(r, "SELECT count(*) FROM u") == 1);
	CK(sx_exec(h, "UPDATE u SET v = 20 WHERE k = 1", NULL) == SX_OK);
	CK(sx_exec(h, "UPDATE u SET v = 10 WHERE k = 1", NULL) == SX_OK);
	CK(sx_exec(r, "COMMIT", NULL) == SX_OK);
	/* More commits: each reaps what is below the horizon. */
	for (i = 2; i < 40; i++) {
		snprintf(q, sizeof q, "INSERT INTO u VALUES(%d, %d)", i, 1000 + i);
		CK(sx_exec(h, q, NULL) == SX_OK);
	}
	n = one(h, "SELECT count(*) FROM u WHERE v = 10");
	if (n != 1)
		fprintf(stderr, "reuse: %ld rows with v = 10 through the index, "
		    "want 1\n", n);
	CK(n == 1);
	CK(one(h, "SELECT count(*) FROM u WHERE v = 20") == 0);
	sx_close(r);
	sx_close(h);
	(void)sx_storage_close();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_open(":memory:", &r) == SX_OK);
	CK(one(h, "SELECT count(*) FROM u WHERE v = 10") == 1);
	close_store(path, h, r);
}

/* The retry case (the file header). */
static void
retry(void)
{
	char path[256];
	sx_db *h = NULL, *r = NULL;
	bt_t *bt;
	uint8_t a_rec[2] = { 0, 'A' }, out[1 + XS_VMAX];
	uint64_t a;
	rl_ver_t c;
	int n;

	open_store(path, sizeof path, "t-retry", &h, &r);
	bt = sx_storage_bt();
	CK(xstore_table_id(bt, "t", &g_fail_tid) == 1);
	CK(sx_exec(h, "INSERT INTO t VALUES(1, 'C')", NULL) == SX_OK);
	g_race_b = hlc_tick();
	a = hlc_tick();
	g_race_arm = 1;
	CK(xs_apply_version(bt, g_fail_tid, 1, a, a_rec, 2) == XTC_OK);
	CK(g_race_arm == 0);                /* B applied inside A */
	CK(rl_get(bt_user(bt), g_fail_tid, 1, &c, NULL, 0) == 1 && c.ts == a);
	n = xs_point_get(bt, g_fail_tid, 1, g_race_b, out, (int)sizeof out,
	    NULL);
	if (!(n > 0 && out[1] == 'B'))
		fprintf(stderr, "retry: at snapshot b the row reads %c, want B\n",
		    n > 0 ? out[1] : '-');
	CK(n > 0 && out[1] == 'B');
	close_store(path, h, r);
}

/* w of row k in table u, read by a fresh statement on h: the value, or
 * -1 if the read failed (*msg then holds the error). */
static long
w_of(sx_db *h, int k, char *msg, size_t cap)
{
	char sql[64];
	sx_stmt *st = NULL;
	long w = -1;
	int rc;

	snprintf(sql, sizeof sql, "SELECT w FROM u WHERE k = %d", k);
	msg[0] = '\0';
	if (sx_prepare(h, sql, -1, &st, NULL) != SX_OK)
		return -1;
	if ((rc = sx_step(st)) == SX_ROW)
		w = (long)sx_column_int64(st, 0);
	else if (rc != SX_DONE)
		snprintf(msg, cap, "%s", sx_errmsg(h));
	sx_finalize(st);
	return w;
}

/* One copyfail case (the file header): txn 0 for the autocommit UPDATE,
 * 1 for the two-row transaction; crash 1 to restart without a close. */
static void
copyfail(int txn, int crash)
{
	char path[256], msg[256];
	sx_db *h = NULL, *r = NULL;
	int fd, rc;

	t_tmpl(path, sizeof path, "t-copyfail");
	if ((fd = mkstemp(path)) >= 0) {
		close(fd);
		unlink(path);
	}
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_open(":memory:", &r) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE u(k INTEGER PRIMARY KEY, w INT)", NULL) ==
	    SX_OK);
	CK(sx_exec(h, "INSERT INTO u VALUES(7, 1), (8, 1)", NULL) == SX_OK);
	CK(xstore_table_id(sx_storage_bt(), "u", &g_fail_tid) == 1);

	/* A snapshot older than the commit, which will need the tree. */
	CK(sx_exec(r, "BEGIN", NULL) == SX_OK);
	CK(w_of(r, 7, msg, sizeof msg) == 1);

	/* The commit, its copy of the superseded version failing. */
	if (txn) {
		CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
		CK(sx_exec(h, "UPDATE u SET w = 2 WHERE k = 7", NULL) == SX_OK);
		CK(sx_exec(h, "UPDATE u SET w = 2 WHERE k = 8", NULL) == SX_OK);
		g_fail_rid = 8;
		rc = sx_exec(h, "COMMIT", NULL);
	} else {
		g_fail_rid = 7;
		rc = sx_exec(h, "UPDATE u SET w = 2 WHERE k = 7", NULL);
	}
	CK(g_fail_rid == -1);               /* the failure was injected */
	g_fail_rid = -1;
	if (rc != SX_OK)
		fprintf(stderr, "copyfail txn=%d: the commit reported %d: %s\n",
		    txn, rc, sx_errmsg(h));
	CK(rc == SX_OK);
	CK(xstore_wal_failed());
	CK(w_of(h, 7, msg, sizeof msg) == 2);
	CK(w_of(h, 8, msg, sizeof msg) == (txn ? 2 : 1));

	/* The old snapshot cannot read row 7 from the tree: an error, not
	 * the absent or wrong row. */
	CK(w_of(r, 7, msg, sizeof msg) == -1 && msg[0] != '\0');
	if (getenv("T_VERBOSE") != NULL)
		printf("old snapshot: %s\n", msg);
	(void)sx_exec(r, "COMMIT", NULL);

	/* Read-only until restart. */
	CK(sx_exec(h, "INSERT INTO u VALUES(9, 1)", NULL) != SX_OK);
	CK(strstr(sx_errmsg(h), "read-only until restart") != NULL);
	if (getenv("T_VERBOSE") != NULL)
		printf("later write: %s\n", sx_errmsg(h));
	sx_close(r);
	sx_close(h);
	if (crash)
		sx_storage_abandon();
	else
		(void)sx_storage_close();

	/* The restart: the commit is there, and writes work again. */
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(w_of(h, 7, msg, sizeof msg) == 2);
	CK(w_of(h, 8, msg, sizeof msg) == (txn ? 2 : 1));
	CK(sx_exec(h, "UPDATE u SET w = 3 WHERE k = 7", NULL) == SX_OK);
	CK(sx_open(":memory:", &r) == SX_OK);
	CK(sx_exec(r, "BEGIN", NULL) == SX_OK);
	CK(w_of(r, 7, msg, sizeof msg) == 3);
	CK(sx_exec(h, "UPDATE u SET w = 4 WHERE k = 7", NULL) == SX_OK);
	CK(w_of(r, 7, msg, sizeof msg) == 3);   /* the tree answers again */
	(void)sx_exec(r, "COMMIT", NULL);
	sx_close(r);
	sx_close(h);
	(void)sx_storage_close();
	t_store_rm(path);
}

int
main(void)
{
	static const char *const modes[] = { "full", "between", "fault",
		"race", "prune", "boundary" };
	size_t i;

	CK(sx_init() == SX_OK);
	for (i = 0; i < sizeof modes / sizeof modes[0]; i++)
		tombcopy(modes[i]);
	prunefail();
	reuse();
	retry();
	copyfail(0, 0);
	copyfail(0, 1);
	copyfail(1, 0);
	copyfail(1, 1);
	(void)sx_shutdown();
	printf("%s\n", g_fail ? "test_interim_races: FAIL" :
	    "test_interim_races: ok");
	return g_fail;
}
