/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_flush_online.c
 *	The checkpoint (the row log's nursery flush) must not stop commits,
 *	and must keep every acknowledged commit.
 *
 *	A loaded table (NBIG rows, so a flush writes a run of measurable
 *	size) plus a small hot table; committer procs update the hot rows
 *	while a checkpointer proc runs CHECKPOINTS flushes back to back,
 *	with 256 KiB WAL segments so each releases WAL.  Asserts:
 *	  (1) commits completed WHILE a flush was between its freeze and its
 *	      install, and in each flush one commit straddles the boundary.
 *	      The window is not left to the scheduler: each statement updates
 *	      two rows (an implicit transaction), and its commit hook
 *	      (xstore_implicit_commit_hook, at XS_ICOMMIT_LOGGED: the record
 *	      durable, no row installed) parks inside an open window until
 *	      the flush has frozen its delta; the flush hook
 *	      (xstore_rowlog_flush_hook) holds each flush at its start until
 *	      such a commit is parked.  That commit's frame is below the WAL
 *	      end the boundary reads, and its rows go to the new delta;
 *	  (2) after a crash (no flush, no clean marker) recovery from the
 *	      runs and the WAL left by retention restores every row's last
 *	      acknowledged value and every acknowledged INSERT (half the
 *	      statements insert rows nothing overwrites), and the big table
 *	      intact (a flush boundary
 *	      past an in-flight commit would lose it: plant 88);
 *	  (3) the WAL on disk stayed bounded (segments below each flush
 *	      boundary are deleted);
 *	  (4) shutdown during a flush does not hang, and the store still
 *	      recovers every acknowledged commit;
 *	  (5) one flush at a time (XS_LK_FLUSH): a flush held at its run
 *	      write (MF_STEP_RUN) while a second proc commits rows and asks
 *	      for a flush of its own; the second waits for the first, and
 *	      after a crash every acknowledged row is there and the store
 *	      opens.  Without the lock the second works on the first's
 *	      frozen delta at the same time;
 *	  (6) the boundary's two reads (every in-flight entry's address and
 *	      the WAL end) happen at one instant, under the commit lock: the
 *	      flush is held right after it releases that lock
 *	      (XS_RLFLUSH_BOUNDARY) until a commit has entered the registry
 *	      and logged its frame, which then parks until the freeze so its
 *	      rows go to the new delta.  After a crash it must be there.  A
 *	      WAL end read after the unlock would put the boundary past its
 *	      frame, and the replay would skip it.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include "engine.h"
#include "manifest.h"
#include "wal.h"
#include "xstore.h"
#include "xtc.h"
#include "xtc_async.h"
#include "xtc_loop.h"
#include "xtc_proc.h"
#include "xtc_runtime.h"
#include "t_tmp.h"

#define NBIG        20000
#define NHOT        64
#define NCMT        4
#define CHECKPOINTS 4

static int          g_fail;
static char         g_path[256], g_wal[300];
static int g_left, g_stop, g_in_ckpt;
static long g_commits, g_during, g_last[NHOT];
static long g_ins[NCMT];         /* rows of ins acknowledged, per committer */
static long g_wgen, g_wcommits;  /* the hook's window: odd = open */
static int g_parked, g_frozen;   /* a commit parked in it; the flush froze */
static long         g_max_wal;

#ifdef CK
#undef CK
#endif
#define CK(x) do { if (!(x)) { \
	fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #x); \
	g_fail = 1; } } while (0)

/* Bytes of WAL on disk: the segment files in the log's directory. */
static long
wal_bytes(void)
{
	char p[sizeof g_wal + 300];
	struct dirent *e;
	struct stat sb;
	long n = 0;
	DIR *d;

	if ((d = opendir(g_wal)) == NULL)
		return -1;
	while ((e = readdir(d)) != NULL) {
		if (strncmp(e->d_name, "wal-", 4) != 0)
			continue;
		snprintf(p, sizeof p, "%s/%s", g_wal, e->d_name);
		if (stat(p, &sb) == 0)
			n += (long)sb.st_size;
	}
	closedir(d);
	return n;
}

static void
committer(void *arg)
{
	long id = (long)arg, r;
	sx_db *h = NULL;
	char sql[160];
	if (sx_open(":memory:", &h) != SX_OK) { g_fail = 1; goto out; }
	for (r = 0; !xtc_atomic_load_i32(&g_stop, xtc_mo_seq_cst); r++) {
		int row = (int)id + NCMT * (int)(r % (NHOT / NCMT / 2));
		int row2 = row + NHOT / 2;
		long val = r * 100 + id;
		int during = xtc_atomic_load_i32(&g_in_ckpt, xtc_mo_seq_cst);
		/* Odd rounds insert two new rows into ins, which nothing
		 * overwrites, so a lost commit shows (a lost UPDATE of hot is
		 * often hidden by a later one). */
		if (r & 1)
			snprintf(sql, sizeof sql, "INSERT INTO ins VALUES(%ld, 0), "
			    "(%ld, 0)", id * 1000000 + g_ins[id],
			    id * 1000000 + g_ins[id] + 1);
		else
			snprintf(sql, sizeof sql, "UPDATE hot SET v=%ld WHERE k=%d "
			    "OR k=%d", val, row, row2);
		if (sx_exec(h, sql, NULL) != SX_OK) { g_fail = 1; break; }
		if (r & 1) {
			g_ins[id] += 2;
		} else {
			xtc_atomic_store_long(&g_last[row], val, xtc_mo_seq_cst);
			xtc_atomic_store_long(&g_last[row2], val,
			    xtc_mo_seq_cst);
		}
		xtc_atomic_fetch_add_long(&g_commits, 1, xtc_mo_seq_cst);
		if (during && xtc_atomic_load_i32(&g_in_ckpt, xtc_mo_seq_cst))
			xtc_atomic_fetch_add_long(&g_during, 1,
			    xtc_mo_seq_cst); /* began and ended inside one */
	}
	sx_close(h);
out:
	if (xtc_atomic_fetch_sub_i32(&g_left, 1, xtc_mo_seq_cst) == 1)
		sx_storage_quiesce();
}

/*
 * The commit hook at XS_ICOMMIT_LOGGED (the statement's record durable,
 * its in-flight entry linked, no row installed).  The first commit that
 * gets here while a window is open parks until the flush has frozen its
 * delta, so its rows go into the new delta although its frame lies below
 * the WAL end the flush read for its boundary.  Gives up after ~60 s.
 */
static void
commit_hook(int phase)
{
	int zero = 0, ms;

	if (phase != XS_ICOMMIT_LOGGED ||
	    !(xtc_atomic_load_long(&g_wgen, xtc_mo_seq_cst) & 1) ||
	    !xtc_atomic_cas_i32(&g_parked, &zero, 1, xtc_mo_seq_cst,
	    xtc_mo_seq_cst))
		return;
	xtc_atomic_fetch_add_long(&g_wcommits, 1, xtc_mo_seq_cst);
	for (ms = 0; ms < 60000 &&
	    !xtc_atomic_load_i32(&g_frozen, xtc_mo_seq_cst); ms++)
		(void)xtc_proc_sleep(1000LL * 1000);
}

/*
 * The flush hook (xstore_rowlog_flush_hook), on the checkpointer.  At
 * XS_RLFLUSH_BEGIN, before the boundary and the freeze: open a window
 * and wait (parked, so the committers on this loop run) until a commit
 * is parked in commit_hook, then go on with it in flight.  At
 * MF_STEP_FROZEN: let it install.  Gives up after ~60 s so a wedged
 * committer fails the test.
 */
static void
flush_window(int step)
{
	int ms;

	if (step == MF_STEP_FROZEN) {
		xtc_atomic_store_i32(&g_frozen, 1, xtc_mo_seq_cst);
		return;
	}
	if (step != XS_RLFLUSH_BEGIN)
		return;
	xtc_atomic_store_i32(&g_parked, 0, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_frozen, 0, xtc_mo_seq_cst);
	xtc_atomic_fetch_add_long(&g_wgen, 1, xtc_mo_seq_cst);
	for (ms = 0; ms < 60000 &&
	    !xtc_atomic_load_i32(&g_parked, xtc_mo_seq_cst); ms++)
		(void)xtc_proc_sleep(1000LL * 1000);
	xtc_atomic_fetch_add_long(&g_wgen, 1, xtc_mo_seq_cst);
}

static void
checkpointer(void *arg)
{
	int i;
	(void)arg;
	(void)xtc_proc_sleep(20LL * 1000 * 1000);     /* let commits start */
	for (i = 0; i < CHECKPOINTS; i++) {
		long sz;
		xtc_atomic_store_i32(&g_in_ckpt, 1, xtc_mo_seq_cst);
		CK(sx_storage_checkpoint() == SX_OK);
		xtc_atomic_store_i32(&g_in_ckpt, 0, xtc_mo_seq_cst);
		if ((sz = wal_bytes()) > g_max_wal) g_max_wal = sz;
		(void)xtc_proc_sleep(5LL * 1000 * 1000);
	}
	xtc_atomic_store_i32(&g_stop, 1, xtc_mo_seq_cst);
}

static int g_ock_rc = 99;

static void
ock_proc(void *arg)
{
	(void)arg;
	xtc_atomic_store_i32(&g_ock_rc, sx_storage_checkpoint(),
	    xtc_mo_seq_cst);
}

/* A proc that stops the engine (as the server's drain does) while the
 * checkpoint proc is inside its flush. */
static void
stopper(void *arg)
{
	(void)arg;
	(void)xtc_proc_sleep(1LL * 1000 * 1000);   /* let the flush start */
	sx_storage_quiesce();
}

static int64_t one(sx_db *h, const char *sql);

static void
stop_during_checkpoint(void)
{
	xtc_loop_t *loop = NULL;
	xtc_proc_opts_t po = { .size = sizeof(xtc_proc_opts_t), .name = "ock" };
	xtc_pid_t pid;
	sx_db *h = NULL;
	int64_t t0;

	CK(sx_storage_open(g_path, 2048) == SX_OK);
	if (xtc_loop_create(&loop) != XTC_OK) { g_fail = 1; return; }
	CK(sx_storage_run(loop) == SX_OK);
	(void)xtc_proc_spawn(loop, ock_proc, NULL, &po, &pid);
	po.name = "stop";
	(void)xtc_proc_spawn(loop, stopper, NULL, &po, &pid);
	t0 = xtc_clock_mono();
	CK(xtc_loop_run(loop) == XTC_OK);      /* hung forever before the fix */
	xtc_loop_destroy(loop);
	printf("  stop during a flush: loop drained in %lld ms, "
	       "checkpoint rc=%d\n",
	    (long long)((xtc_clock_mono() - t0) / 1000000),
	    xtc_atomic_load_i32(&g_ock_rc, xtc_mo_seq_cst));
	CK(xtc_atomic_load_i32(&g_ock_rc, xtc_mo_seq_cst) !=
	    99); /* it returned */
	sx_storage_abandon();
	CK(sx_storage_open(g_path, 2048) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM big") == NBIG);
	sx_close(h);
	(void)sx_storage_close();
}

/* (5): flush A holds once its delta is frozen, until flush B, asked for
 * after A froze, has returned or ~200 ms passed since B asked (B waits
 * behind A for the flush lock). */
static int g_two_armed, g_two_held, g_two_bask, g_two_bdone, g_two_brc = 99;
static long g_two_rows;

static void
two_hook(int step)
{
	int ms;

	if (step != MF_STEP_FROZEN || !xtc_atomic_load_i32(&g_two_armed,
	    xtc_mo_seq_cst))
		return;
	xtc_atomic_store_i32(&g_two_armed, 0, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_two_held, 1, xtc_mo_seq_cst);
	for (ms = 0; ms < 60000 && !xtc_atomic_load_i32(&g_two_bask,
	    xtc_mo_seq_cst); ms++)
		(void)xtc_proc_sleep(1000LL * 1000);
	for (ms = 0; ms < 200 && !xtc_atomic_load_i32(&g_two_bdone,
	    xtc_mo_seq_cst); ms++)
		(void)xtc_proc_sleep(1000LL * 1000);
}

static int g_two_arc = 99, g_two_b_first;

static void
two_a(void *arg)
{
	(void)arg;
	xtc_atomic_store_i32(&g_two_arc, sx_storage_checkpoint(),
	    xtc_mo_seq_cst);
	/* B asked while A was frozen: with one flush at a time it cannot
	 * have finished before A did. */
	xtc_atomic_store_i32(&g_two_b_first, xtc_atomic_load_i32(&g_two_bdone,
	    xtc_mo_seq_cst), xtc_mo_seq_cst);
}

static void
two_b(void *arg)
{
	char sql[200];
	sx_db *h = NULL;
	int i;

	(void)arg;
	while (!xtc_atomic_load_i32(&g_two_held, xtc_mo_seq_cst))
		(void)xtc_proc_sleep(1000LL * 1000);
	CK(sx_open(":memory:", &h) == SX_OK);
	for (i = 0; h != NULL && i < 500; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO two VALUES(%d, "
		    "'%0120d')", 1000 + i, i);
		if (sx_exec(h, sql, NULL) == SX_OK)
			g_two_rows++;
	}
	sx_close(h);
	xtc_atomic_store_i32(&g_two_bask, 1, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_two_brc, sx_storage_checkpoint(),
	    xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_two_bdone, 1, xtc_mo_seq_cst);
	sx_storage_quiesce();
}

static void
two_flushers(void)
{
	char sql[200];
	xtc_loop_t *loop = NULL;
	xtc_proc_opts_t po = { .size = sizeof(xtc_proc_opts_t), .name = "fa" };
	xtc_pid_t pid;
	sx_db *h = NULL;
	int i;

	CK(sx_storage_open(g_path, 2048) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE two(k INTEGER PRIMARY KEY, pad TEXT)",
	    NULL) == SX_OK);
	for (i = 0; i < 1000; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO two VALUES(%d, "
		    "'%0120d')", i, i);
		if (sx_exec(h, sql, NULL) == SX_OK)
			g_two_rows++;
	}
	sx_close(h);
	xtc_atomic_store_i32(&g_two_armed, 1, xtc_mo_seq_cst);
	xstore_rowlog_flush_hook(two_hook);
	if (xtc_loop_create(&loop) != XTC_OK) { g_fail = 1; return; }
	CK(sx_storage_run(loop) == SX_OK);
	(void)xtc_proc_spawn(loop, two_a, NULL, &po, &pid);
	po.name = "fb";
	(void)xtc_proc_spawn(loop, two_b, NULL, &po, &pid);
	CK(xtc_loop_run(loop) == XTC_OK);
	xtc_loop_destroy(loop);
	xstore_rowlog_flush_hook(NULL);
	CK(xtc_atomic_load_i32(&g_two_b_first, xtc_mo_seq_cst) == 0);
	CK(xtc_atomic_load_i32(&g_two_arc, xtc_mo_seq_cst) == SX_OK);
	CK(xtc_atomic_load_i32(&g_two_brc, xtc_mo_seq_cst) == SX_OK);
	sx_storage_abandon();
	CK(sx_storage_open(g_path, 2048) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM two") == g_two_rows);
	printf("  two flushers: the second waited for the first; %lld of %ld "
	    "rows after a crash\n",
	    (long long)one(h, "SELECT count(*) FROM two"), g_two_rows);
	sx_close(h);
	(void)sx_storage_close();
}

/* (6): the window between the boundary's lock release and the freeze. */
static int g_n10_armed, g_n10_open, g_n10_parked, g_n10_frozen, g_n10_crc = 99;

static void
n10_flush_hook(int step)
{
	int ms;

	if (step == MF_STEP_FROZEN && xtc_atomic_load_i32(&g_n10_open,
	    xtc_mo_seq_cst)) {
		xtc_atomic_store_i32(&g_n10_frozen, 1, xtc_mo_seq_cst);
		return;
	}
	if (step != XS_RLFLUSH_BOUNDARY || !xtc_atomic_load_i32(&g_n10_armed,
	    xtc_mo_seq_cst))
		return;
	xtc_atomic_store_i32(&g_n10_armed, 0, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_n10_open, 1, xtc_mo_seq_cst);
	for (ms = 0; ms < 60000 && !xtc_atomic_load_i32(&g_n10_parked,
	    xtc_mo_seq_cst); ms++)
		(void)xtc_proc_sleep(1000LL * 1000);
}

static void
n10_commit_hook(int phase)
{
	int zero = 0, ms;

	if (phase != XS_ICOMMIT_LOGGED || !xtc_atomic_load_i32(&g_n10_open,
	    xtc_mo_seq_cst) || !xtc_atomic_cas_i32(&g_n10_parked, &zero, 1,
	    xtc_mo_seq_cst, xtc_mo_seq_cst))
		return;
	for (ms = 0; ms < 60000 && !xtc_atomic_load_i32(&g_n10_frozen,
	    xtc_mo_seq_cst); ms++)
		(void)xtc_proc_sleep(1000LL * 1000);
}

static void
n10_flusher(void *arg)
{
	(void)arg;
	CK(sx_storage_checkpoint() == SX_OK);
	while (xtc_atomic_load_i32(&g_n10_crc, xtc_mo_seq_cst) == 99)
		(void)xtc_proc_sleep(1000LL * 1000);
	sx_storage_quiesce();
}

static void
n10_committer(void *arg)
{
	sx_db *h = NULL;

	(void)arg;
	while (!xtc_atomic_load_i32(&g_n10_open, xtc_mo_seq_cst))
		(void)xtc_proc_sleep(1000LL * 1000);
	CK(sx_open(":memory:", &h) == SX_OK);
	/* Two rows: an implicit transaction, so the commit hook runs. */
	xtc_atomic_store_i32(&g_n10_crc, h == NULL ? SX_ERROR :
	    sx_exec(h, "INSERT INTO n10 VALUES(1, 1), (2, 2)", NULL),
	    xtc_mo_seq_cst);
	sx_close(h);
}

static void
boundary_instant(void)
{
	xtc_loop_t *loop = NULL;
	xtc_proc_opts_t po = { .size = sizeof(xtc_proc_opts_t), .name = "n10f" };
	xtc_pid_t pid;
	sx_db *h = NULL;

	CK(sx_storage_open(g_path, 2048) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE n10(k INTEGER PRIMARY KEY, v INTEGER)",
	    NULL) == SX_OK);
	CK(sx_exec(h, "INSERT INTO n10 VALUES(0, 0)", NULL) == SX_OK);
	sx_close(h);
	xtc_atomic_store_i32(&g_n10_armed, 1, xtc_mo_seq_cst);
	xstore_rowlog_flush_hook(n10_flush_hook);
	xstore_implicit_commit_hook(n10_commit_hook);
	if (xtc_loop_create(&loop) != XTC_OK) { g_fail = 1; return; }
	CK(sx_storage_run(loop) == SX_OK);
	(void)xtc_proc_spawn(loop, n10_flusher, NULL, &po, &pid);
	po.name = "n10c";
	(void)xtc_proc_spawn(loop, n10_committer, NULL, &po, &pid);
	CK(xtc_loop_run(loop) == XTC_OK);
	xtc_loop_destroy(loop);
	xstore_rowlog_flush_hook(NULL);
	xstore_implicit_commit_hook(NULL);
	CK(xtc_atomic_load_i32(&g_n10_parked, xtc_mo_seq_cst) == 1);
	CK(xtc_atomic_load_i32(&g_n10_crc, xtc_mo_seq_cst) == SX_OK);
	sx_storage_abandon();
	CK(sx_storage_open(g_path, 2048) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM n10") == 3);
	printf("  boundary instant: a commit logged after the boundary's "
	    "read and installed after the freeze: %lld of 3 rows after a "
	    "crash\n", (long long)one(h, "SELECT count(*) FROM n10"));
	sx_close(h);
	(void)sx_storage_close();
}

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

int
main(void)
{
	char sql[200], side[320];
	xtc_loop_t *loop = NULL;
	xtc_proc_opts_t po = { .size = sizeof(xtc_proc_opts_t), .name = "cmt" };
	xtc_pid_t pid;
	sx_db *h = NULL;
	long bad = 0;
	int fd, i;

	if (xtc_runtime_set_stack_size(512u * 1024u) != XTC_OK) return 1;
	t_tmpl(g_path, sizeof g_path, "sqlxtc-flushonl");
	if ((fd = mkstemp(g_path)) < 0) return 1;
	close(fd);
	snprintf(g_wal, sizeof g_wal, "%s-wal", g_path);
	CK(sx_init() == SX_OK);
	sx_storage_set_checkpoint(1ull << 40);        /* no periodic ones */
	sx_storage_set_segment(256u << 10);
	CK(sx_storage_open(g_path, 2048) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE big(k INTEGER PRIMARY KEY, pad TEXT)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE hot(k INTEGER PRIMARY KEY, v INTEGER)", NULL) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE ins(k INTEGER PRIMARY KEY, v INTEGER)", NULL) == SX_OK);
	CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
	for (i = 0; i < NBIG; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO big VALUES(%d, "
		    "'%0120d')", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	CK(sx_exec(h, "COMMIT", NULL) == SX_OK);
	for (i = 0; i < NHOT; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO hot VALUES(%d, -1)", i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		xtc_atomic_store_long(&g_last[i], -1, xtc_mo_seq_cst);
	}
	sx_close(h);

	xtc_atomic_store_i32(&g_left, NCMT, xtc_mo_seq_cst);
	xstore_rowlog_flush_hook(flush_window);
	xstore_implicit_commit_hook(commit_hook);
	if (xtc_loop_create(&loop) != XTC_OK) return 1;
	CK(sx_storage_run(loop) == SX_OK);
	for (i = 0; i < NCMT; i++)
		if (xtc_proc_spawn(loop, committer, (void *)(long)i, &po, &pid) != XTC_OK)
			return 1;
	po.name = "ckpt";
	if (xtc_proc_spawn(loop, checkpointer, NULL, &po, &pid) != XTC_OK)
		return 1;
	if (xtc_loop_run(loop) != XTC_OK) return 1;
	xtc_loop_destroy(loop);
	xstore_rowlog_flush_hook(NULL);
	xstore_implicit_commit_hook(NULL);

	/* crash, then recover from the runs and the WAL left */
	sx_storage_abandon();
	CK(sx_storage_open(g_path, 2048) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	for (i = 0; i < NHOT; i++) {
		snprintf(sql, sizeof sql, "SELECT v FROM hot WHERE k=%d", i);
		if (one(h, sql) !=
		    xtc_atomic_load_long(&g_last[i], xtc_mo_seq_cst))
			bad++;
	}
	for (i = 0; i < NCMT; i++) {
		snprintf(sql, sizeof sql, "SELECT count(*) FROM ins WHERE k >= "
		    "%d AND k < %d", i * 1000000, i * 1000000 + 1000000);
		if (one(h, sql) != g_ins[i])
			bad++;
	}
	CK(one(h, "SELECT count(*) FROM big") == NBIG);
	CK(one(h, "SELECT k FROM big WHERE k = 12345") == 12345);
	sx_close(h);
	printf(
	    "  flush: commits=%ld during-flush=%ld in-window=%ld "
	    "max-wal=%ld KB rows-wrong-after-crash=%ld\n",
	    xtc_atomic_load_long(&g_commits, xtc_mo_seq_cst),
	    xtc_atomic_load_long(&g_during, xtc_mo_seq_cst),
	    xtc_atomic_load_long(&g_wcommits, xtc_mo_seq_cst), g_max_wal / 1024,
	    bad);
	CK(xtc_atomic_load_long(&g_during, xtc_mo_seq_cst) > 0);
	CK(xtc_atomic_load_long(&g_wcommits, xtc_mo_seq_cst) >= CHECKPOINTS);
	CK(bad == 0);
	CK(g_max_wal < 16L * 1024 * 1024);          /* released (~4 MB live) */
	(void)sx_storage_close();

	/* (4) stop the engine while a flush is running */
	stop_during_checkpoint();
	/* (5) a second flusher while one is held mid-flush */
	two_flushers();
	/* (6) a commit in the window after the boundary's lock is released */
	boundary_instant();

	(void)sx_shutdown();
	t_store_rm(g_path);
	snprintf(side, sizeof side, "%s.dwb", g_path); unlink(side);
	if (g_fail) { fprintf(stderr, "FAIL: test_flush_online\n"); return 1; }
	printf("  ok   flush: commits run during the flush; crash recovery keeps"
	    " every acknowledged commit\n");
	return 0;
}
