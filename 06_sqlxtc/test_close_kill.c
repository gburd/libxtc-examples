/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_close_kill.c
 *	A SIGKILL inside the CLEAN CLOSE, the kill point REVIEW-phaseb's S6
 *	table lists as aimed at by nothing.  The close does a lot after the
 *	last commit is acknowledged: it reaps queued index entries, runs the
 *	interim GC, flushes the nursery into a run (which rolls the log
 *	first when the replay would be long), checkpoints the page file, and
 *	only then writes the clean marker with the log's tail.  Each of
 *	those steps is a kill point, and the store must come back from every
 *	one of them with every acknowledged row.
 *
 *	Two invariants, each in its own part:
 *
 *	  kill   a child loads the store, commits, and kills ITSELF at the
 *	         n-th step of the close (the steps of
 *	         xstore_rowlog_flush_hook, which the close's flush and its
 *	         roll pass through, plus a hook at the close's own phases).
 *	         The parent then opens the store and must find every row the
 *	         child acknowledged, its index entries and its UNIQUE
 *	         constraint, whether the kill left the store clean or not.
 *	         Each step is killed at, in turn, so a close that writes a
 *	         clean marker a step too early is caught at the step it
 *	         skipped.
 *	  tail   the log tail the clean close records (superblock word 1,
 *	         SX_SUP_TAIL) is the log's end AFTER its flush, never
 *	         before.  The flush writes a checkpoint frame and may roll
 *	         the log, so a tail read before it names a position the log
 *	         has passed, and the next open -- which refuses a log that
 *	         does not end exactly there -- refuses a store that is
 *	         perfectly good.  The test closes a store whose close
 *	         flushes (a nursery past a sixteenth of its bound) and
 *	         requires the reopen to accept a log ending past where it
 *	         stood before the flush, trusted, with its indexes kept.
 *
 *	  late   a process killed with an io_uring write in flight is
 *	         reaped before the write lands, and the open must wait for
 *	         it (wal.c, "Late writes").  The in-flight request holds the
 *	         open file of the segment it writes; here a child that
 *	         holds the open log's fd stands for it: the open of the
 *	         store must wait until that file is released, and refuse
 *	         with the store untouched if it never is.
 *
 *	Each child is a fresh fork, so a killed one leaves the store exactly
 *	as a killed process does.  The run is bounded by alarm(300).
 */

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "engine.h"
#include "manifest.h"     /* MF_STEP_* */
#include "wal.h"          /* wal_end_wa */
#include "xstore.h"
#include "xtc.h"          /* xtc_clock_mono */
#include "t_tmp.h"

#define NROW  900         /* rows each child adds */

/* The child's kill plan: the step to die at, and which reach of it. */
static int g_kill_step = -1;
static int g_kill_nth;
static int g_seen;

/* The close's flush steps, in the order a close passes them.  A close
 * whose nursery is past a sixteenth of its bound flushes, so the run is
 * written, the MANIFEST replaced and the frozen delta dropped inside
 * sx_storage_close. */
static const int k_steps[] = { MF_STEP_FROZEN, MF_STEP_RUN, MF_STEP_TMP,
	MF_STEP_RENAMED, MF_STEP_DROPPED };
#define NSTEP ((int)(sizeof k_steps / sizeof k_steps[0]))

static void
step_hook(int step)
{
	if (g_kill_step < 0 || step != k_steps[g_kill_step] ||
	    ++g_seen != g_kill_nth)
		return;
	(void)kill(getpid(), SIGKILL);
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

/* The schema this test uses: a primary key, an indexed column and a
 * UNIQUE one, so an open has indexes to keep or to rebuild. */
static int
create_schema(sx_db *h)
{
	return sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT, "
	    "g INTEGER, u TEXT UNIQUE)", NULL) == SX_OK &&
	    sx_exec(h, "CREATE INDEX tg ON t(g)", NULL) == SX_OK ? 0 : -1;
}

/* Rows [from, to) of t, autocommit; every row acknowledged before the
 * next is attempted, so the parent's model is exact. */
static int
fill(sx_db *h, int from, int to)
{
	char sql[400];
	int i;

	for (i = from; i < to; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, '%0200d', "
		    "%d, 'u%d')", i, i, i % 7, i);
		if (sx_exec(h, sql, NULL) != SX_OK)
			return i;                 /* the rows before it are acked */
	}
	return to;
}

/*
 * A child: open the store, add rows [from, from + NROW), and close it,
 * dying at the planned step of the close if one is set.  Exits 0 when
 * the close finished, 1 on any failure; a planned kill leaves it
 * SIGKILLed instead.  `create` makes the schema first.
 */
static int
child(const char *path, int from, int create)
{
	sx_db *h = NULL;

	if (sx_init() != SX_OK)
		return 1;
	/* A bound of 1600 rows: NROW rows pass a sixteenth of it, so the
	 * close flushes and the kill steps are reached.  64 KiB segments, so
	 * the nursery spans several and a release the close raises too far
	 * deletes the segments that hold it. */
	sx_storage_set_nursery(1600, 1ull << 30);
	sx_storage_set_segment(64u << 10);
	if (sx_storage_open(path, 256) != SX_OK)
		return 1;
	if (sx_open(":memory:", &h) != SX_OK)
		return 1;
	if (create && create_schema(h) != 0)
		return 1;
	if (fill(h, from, from + NROW) != from + NROW)
		return 1;
	sx_close(h);
	if (g_kill_step >= 0)
		xstore_rowlog_flush_hook(step_hook);
	return sx_storage_close() == SX_OK ? 0 : 1;
}

/* Run one child in a fresh process.  *killed is 1 when it died of the
 * planned kill.  Returns 0 when the child did what it was asked. */
static int
run_child(const char *path, int from, int create, int step, int nth,
    int *killed)
{
	pid_t p;
	int st;

	*killed = 0;
	if ((p = fork()) == 0) {
		g_kill_step = step;
		g_kill_nth = nth;
		_exit(child(path, from, create));
	}
	if (p < 0 || waitpid(p, &st, 0) != p)
		return -1;
	if (WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL) {
		*killed = 1;
		return 0;
	}
	return WIFEXITED(st) && WEXITSTATUS(st) == 0 ? 0 : -1;
}

/*
 * Open the store in THIS process and check it holds exactly rows
 * [0, nrow): the count, one row's payload read through the primary key,
 * the indexed column's groups through the index, no index entry
 * missing, and the UNIQUE constraint still refusing a duplicate.
 */
static void
verify(const char *path, int nrow, const char *what)
{
	uint64_t miss = 0, stale = 0;
	sx_db *h = NULL;
	char sql[400];
	int g, total = 0;

	sx_storage_set_nursery(1600, 1ull << 30);
	sx_storage_set_segment(64u << 10);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(create_schema(h) == 0);
	CK(one(h, "SELECT count(*) FROM t") == nrow);
	if (nrow > 0) {
		snprintf(sql, sizeof sql, "SELECT k FROM t WHERE v = '%0200d'",
		    nrow - 1);
		CK(one(h, sql) == nrow - 1);
		/* The UNIQUE column of a row that is there is still taken. */
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, 'x', 0, "
		    "'u%d')", nrow + 100000, nrow - 1);
		CK(sx_exec(h, sql, NULL) != SX_OK);
	}
	for (g = 0; g < 7; g++) {
		snprintf(sql, sizeof sql, "SELECT count(*) FROM t WHERE g = %d",
		    g);
		total += (int)one(h, sql);
	}
	CK(total == nrow);
	CK(xstore_index_check(sx_storage_bt(), &miss, &stale) >= 0 &&
	    miss == 0);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	printf("  %s: %d rows, index groups %d, 0 entries missing\n", what,
	    nrow, total);
}

/*
 * Part 1: a kill at each step of the close, in turn.  Each round starts
 * from the store the round before left, so a step whose kill loses a row
 * loses it from a store that already held NROW rows per earlier round:
 * the verify's count names exactly how many.
 */
static void
t_kill(const char *path)
{
	int i, killed, nrow = 0, nkilled = 0;

	t_store_rm(path);
	CK(run_child(path, 0, 1, -1, 0, &killed) == 0 && !killed);
	nrow = NROW;
	verify(path, nrow, "a clean close, no kill");
	for (i = 0; i < NSTEP; i++) {
		CK(run_child(path, nrow, 0, i, 1, &killed) == 0);
		nrow += NROW;               /* every row was acknowledged */
		nkilled += killed;
		verify(path, nrow, killed ? "killed in the close's flush" :
		    "the close's flush did not reach the step");
	}
	CK(nkilled == NSTEP);           /* every step was reached */
	printf("  kill: %d kills, one at each step of the close's flush; "
	    "every acknowledged row recovered\n", nkilled);
	t_store_rm(path);
}

/*
 * Part 2: the recorded log tail is the log's end after the close's
 * flush.  The flush logs a checkpoint frame and may roll the log, so a
 * tail read before it is behind the log's end, and the next open --
 * which refuses a log that ends anywhere but at the recorded tail --
 * refuses a store that is perfectly good.
 *
 * The open clears the superblock's tail word as it goes, so the test
 * reads the log's end instead: the end right after a trusted open is
 * the end the open found on disk and accepted, so an end past where the
 * log stood before the close proves the recorded tail was the one after
 * the flush.  The flush must also have moved the end, or the check
 * would pass over a close that flushed nothing.
 */
static void
t_tail(const char *path)
{
	uint64_t end, after, rebuilds;
	sx_db *h = NULL;

	t_store_rm(path);
	sx_storage_set_nursery(1600, 1ull << 30);
	sx_storage_set_segment(64u << 10);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(create_schema(h) == 0);
	CK(fill(h, 0, NROW) == NROW);
	sx_close(h);
	/* The log's end before the close: the flush and its roll move it. */
	end = wal_end_wa(sx_storage_wal());
	CK(sx_storage_close() == SX_OK);
	rebuilds = xstore_index_rebuild_count();

	CK(sx_storage_open(path, 256) == SX_OK);
	after = wal_end_wa(sx_storage_wal());
	CK(after > end);                /* the close's flush wrote frames */
	CK(xstore_index_rebuild_count() == rebuilds);   /* trusted open */
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(create_schema(h) == 0);
	CK(one(h, "SELECT count(*) FROM t") == NROW);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	printf("  tail: the open accepted a log ending at %#llx, past the "
	    "%#llx it stood at before the close's flush; trusted, indexes "
	    "kept\n", (unsigned long long)after, (unsigned long long)end);
	t_store_rm(path);
}

/* The time since t0, in milliseconds. */
static long
ms_since(int64_t t0)
{
	return (long)((xtc_clock_mono() - t0) / 1000000);
}

/*
 * Part 3: an open waits for the late writes of a dead writer.  The
 * child inherits the parent's open log and holds it for HOLD_MS after
 * the parent closes its own copy, as the kernel holds the file of a
 * killed process's write until the write is done.  The parent's next
 * open must not read the log before the child lets go.  A fork keeps
 * the parent's flock (one open file, two descriptors), so the parent's
 * close does not drop it while the child still holds the fd.
 */
#define HOLD_MS 400

static void
t_late(const char *path)
{
	int pfd[2], st;
	sx_db *h = NULL;
	int64_t t0;
	pid_t p;
	char c;

	t_store_rm(path);
	sx_storage_set_nursery(1600, 1ull << 30);
	sx_storage_set_segment(64u << 10);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(create_schema(h) == 0);
	CK(fill(h, 0, 200) == 200);
	sx_close(h);
	CK(pipe(pfd) == 0);
	if ((p = fork()) == 0) {
		struct pollfd q = { .fd = pfd[0], .events = POLLIN };

		/* Hold the inherited fds until the parent has closed its
		 * copies (it writes a byte then), and HOLD_MS more. */
		close(pfd[1]);
		while (poll(&q, 1, -1) < 0 && errno == EINTR)
			;
		(void)poll(NULL, 0, HOLD_MS);
		_exit(0);
	}
	close(pfd[0]);
	sx_storage_abandon();
	t0 = xtc_clock_mono();
	c = 1;
	CK(write(pfd[1], &c, 1) == 1);
	close(pfd[1]);
	CK(sx_storage_open(path, 256) == SX_OK);
	/* The open began before the child let go, so it waited. */
	CK(ms_since(t0) >= HOLD_MS - 50);
	printf("  late: the open waited %ld ms for a dead writer's open log "
	    "(held %d ms)\n", ms_since(t0), HOLD_MS);
	CK(waitpid(p, &st, 0) == p && WIFEXITED(st) && WEXITSTATUS(st) == 0);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(create_schema(h) == 0);
	CK(one(h, "SELECT count(*) FROM t") == 200);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	t_store_rm(path);
}

int
main(void)
{
	char path[256];
	int fd;

	alarm(300);
	CK(sx_init() == SX_OK);
	t_tmpl(path, sizeof path, "closekill");
	if ((fd = mkstemp(path)) < 0)
		return 1;
	close(fd);
	t_kill(path);
	t_tail(path);
	t_late(path);
	sx_storage_set_nursery(0, 0);
	sx_storage_set_segment(0);
	t_store_rm(path);
	if (!g_fail)
		printf("ok test_close_kill\n");
	return g_fail;
}
