/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_open_bounded.c
 *	An open's memory and time are bounded by the row log's nursery,
 *	not by the table (STORAGE_DESIGN 7.4: recovery is O(nursery)).
 *
 *	A store of ROWS rows of 200 bytes (about 50 MiB of rows) is loaded
 *	in statements of 1000 rows with the default nursery bound, then
 *	closed, cleanly and once by a crash.  A second store holds NEAR rows
 *	(just under the bound), all of them in the nursery, and is crashed.
 *	Each reopen, with a 256-frame (1 MiB) pool, must:
 *	  - grow the process's resident set by less than RSS_BASE plus
 *	    RSS_PER_ROW per nursery row: the nursery is what an open holds,
 *	    beside the pool and the run headers.  The first store's clean
 *	    opens replay no row (the close flushed the nursery) and its
 *	    crash open a few thousand at most, far less than its rows' 50
 *	    MiB (before the row log was durable every open loaded every row:
 *	    +69 MiB here); the second's replay a nearly full nursery;
 *	  - replay a nursery of at most twice the bound;
 *	  - serve every row (count, and a point read).
 *	The open time is printed, not asserted (a loaded host varies it).
 *
 *	Then CYCLES clean restarts of a small store, one row committed in
 *	each (STORAGE_DESIGN 7.4: a close flushes the nursery only when the
 *	next replay would be long).  Between the 100th restart and the last
 *	the run count, the WAL segment count and the WAL directory's size
 *	must not grow (beyond the rows' own bytes), and the close must not
 *	get slower: a close that flushed every time would add a run per
 *	restart, and every lookup and the close's own GC probe each run.
 *	"cycles N" as the arguments runs only this part, N restarts.
 *	Each reopen of the first part runs in a freshly exec'd process (this program with
 *	"open <path> <what>"), so the load's memory, still mapped in the
 *	loader, cannot hide the open's.
 */

#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "engine.h"
#include "xstore.h"
#include "xtc.h"
#include "t_tmp.h"

#define ROWS     200000
#define NEAR     60000              /* under the 65536-row nursery bound */
/* The open's memory: a fixed part (the pool, run headers, the engine's
 * tables), and per nursery row its frame (the 200-byte row) and its
 * keydir entry, about 360 bytes measured (REVIEW-sbconv2 N3).  The
 * fixed part depends on the host: 3.6 MiB on 24 CPUs, 4.7 to 8.6 MiB on
 * 32 (malloc's per-thread arenas), so its bound is 16 MiB, still far
 * below the +69 MiB of an open that loads every row. */
#define RSS_BASE    (16L * 1024)    /* KiB */
#define RSS_PER_ROW 640L            /* bytes */

/* AddressSanitizer keeps freed memory in its quarantine (256 MiB by
 * default), so the resident set measures the quarantine, not the open:
 * there the bound is printed, not asserted. */
#if defined(__SANITIZE_ADDRESS__)
#define RSS_CHECKED 0
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define RSS_CHECKED 0
#endif
#endif
#ifndef RSS_CHECKED
#define RSS_CHECKED 1
#endif

static long
rss_kb(void)
{
	FILE *f = fopen("/proc/self/status", "r");
	char l[256];
	long v = -1;

	while (f != NULL && fgets(l, sizeof l, f) != NULL)
		if (strncmp(l, "VmRSS:", 6) == 0)
			v = atol(l + 6);
	if (f != NULL)
		fclose(f);
	return v;
}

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

static void
load(const char *path, int rows)
{
	char *sql = malloc(1 << 20);
	sx_db *h = NULL;
	size_t o;
	int b, i;

	CK(sql != NULL);
	if (sql == NULL)
		return;
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	for (b = 0; b < rows / 1000; b++) {
		o = (size_t)sprintf(sql, "INSERT INTO t VALUES");
		for (i = 0; i < 1000; i++)
			o += (size_t)sprintf(sql + o, "%s(%d, '%0200d')",
			    i ? "," : "", b * 1000 + i + 1, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	sx_close(h);
	free(sql);
}

/* One reopen in a child of a store of `rows` rows: 0 when every bound
 * held. */
static int
reopen_child(const char *path, const char *what, long rows)
{
	sx_db *h = NULL;
	int64_t t0, t1;
	long r0, r1, n, k, bound;
	uint64_t nur;

	r0 = rss_kb();
	t0 = xtc_clock_mono();
	CK(sx_storage_open(path, 256) == SX_OK);
	t1 = xtc_clock_mono();
	r1 = rss_kb();
	nur = xstore_rowlog_nursery_rows(sx_storage_bt());
	CK(sx_open(":memory:", &h) == SX_OK);
	n = one(h, "SELECT count(*) FROM t");
	k = one(h, "SELECT k FROM t WHERE k = 12345");
	sx_close(h);
	bound = RSS_BASE + (long)nur * RSS_PER_ROW / 1024;
	printf("  %s: open %lld ms, RSS +%ld KiB (bound %ld), nursery %llu "
	    "rows, %ld rows\n", what, (long long)((t1 - t0) / 1000000),
	    r1 - r0, bound, (unsigned long long)nur, n);
	CK(!RSS_CHECKED || r1 - r0 < bound);
	CK(nur <= 2 * 65536u);
	CK(n == rows && k == 12345);
	(void)sx_storage_close();
	fflush(stdout);
	fflush(stderr);
	return g_fail;
}

static const char *g_self;

/* What a WAL directory holds: run files, segments, allocated bytes. */
struct waldir {
	int  runs, segs;
	long kib;
};

static struct waldir
waldir_of(const char *path)
{
	struct waldir w = { 0, 0, 0 };
	char d[300], p[600];
	struct dirent *e;
	struct stat sb;
	DIR *dh;

	snprintf(d, sizeof d, "%s-wal", path);
	if ((dh = opendir(d)) == NULL)
		return w;
	while ((e = readdir(dh)) != NULL) {
		snprintf(p, sizeof p, "%s/%s", d, e->d_name);
		if (e->d_name[0] == '.' || stat(p, &sb) != 0)
			continue;
		w.kib += (long)(sb.st_blocks / 2);
		w.runs += strncmp(e->d_name, "rl-", 3) == 0;
		w.segs += strncmp(e->d_name, "wal-", 4) == 0;
	}
	closedir(dh);
	return w;
}

/*
 * `cycles` clean restarts of a small store, one row each: the WAL
 * directory and the close's time at the 100th restart and at the last
 * must match (see the header).  The slack: a 1 MiB zero-fill chunk of
 * the segment plus the rows' bytes, and twice the close time plus 2 ms.
 */
static void
restart_cycles(const char *path, int cycles)
{
	struct waldir at100 = { 0, 0, 0 }, end;
	char sql[300];
	sx_db *h = NULL;
	int64_t t0, first = 0, last = 0;
	int c;

	t_store_rm(path);
	for (c = 0; c < cycles && !g_fail; c++) {
		CK(sx_storage_open(path, 256) == SX_OK);
		CK(sx_open(":memory:", &h) == SX_OK);
		if (c == 0)
			CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, "
			    "v TEXT)", NULL) == SX_OK);
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, '%0100d')",
		    c + 1, c);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		sx_close(h);
		t0 = xtc_clock_mono();
		CK(sx_storage_close() == SX_OK);
		t0 = xtc_clock_mono() - t0;
		if (c < 100)
			first += t0;
		if (c >= cycles - 100)
			last += t0;
		if (c == 99)
			at100 = waldir_of(path);
	}
	end = waldir_of(path);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(one(h, "SELECT count(*) FROM t") == cycles);
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	printf("  %d clean restarts: runs %d -> %d, segments %d -> %d, WAL "
	    "directory %ld -> %ld KiB, close %.2f -> %.2f ms (100th, last)\n",
	    cycles, at100.runs, end.runs, at100.segs, end.segs, at100.kib,
	    end.kib, first / 1e8, last / 1e8);
	CK(end.runs == at100.runs && end.segs == at100.segs);
	CK(end.kib <= at100.kib + 1024 + (long)cycles * 300 / 1024);
	/* The close walks the nursery (the GC's tombstone pass), which here
	 * grows to `cycles` rows, under the close's flush threshold: about
	 * 0.3 ms natively by the last restart, but ten times that under
	 * valgrind, so there the time is printed, not checked (a timing
	 * bound, never a correctness one: XTC_UNDER_VALGRIND). */
	if (getenv("XTC_UNDER_VALGRIND") == NULL)
		CK(last <= 2 * first + 100 * 2000000LL);
	t_store_rm(path);
}

static int
reopen(const char *path, const char *what, const char *rows)
{
	pid_t p;
	int st;

	fflush(stdout);
	fflush(stderr);
	if ((p = fork()) == 0) {
		execl(g_self, g_self, "open", path, what, rows, (char *)NULL);
		_exit(127);
	}
	return p > 0 && waitpid(p, &st, 0) == p && WIFEXITED(st) &&
	    WEXITSTATUS(st) == 0 ? 0 : 1;
}

int
main(int argc, char **argv)
{
	char path[256];
	int fd;

	alarm(300);
	CK(sx_init() == SX_OK);
	if (argc == 5 && strcmp(argv[1], "open") == 0)
		return reopen_child(argv[2], argv[3], atol(argv[4]));
	g_self = argv[0];
	t_tmpl(path, sizeof path, "openbound");
	if ((fd = mkstemp(path)) < 0)
		return 1;
	close(fd);
	unlink(path);
	if (argc == 3 && strcmp(argv[1], "cycles") == 0) {
		restart_cycles(path, atoi(argv[2]) > 100 ? atoi(argv[2]) : 101);
		return g_fail;
	}
	load(path, ROWS);
	CK(sx_storage_close() == SX_OK);
	CK(reopen(path, "clean close", "200000") == 0);
	CK(reopen(path, "clean close, again", "200000") == 0);
	/* A crash: a fresh page file, and every index rebuilt from the
	 * runs, through the pool. */
	CK(sx_storage_open(path, 256) == SX_OK);
	sx_storage_abandon();
	CK(reopen(path, "after a crash", "200000") == 0);
	t_store_rm(path);
	/* A nearly full nursery: every row is replayed from the WAL. */
	load(path, NEAR);
	CK(xstore_rowlog_nursery_rows(sx_storage_bt()) > NEAR);   /* and the catalog row */
	sx_storage_abandon();
	CK(reopen(path, "a nearly full nursery, after a crash", "60000") == 0);
	t_store_rm(path);
	restart_cycles(path, 1000);
	if (!g_fail)
		printf("ok test_open_bounded\n");
	return g_fail;
}
