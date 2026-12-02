/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_ckpt_bound.c
 *	The log stays bounded while the server runs, and crash recovery
 *	after periodic checkpoints keeps every committed write.
 *
 *	The engine is opened exactly as the server does (sx_storage_open +
 *	sx_storage_run on a loop) with a 256 KiB checkpoint floor and 256
 *	KiB WAL segments (a checkpoint flushes the row log's nursery, and
 *	the segments below the flush boundary are deleted).  Eight
 *	committer procs churn 64 rows (UPDATE, autocommit and BEGIN/COMMIT)
 *	for ~8 MB of log writes, so the live data stays tiny while the
 *	history is large.  The WAL's segment files are sampled while they
 *	run.  Then
 *	the engine is abandoned (a crash: no flush, no clean marker),
 *	reopened, and every row must hold its last committed value.
 *
 *	Before the fix nothing checkpointed while running: the log grew
 *	with the whole history (~8 MB here, unbounded in general).
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include "engine.h"
#include "wal.h"
#include "xtc.h"
#include "xtc_async.h"
#include "xtc_loop.h"
#include "xtc_proc.h"
#include "xtc_runtime.h"
#include "t_tmp.h"

#define NROW   64
#define NCMT   8
#define ROUNDS 600
#define PAD    200

static char         g_wal[300];
static int g_left;
static long g_max_wal, g_commits;
static long g_last[NROW]; /* last committed value per row */

/* The log's length (the file runs up to 8 MiB ahead of it: the log
 * preallocates, see wal_prealloc). */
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
	long id = (long)arg;
	sx_db *h = NULL;
	char sql[512], pad[PAD + 1];
	int r;
	memset(pad, 'p', PAD); pad[PAD] = '\0';
	if (sx_open(":memory:", &h) != SX_OK) { g_fail = 1; goto out; }
	for (r = 0; r < ROUNDS; r++) {
		/* each committer owns rows id, id+NCMT, ...: no write conflicts */
		int row = (int)id + NCMT * (r % (NROW / NCMT));
		long val = (long)r * 100 + id;
		long sz;
		snprintf(sql, sizeof sql,
		    "UPDATE t SET v=%ld, pad='%s' WHERE k=%d", val, pad, row);
		if (r % 3 == 0) {
			CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
			CK(sx_exec(h, sql, NULL) == SX_OK);
			if (sx_exec(h, "COMMIT", NULL) == SX_OK)
				xtc_atomic_store_long(&g_last[row], val,
				    xtc_mo_seq_cst);
			else
				g_fail = 1;
		} else if (sx_exec(h, sql, NULL) == SX_OK)
			xtc_atomic_store_long(&g_last[row], val,
			    xtc_mo_seq_cst);
		else
			g_fail = 1;
		xtc_atomic_fetch_add_long(&g_commits, 1, xtc_mo_seq_cst);
		/* The checkpoint proc looks every 50 ms, and on a fast disk
		 * the 1.3 MB of commits took 130 ms: room for two checkpoints,
		 * which failed the "> 2" below by chance.  The committers
		 * sleep together, so 5 ms every 10 rounds adds about 300 ms
		 * (six more looks) and leaves the bytes written unchanged. */
		if (r % 10 == 9)
			(void)xtc_proc_sleep(5LL * 1000 * 1000);
		sz = wal_bytes();
		if (sz > xtc_atomic_load_long(&g_max_wal, xtc_mo_seq_cst))
			xtc_atomic_store_long(&g_max_wal, sz, xtc_mo_seq_cst);
	}
	sx_close(h);
out:
	if (xtc_atomic_fetch_sub_i32(&g_left, 1, xtc_mo_seq_cst) == 1)
		sx_storage_quiesce();          /* stop the background procs */
}

int
main(void)
{
	char path[256], sql[128], side[320];
	xtc_loop_t *loop = NULL;
	xtc_proc_opts_t po = { .size = sizeof(xtc_proc_opts_t), .name = "cmt" };
	xtc_pid_t pid;
	sx_db *h = NULL;
	sx_stmt *st = NULL;
	long c, bad = 0, end_wal;
	int fd, i;

	/* SQL runs on fibers: use the server's 512 KiB stack (main.c), not
	 * the 64 KiB library default, which sanitizer frames can exceed. */
	if (xtc_runtime_set_stack_size(512u * 1024u) != XTC_OK) return 1;
	t_tmpl(path, sizeof path, "sqlxtc-ckpt");
	if ((fd = mkstemp(path)) < 0) return 1;
	close(fd);
	snprintf(g_wal, sizeof g_wal, "%s-wal", path);
	CK(sx_init() == SX_OK);
#ifdef SX_HAVE_PERIODIC_CHECKPOINT
	sx_storage_set_checkpoint(256u << 10);
#endif
	sx_storage_set_segment(256u << 10);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v INTEGER, pad TEXT)", NULL) == SX_OK);
	for (i = 0; i < NROW; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t(k,v,pad) VALUES(%d,-1,'')", i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		xtc_atomic_store_long(&g_last[i], -1, xtc_mo_seq_cst);
	}
	sx_close(h);

	xtc_atomic_store_i32(&g_left, NCMT, xtc_mo_seq_cst);
	if (xtc_loop_create(&loop) != XTC_OK) return 1;
	CK(sx_storage_run(loop) == SX_OK);
	for (c = 0; c < NCMT; c++)
		if (xtc_proc_spawn(loop, committer, (void *)c, &po, &pid) != XTC_OK)
			return 1;
	if (xtc_loop_run(loop) != XTC_OK) return 1;
	xtc_loop_destroy(loop);
	end_wal = wal_bytes();

	/* crash, then recover from the log alone */
	sx_storage_abandon();
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	for (i = 0; i < NROW; i++) {
		long got = -2;
		snprintf(sql, sizeof sql, "SELECT v FROM t WHERE k=%d", i);
		if (sx_prepare(h, sql, -1, &st, NULL) == SX_OK) {
			if (sx_step(st) == SX_ROW) got = (long)sx_column_int64(st, 0);
			sx_finalize(st);
		}
		if (got != xtc_atomic_load_long(&g_last[i], xtc_mo_seq_cst))
			bad++;
	}
	sx_close(h);
	printf("  commits=%ld log-written~%ld KB max-wal=%ld KB end-wal=%ld KB "
	       "checkpoints=%llu rows-wrong-after-crash=%ld\n",
	    xtc_atomic_load_long(&g_commits, xtc_mo_seq_cst),
	    xtc_atomic_load_long(&g_commits, xtc_mo_seq_cst) * (PAD + 80) /
	        1024,
	    xtc_atomic_load_long(&g_max_wal, xtc_mo_seq_cst) / 1024,
	    end_wal / 1024,
#ifdef SX_HAVE_PERIODIC_CHECKPOINT
	    (unsigned long long)sx_storage_checkpoints(),
#else
	    0ull,
#endif
	    bad);
	/* Bound: a flush every 256 KiB of WAL, and each releases the
	 * segments below its boundary (256 KiB each, deleted at the next
	 * roll): the WAL on disk must stay a few segments, never pass ~2 MiB
	 * (each segment file is preallocated up to its full size). */
	CK(xtc_atomic_load_long(&g_max_wal, xtc_mo_seq_cst) < 2048L * 1024L);
	CK(sx_storage_checkpoints() > 2);
	CK(bad == 0);
	(void)sx_storage_close();
	(void)sx_shutdown();
	t_store_rm(path);
	snprintf(side, sizeof side, "%s.dwb", path); unlink(side);
	if (g_fail) { fprintf(stderr, "FAIL: test_ckpt_bound\n"); return 1; }
	printf("  ok   periodic checkpoint: log bounded while running; crash"
	    " recovery keeps every committed write\n");
	return 0;
}
