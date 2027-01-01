/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/engine.c
 *	The single boundary between sqlxtc and the embedded SQL engine.
 *	This is the only application file that names the vendored
 *	engine's C API; the rest of the server speaks sx_ (engine.h).
 *	Replacing the backend with a from-scratch xtc-native engine is a
 *	rewrite of this file alone.
 */

#include "engine.h"
#include "xstore.h"
#include "btree.h"
#include "bufmgr.h"
#include "btnode.h"     /* BTNODE_CKSUM_OFF */
#include "wal.h"
#include "rowlog.h"     /* rl_boundary -- the open's chain check */

#ifdef SQLXTC_HAVE_LIME
#include "vexec.h"        /* vx_run -- the vectorized-executor fast path */
#include "sql_parse.h"    /* sql_parse_ast -- classify statements natively */
#include "sql_ast.h"
#endif
#include "xtc_async.h"     /* xtc_yield -- the fiber-yielding busy handler */
#include "xtc_blocking.h"  /* xtc_blocking_run -- the checkpoint off the loop */
#include "xtc_proc.h"      /* xtc_proc_sleep -- park, do not spin */
#include "xtc_inspect.h"   /* xtc_proc_info -- sx_storage_proc_pid */
#include "xtc_loop.h"      /* xtc_loop_t -- background storage procs */
#include "xtc_fs.h"        /* xtc_fs_stat -- the old one-file log */

#include <assert.h>
#include "xtc_atomic.h"
#include <ctype.h>
#include <dirent.h>      /* opendir: the run files of the hot set */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <unistd.h>      /* access, unlink, F_OK */

/*
 * sx_stmt -- the statement wrapper.  native == 0 wraps a VDBE statement
 * and every accessor below forwards to SQLite exactly as the engine
 * always has (the default, byte-for-byte unchanged).  native == 1 holds
 * a plan the native driver executes WITHOUT the VDBE: vexec for a
 * SELECT, the native write path for DML, the xstore native-txn API for
 * BEGIN/COMMIT/ROLLBACK/SAVEPOINT.  The driver is opt-in per process
 * (g_native_driver); until it is enabled sx_stmt.native is always 0.
 */
enum sx_native_kind {
	SXN_NONE = 0, SXN_SELECT, SXN_WRITE, SXN_BEGIN, SXN_COMMIT,
	SXN_ROLLBACK, SXN_SAVEPOINT, SXN_RELEASE, SXN_ROLLBACK_TO,
	SXN_CREATE, SXN_DROP, SXN_PRAGMA_NOP, SXN_PRAGMA_TABLE_INFO,
	SXN_CREATE_VIEW, SXN_DROP_VIEW, SXN_ALTER,
	SXN_CREATE_INDEX, SXN_DROP_INDEX, SXN_SET_ISO
};

struct sx_stmt {
	int            native;     /* always 1 (native-only); kept for the
	                            * public sx_stmt_is_native accessor */
	sx_db         *db;
#ifdef SQLXTC_HAVE_LIME
	enum sx_native_kind nkind;
	char          *sql;        /* statement text (write / re-runnable) */
	int            splevel;    /* SAVEPOINT/RELEASE/ROLLBACK TO level */
	char          *ddl_name;   /* CREATE/DROP table name */
	char          *ddl_cols;   /* CREATE coldefs (comma-joined) */
	vx_cell_t      binds[32];
	int            nbind;
	vx_result_t   *vres;       /* SELECT: materialized result */
	vx_pcache_t   *pcache;     /* SELECT / write: parse + plan, kept across
	                            * sx_reset (built on first execution) */
	int            cur;        /* current row in vres (-1 before first) */
	int            ran;        /* 1 once executed (one-shot for DML/txn) */
	int64_t        nchanges;
#endif
};

/* Native-driver enable.  ON by default: the engine runs every
 * recognized statement (the whole tested corpus -- reads, writes,
 * transactions, CREATE/DROP TABLE, value PRAGMA) through the native
 * sx_stmt driver with NO VDBE program, byte-identical to the VDBE.
 * SQLXTC_NATIVE_DRIVER=0 forces the VDBE (the differential oracle). */
static int g_native_driver = 1;

void sx_native_driver(int on) { g_native_driver = on ? 1 : 0; }
int  sx_native_driver_enabled(void) { return g_native_driver; }
/* The connection is now always SQLite-free native; sx_native_conn is a
 * retained no-op for API compatibility (the legacy handle is gone). */
void sx_native_conn(int on) { (void)on; }

#ifdef SQLXTC_HAVE_LIME
/*
 * A NATIVE connection handle.  When the native driver is on and the
 * libxtc storage engine is open, sx_open returns one of these instead
 * of a SQLite (xsql) connection: the engine then runs the entire
 * workload (the whole server test surface runs with zero VDBE
 * fallback -- verified) on xstore + vexec with NO sqlite3 connection
 * object at all.  It is identified by a magic first word, which the
 * handle-level entry points (sx_close / sx_errmsg / sx_changes /
 * sx_exec) check to route native vs SQLite.  The pointer's identity is
 * its key in xstore's g_dbmap (bt + ctx), exactly as a SQLite handle
 * was used -- xstore/vexec never dereference the connection.
 */
#define SX_NATIVE_MAGIC 0x73786E63u   /* "sxnc" */
struct sx_native_db {
	uint32_t   magic;          /* SX_NATIVE_MAGIC */
	char      *errmsg;         /* last error text (owned), or NULL */
	int64_t    changes;        /* rows changed by the last write */
	/* Named-savepoint stack: SQL savepoints nest by name, the storage
	 * engine tracks them by integer level (0-based depth).  spname[i] is
	 * the name of the savepoint opened at level i; spn is the count. */
	char       spname[32][64];
	int        spn;
	/* A statement failed on a write conflict inside a transaction: the
	 * engine rolled the transaction back at once (releasing its row
	 * write intents to the transactions waiting on them), but the client
	 * still believes it is open.  As in PostgreSQL every statement fails
	 * until the client ends the block: ROLLBACK succeeds, COMMIT fails
	 * (nothing was committed).  Without this a client that went on would
	 * run the rest of its "transaction" as autocommit statements. */
	int        aborted;
};

static int
sx_is_native_db(const sx_db *h)
{
	return h != NULL &&
	    ((const struct sx_native_db *)h)->magic == SX_NATIVE_MAGIC;
}

/* Is the connection's transaction block aborted (see sx_native_db)? */
static int
nat_aborted(const sx_db *h)
{
	return sx_is_native_db(h) && ((const struct sx_native_db *)h)->aborted;
}
#else
static int sx_is_native_db(const sx_db *h) { (void)h; return 0; }
#endif

/* Is this a native (VDBE-free) prepared statement? */
int  sx_stmt_is_native(const sx_stmt *st) { return st != NULL && st->native; }

/* Is `st` a native CREATE/DROP TABLE?  The server's live path keeps DDL
 * on the VDBE (its CREATE TABLE -> CREATE VIRTUAL TABLE rewrite + the
 * vtab schema must stay consistent), so db_exec_cached declines a
 * native DDL plan to the VDBE; native DDL is exercised by the dedicated
 * sx_prepare-direct path (test_native_driver). */
int  sx_stmt_is_ddl(const sx_stmt *st)
{
#ifdef SQLXTC_HAVE_LIME
	return st != NULL && st->native &&
	    (st->nkind == SXN_CREATE || st->nkind == SXN_DROP);
#else
	(void)st; return 0;
#endif
}

/* Native DML change count (0 for a SELECT / txn / DDL). */
int64_t sx_stmt_changes(const sx_stmt *st)
{
#ifdef SQLXTC_HAVE_LIME
	return (st != NULL && st->native) ? st->nchanges : 0;
#else
	(void)st; return 0;
#endif
}

int
sx_init(void)
{
	const char *nd = getenv("SQLXTC_NATIVE_DRIVER");
	if (nd != NULL && nd[0] == '0')
		g_native_driver = 0;
	return SX_OK;
}

int
sx_shutdown(void)
{
	return SX_OK;
}

int
sx_config_mutex(const void *methods)
{
	(void)methods;   /* native engine: no SQLite mutex subsystem */
	return SX_OK;
}

int
sx_config_mem(const void *methods)
{
	(void)methods;   /* native engine: no SQLite allocator subsystem */
	return SX_OK;
}

int
sx_config_serialized(void)
{
	return SX_OK;
}

/*
 * MULTITHREAD mode: the engine may be used by multiple threads, but a
 * single connection handle is never used by two threads at once.  This
 * is the connection-per-proc model -- each connection owns its handle
 * and runs on one loop thread -- and avoids the per-call mutexing that
 * SERIALIZED imposes.
 */
int
sx_config_multithread(void)
{
	return SX_OK;   /* native engine: no SQLite threading-mode subsystem */
}

/* ---- engine-native storage (xstore) lifecycle ---- */
static bm_t *g_xbm;
static bt_t *g_xbt;
static wal_t *g_xwal;
static char   g_xwal_path[1024];
static int    g_xrunning;        /* background procs spawned */

/*
 * Periodic checkpoint: the nursery flush.  The checkpoint proc moves the
 * row log's nursery (the rows committed since the last flush, held in
 * memory and replayed from the WAL at open) into a run file, and the
 * WAL below the new flush boundary is deleted at the next segment roll
 * (xstore_rowlog_flush).  It flushes when the WAL written since the
 * last flush passes g_ckpt_min (the --checkpoint-mb knob), or the
 * nursery passes its bound: g_nursery_rows rows (2^16, the level n0 of
 * STORAGE_DESIGN 9.1) or g_nursery_bytes record bytes (32 MiB, 9.1).
 * Commits keep running during a flush.  A failed flush keeps the
 * nursery (frozen) and is retried on a later tick; one that fails with
 * the nursery at twice its bound fail-stops the log (sx_flush_failed).
 *
 * The bound holds without the proc too (sx_nursery_check): a statement
 * that commits flushes the nursery itself once it is past the bound and
 * no checkpoint proc runs (an off-loop or embedded store), and always
 * once it is past twice the bound (the proc fell behind).  So the
 * nursery, which an open replays from the WAL and which is the row
 * log's only memory proportional to the data, stays about one bound
 * whatever the table's size.
 */
static uint64_t     g_ckpt_min = 64ull << 20;  /* bytes; sx_storage_set_checkpoint */
static uint64_t     g_nursery_rows = 65536u;   /* sx_storage_set_nursery */
static uint64_t     g_nursery_bytes = 32ull << 20;
static int g_ckpt_stop, g_ckpt_alive;
static xtc_pid_t    g_ckpt_pid;
static uint64_t g_ckpt_count;

void
sx_storage_set_checkpoint(uint64_t min_bytes)
{
	g_ckpt_min = min_bytes > 0 ? min_bytes : (64ull << 20);
}

void
sx_storage_set_nursery(uint64_t rows, uint64_t bytes)
{
	g_nursery_rows = rows > 0 ? rows : 65536u;
	g_nursery_bytes = bytes > 0 ? bytes : (32ull << 20);
}

uint64_t
sx_storage_checkpoints(void)
{
	return xtc_atomic_load_u64(&g_ckpt_count, xtc_mo_seq_cst);
}

void
sx_storage_rowlog_stats(uint64_t *nursery, uint64_t *runs, uint64_t *flushes)
{
	*nursery = g_xbt != NULL ? xstore_rowlog_nursery_rows(g_xbt) : 0;
	*runs = g_xbt != NULL ? xstore_rowlog_runs(g_xbt) : 0;
	*flushes = xtc_atomic_load_u64(&g_ckpt_count, xtc_mo_seq_cst);
}

static xtc_pid_t g_pp_pid, g_tr_pid;   /* provider, trickler */
static void (*g_fail_fn)(const char *, void *);
static void *g_fail_arg;

void
sx_storage_on_failure(void (*fn)(const char *what, void *arg), void *arg)
{
	g_fail_fn = fn;
	g_fail_arg = arg;
}

int
sx_storage_proc_pid(int which, xtc_pid_t *out)
{
	xtc_proc_info_t pi = XTC_PROC_INFO_INIT;
	xtc_pid_t p;

	if (!g_xrunning)
		return 0;
	switch (which) {
	case SX_PROC_WAL:
		if (g_xwal == NULL)
			return 0;
		p = wal_writer_pid(g_xwal);
		break;
	case SX_PROC_CKPT:      p = g_ckpt_pid; break;
	case SX_PROC_PROVIDER:  p = g_pp_pid; break;
	case SX_PROC_TRICKLER:  p = g_tr_pid; break;
	default:                return 0;
	}
	if (xtc_proc_info(p, &pi) != XTC_OK || !pi.alive)
		return 0;
	*out = p;
	return 1;
}

int
sx_storage_ckpt_pid(xtc_pid_t *out)
{
	if (!xtc_atomic_load_i32(&g_ckpt_alive, xtc_mo_seq_cst))
		return 0;
	*out = g_ckpt_pid;
	return 1;
}

/* At-exit hook: clear the alive flag on every exit path (a killed
 * checkpoint proc left it set, and sx_ckpt_stop waited 2 s for it). */
static void
sx_ckpt_dead(void *arg)
{
	(void)arg;
	xtc_atomic_store_i32(&g_ckpt_alive, 0, xtc_mo_seq_cst);
}

/*
 * A flush failed.  Below twice the nursery's bound it is retried later
 * (a full disk may clear).  At twice the bound the nursery may not grow
 * further: the log is fail-stopped, so every later write is refused
 * (SX_MSG_WAL_IO) and the store is read-only until restart, whose open
 * replays the nursery the WAL holds.  Without this, a flush that keeps
 * failing (ENOSPC) let the nursery grow without bound while every
 * statement retried it.
 */
static void
sx_flush_failed(void)
{
	if (g_xwal == NULL || wal_failed(g_xwal) ||
	    xstore_rowlog_flush_due(g_xbt, g_nursery_rows,
	    g_nursery_bytes) != 2)
		return;
	fprintf(stderr, "sqlxtc: the row log's nursery is past twice its bound "
	    "and cannot be flushed: the store is read-only until restart\n");
	wal_fail_stop(g_xwal);
}

/* Flush the nursery once.  SX_OK, or SX_ERROR (the nursery is kept). */
static int
sx_flush_once(void)
{
	if (xstore_rowlog_flush(g_xbt) != XTC_OK) {
		sx_flush_failed();
		return SX_ERROR;
	}
	xtc_atomic_fetch_add_u64(&g_ckpt_count, 1, xtc_mo_seq_cst);
	return SX_OK;
}

/*
 * After a statement that may have committed: keep the nursery bounded
 * (see the periodic checkpoint above).  Past the bound with no
 * checkpoint proc, flush unless a flush runs already; past twice the
 * bound, flush, waiting for one that runs.  A failed flush keeps the
 * nursery; the next statement tries again, until the nursery reaches
 * twice the bound (sx_flush_failed).
 */
static void
sx_nursery_check(void)
{
	int due;

	if (g_xbt == NULL || g_xwal == NULL || wal_failed(g_xwal))
		return;
	due = xstore_rowlog_flush_due(g_xbt, g_nursery_rows, g_nursery_bytes);
	if (due == 2) {
		(void)sx_flush_once();
	} else if (due == 1 &&
	    !xtc_atomic_load_i32(&g_ckpt_alive, xtc_mo_seq_cst)) {
		if (xstore_rowlog_try_flush(g_xbt) == XTC_OK)
			xtc_atomic_fetch_add_u64(&g_ckpt_count, 1, xtc_mo_seq_cst);
	}
}

static void
sx_ckpt_proc(void *arg)
{
	uint64_t floor = 0, sz;
	(void)arg;
	(void)xtc_proc_at_exit(sx_ckpt_dead, NULL);
	while (!xtc_atomic_load_i32(&g_ckpt_stop, xtc_mo_seq_cst)) {
		void *m = NULL;
		size_t mn = 0;
		/* Tick every 50 ms; sx_ckpt_stop's message ends the wait early. */
		if (xtc_recv(&m, &mn, 50LL * 1000 * 1000) == XTC_OK)
			xtc_free(m);
		if (xtc_atomic_load_i32(&g_ckpt_stop, xtc_mo_seq_cst))
			break;
		if (g_xwal == NULL || wal_failed(g_xwal))
			continue;
		/* wal_size is a log position: it only rises while the log is
		 * open, across segment rolls too. */
		sz = wal_size(g_xwal);
		if (sz - floor < g_ckpt_min &&
		    xstore_rowlog_flush_due(g_xbt, g_nursery_rows,
		    g_nursery_bytes) == 0)
			continue;
		if (sx_flush_once() == SX_OK)
			floor = sz;
	}
}

/* Stop the checkpoint proc and, on a proc, wait for it to finish any
 * checkpoint in progress.  Off a proc there is no wait, as for the
 * other storage procs: the caller is past xtc_exec_run / xtc_loop_run,
 * so the proc's loop no longer runs (waiting there cost 20 s per
 * shutdown) and the proc cannot touch the engine again. */
static void
sx_ckpt_stop(void)
{
	int i;
	if (!xtc_atomic_load_i32(&g_ckpt_alive, xtc_mo_seq_cst))
		return;
	xtc_atomic_store_i32(&g_ckpt_stop, 1, xtc_mo_seq_cst);
	(void)xtc_send(g_ckpt_pid, "s", 1);     /* end its tick wait now */
	if (xtc_pid_is_none(xtc_self()))
		return;
	for (i = 0;
	     i < 2000 && xtc_atomic_load_i32(&g_ckpt_alive, xtc_mo_seq_cst);
	     i++)
		(void)xtc_proc_sleep(1LL * 1000 * 1000);
}

int
sx_open(const char *path, sx_db **out)
{
	int memlike = (path == NULL || path[0] == '\0' ||
	    strcmp(path, ":memory:") == 0 ||
	    strstr(path, "mode=memory") != NULL);   /* shared-cache :memory: URI */
	int rc;
	struct sx_native_db *nd;

	/*
	 * The connection is always a SQLite-free native handle over the
	 * global storage engine: the entire workload runs on xstore + vexec
	 * with no SQLite object.  (A connection opened before the storage
	 * engine is up has no B-tree to bind -- an error.)
	 */
	if (g_xbt == NULL) { *out = NULL; return SX_ERROR; }
	nd = (struct sx_native_db *)calloc(1, sizeof *nd);
	if (nd == NULL) { *out = NULL; return SX_NOMEM; }
	nd->magic = SX_NATIVE_MAGIC;
	nd->errmsg = NULL;
	nd->changes = 0;
	(void)memlike;
	rc = xstore_register_native((struct xsql *)nd, g_xbt);
	if (rc != SX_OK) { free(nd); *out = NULL; return rc; }
	*out = (sx_db *)nd;
	return SX_OK;
}

#ifdef SQLXTC_HAVE_LIME
/*
 * Open a SQLite-free native connection over a caller-provided B-tree
 * (not the global storage engine).  Used by the storage-engine tests,
 * which create their own bm/bt and want to drive it through SQL with no
 * SQLite object.  The handle is a tagged native handle registered to
 * `bt`; close it with sx_close.
 */
int
sx_open_bt(bt_t *bt, sx_db **out)
{
	struct sx_native_db *nd;
	int rc;
	*out = NULL;
	if (bt == NULL) return SX_MISUSE;
	nd = (struct sx_native_db *)calloc(1, sizeof *nd);
	if (nd == NULL) return SX_NOMEM;
	nd->magic = SX_NATIVE_MAGIC;
	nd->errmsg = NULL;
	nd->changes = 0;
	nd->spn = 0;
	rc = xstore_register_native((struct xsql *)nd, bt);
	if (rc != SX_OK) { free(nd); return rc; }
	*out = (sx_db *)nd;
	return SX_OK;
}
#endif

/* Buffer-manager write-ahead hook: ensure the log is durable through a
 * page's LSN before the page is written. */
static int
sx_wal_flush_cb(void *ctx, uint64_t lsn)
{
	return wal_flush_through((wal_t *)ctx, lsn);
}

/*
 * Buffer-manager checksum hook: a page failed its checksum on load.
 * Fail-stop the log, as a failed log write does.  The reader gets an
 * error, not the page.  A commit's log frame is durable before it is
 * applied, so a commit whose apply hit the bad page is in the log but
 * not in the base, and the base must never be trusted again: with the
 * log failed, every later commit is refused, no flush runs, and
 * sx_storage_close sets no clean flag.  The next open discards the page
 * file and rebuilds the indexes from the row log (its runs and the
 * nursery the log holds), which repairs a page of the page file.  A
 * page of a run file is the only copy of its rows: no restart repairs
 * it, so it is also logged, with the file, for the operator.
 */
static const char *sx_cksum_msg(char *buf, size_t cap);

static void
sx_cksum_cb(void *ctx, bm_pid_t pid)
{
	char buf[1400];

	wal_fail_stop((wal_t *)ctx);
	if (BM_PID_FILE(pid) != 0 && sx_cksum_msg(buf, sizeof buf) != NULL)
		fprintf(stderr, "sqlxtc: %s\n", buf);
}

/*
 * A page write-back failed (a full disk, EIO): the page file can no
 * longer take the pages that must leave the pool, so the engine
 * fail-stops its log exactly as for a failed log write.  Every later
 * write gets the I/O error, reads keep working, the close does not mark
 * the store clean (the dirty pages were never written), and the next
 * open replays the WAL, which holds every acknowledged commit.  Without
 * it a pool full of dirty pages that could not be written made every
 * commit wait for a frame forever (REVIEW-phaseb S2).  Logged once, with
 * the page, since a client sees only the I/O error.
 */
static void
sx_wfail_cb(void *ctx, bm_pid_t pid)
{
	fprintf(stderr, "sqlxtc: a page write-back failed (page %llu of file "
	    "%u): the store is read-only until restart, which replays the "
	    "log; check that the disk has space and is healthy\n",
	    (unsigned long long)BM_PID_PAGE(pid), (unsigned)BM_PID_FILE(pid));
	wal_fail_stop((wal_t *)ctx);
}

/* 1 if `walpath` exists and is a regular file: the one-file log of a
 * store from before the row log.  0 if it is absent or a directory. */
static int
sx_storage_is_one_file_log(const char *walpath)
{
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;

	return xtc_fs_stat(walpath, &st) == XTC_OK && !st.is_dir;
}

/*
 * ---- buffer-pool sizing (KNOWN_ISSUES KI-009) ----
 *
 * The pool's size is the one setting that decides whether a store runs
 * at memory speed or at disk speed, and the bufmgr's default is 256
 * frames (1 MiB).  For anything but a toy store that is far too small:
 * TPROC-C at 10 warehouses measured 6x on a pool that held the working
 * set against the default, with most of the CPU in the CLOCK sweep
 * because every allocation had to evict.  A default that costs 6x is
 * the wrong default for an example people run, so the server sizes the
 * pool from the store it is opening unless the operator says otherwise.
 *
 * HOT SET.  Measurably: the bytes of the page file plus the run files,
 * which is every byte a read can touch (the nursery is in memory, and
 * the WAL segments are never read except by the open's replay).  A pool
 * that holds all of it never evicts.
 *
 * THE RULE.  Without --storage-frames:
 *
 *   n_frames = max(256, min(a quarter of the hot set,
 *                           a quarter of xtc_mem_max(), SX_POOL_CAP))
 *
 * A quarter of the store, not all of it: a pool that holds the whole
 * store is ideal and is what the KNOWN_ISSUES entry measures, but a
 * server must not claim memory in proportion to a disk that may be far
 * larger than RAM.  A quarter keeps a store several times RAM's size
 * working while giving a store that fits a pool that holds its hot
 * pages; an operator who wants the whole store resident passes
 * --storage-frames and is told the number to pass.
 *
 * A quarter of MEMORY as well, because the store is not the only bound.
 * xtc_mem_max() is the cgroup v2 memory.max of this process's cgroup
 * when one is set and the host's total physical memory otherwise, so it
 * is the number a container honours.  Without it a 1.3 GiB store chose a
 * 325 MiB pool on every host, and under MemoryMax=256M the open
 * SUCCEEDED and the first table scan was OOM-killed -- the pool is
 * allocated but untouched until a read needs a frame, so the server logs
 * "ready", accepts connections, and dies under the first query that
 * scans (REREVIEW-phaseb SF-4).  A quarter leaves room for the row log's
 * nursery, the connections' buffers and the statements' arenas, which
 * are not in the pool.  A cap of 0 (a platform that reports nothing)
 * means unknown: the memory bound is then simply not applied.
 *
 * SX_POOL_CAP is 1 GiB of frames (262144 at 4 KiB, the size the TPROC-C
 * measurement found best on a 128-vCPU host), so the automatic choice
 * never takes more than that however big the store or the host is.
 *
 * The floor of 256 frames (the bufmgr's own default, 1 MiB) is applied
 * LAST, so a tiny cgroup still gets a working store rather than a pool
 * of zero frames: 1 MiB is small enough that it cannot be the difference
 * between running and being killed.
 *
 * The log line names which bound decided, so an operator can tell a pool
 * limited by the host from one limited by the store.
 *
 * RE-EVALUATION.  The size is chosen at open and not changed while the
 * store runs.  bm_create allocates the pool and its page table in one
 * piece and nothing resizes them; growing the pool at a nursery flush
 * would mean re-hashing the page table under every reader and moving
 * every resident page, for a store that grows by one run per flush (a
 * few MiB).  A store that outgrows its pool by a lot does so over a
 * session long enough that a restart is reasonable, and a restart
 * re-sizes.  So: chosen at open, named in the log line, and an operator
 * who needs more passes --storage-frames.
 */
#define SX_POOL_MIN  256u              /* the bufmgr's own default */
#define SX_POOL_CAP  (1ull << 30)      /* bytes of frames, automatic only */

/* Which bound decided the automatic size (sx_storage_pool_bound). */
#define SX_POOL_BY_STORE  0
#define SX_POOL_BY_MEMORY 1
#define SX_POOL_BY_CAP    2
#define SX_POOL_BY_FLOOR  3

/* What the last open chose, for the server's log line and the tests:
 * the frames, the hot set it measured, whether it chose or was told
 * (sx_storage_pool), and which bound decided (sx_storage_pool_bound). */
static unsigned int g_pool_frames;
static uint64_t     g_pool_hot;
static int          g_pool_auto;
static int          g_pool_bound;

/* The memory figure the next automatic size uses: 0 asks the system
 * (xtc_mem_max), any other value is used as given.  A test needs this
 * because it cannot lower the host's memory, and a cgroup is not
 * available to every harness (sx_storage_set_mem_max). */
static int64_t g_mem_max_override;

void
sx_storage_set_mem_max(int64_t bytes)
{
	g_mem_max_override = bytes > 0 ? bytes : 0;
}

void
sx_storage_pool(unsigned int *frames, uint64_t *hot_bytes, int *automatic)
{
	if (frames != NULL) *frames = g_pool_frames;
	if (hot_bytes != NULL) *hot_bytes = g_pool_hot;
	if (automatic != NULL) *automatic = g_pool_auto;
}

int
sx_storage_pool_bound(void)
{
	return g_pool_bound;
}

/* The hot set: the bytes of the page file and of every run file in the
 * WAL directory.  The WAL segments are left out: nothing but the open's
 * replay reads them, and they are read once, sequentially. */
static uint64_t
sx_hot_set_bytes(const char *dpath, const char *walpath)
{
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;
	uint64_t total = 0;
	char p[1400];
	DIR *dh;
	struct dirent *e;

	if (xtc_fs_stat(dpath, &st) == XTC_OK && !st.is_dir)
		total = st.bytes;
	if ((dh = opendir(walpath)) == NULL)
		return total;
	while ((e = readdir(dh)) != NULL) {
		if (strncmp(e->d_name, "rl-", 3) != 0)
			continue;
		snprintf(p, sizeof p, "%s/%s", walpath, e->d_name);
		st = (xtc_fs_stat_t)XTC_FS_STAT_INIT;
		if (xtc_fs_stat(p, &st) == XTC_OK && !st.is_dir)
			total += st.bytes;
	}
	(void)closedir(dh);
	return total;
}

/* The pool size for a store whose hot set is `hot` bytes, in frames of
 * `page_size`: see the rule above.  *bound takes which of the four
 * decided, for the log line. */
static unsigned int
sx_pool_frames(uint64_t hot, uint32_t page_size, int *bound)
{
	uint64_t want = hot / 4 / page_size;
	uint64_t cap = SX_POOL_CAP / page_size;
	int64_t mem = g_mem_max_override > 0 ? g_mem_max_override :
	    xtc_mem_max();

	*bound = SX_POOL_BY_STORE;
	if (mem > 0 && (uint64_t)mem / 4 / page_size < want) {
		want = (uint64_t)mem / 4 / page_size;
		*bound = SX_POOL_BY_MEMORY;
	}
	if (want > cap) {
		want = cap;
		*bound = SX_POOL_BY_CAP;
	}
	/* The floor last: a cgroup too small for even a quarter of 1 MiB
	 * still gets a working store. */
	if (want < SX_POOL_MIN) {
		want = SX_POOL_MIN;
		*bound = SX_POOL_BY_FLOOR;
	}
	return (unsigned int)want;
}

/*
 * Open (or reopen) the libxtc-native storage engine.  The store is the
 * page file `path` (the B-tree: the secondary indexes, and in phase (b)
 * the superseded row versions that snapshots read) and the directory
 * `path`-wal, which holds the segmented WAL, the row log's MANIFEST and
 * its run files.  The row log holds every current version.
 *
 *   The row log (always): the manifest's runs are opened and the
 *   nursery -- every committed frame of the WAL from the manifest's
 *   flush boundary -- is replayed into memory (xstore_rowlog_open).
 *   That is all of the row log's recovery: O(nursery), not O(database).
 *
 *   The page file: trusted after a clean close (the superblock clean
 *   flag), cleared and fsync'd before any work so a crash from here on
 *   discards it.  The secondary indexes are trusted too when the close
 *   recorded them complete (SX_SUP_IDX).  Otherwise the base may be
 *   torn by a partial mid-SMO eviction, so it is discarded: the new one
 *   starts empty (the superseded versions it held served only snapshots,
 *   and no snapshot survives a crash), and the indexes are rebuilt from
 *   the row log: O(table) until the indexes get their own redo (phase
 *   f).
 *
 * Every check that can refuse the store runs before the page file is
 * written, so a refusal changes nothing and the next open refuses it
 * again.  A non-empty page file beside a WAL directory with no MANIFEST
 * or no segment is refused (its rows are gone with the row log); an
 * absent or empty page file is a new store, or a lost page file whose
 * indexes the row log rebuilds.
 *
 * No loop is required; call sx_storage_run once the loop is up.
 */
static int g_storage_direct = 0;
static int g_storage_adaptive = 0;

/* Superblock words (bt_set_ext) a clean close records and the next open
 * reads: the index trust tag (xstore_index_trust_tag) and the stale
 * entries left.  A store from before them reads zeros: rebuild the
 * indexes. */
#define SX_SUP_IDX       0
/* The WAL's end at the clean close (a WAL address, wal_end_wa): the
 * trusted open refuses a log that ends anywhere else, since the only
 * way it can end sooner is a lost newest segment, and a later one means
 * frames the close never wrote.  Words 2-4 held the one-file log's tail
 * (1.60 - 2.2; word 4 was 1 after a clean close, which is how an older
 * page file is told apart); a clean open clears them. */
#define SX_SUP_TAIL      1
#define SX_SUP_IDX_GARB  5   /* stale index entries left (xstore_index_close) */

/* Opens that found a trusted base failing a page checksum and rebuilt
 * it from the log (sx_storage_cksum_rebuilds). */
static uint64_t g_cksum_rebuilds;

uint64_t
sx_storage_cksum_rebuilds(void)
{
	return g_cksum_rebuilds;
}

uint64_t
sx_storage_index_mismatches(void)
{
	return xstore_index_mismatches();
}

/* WAL segment size (wal_opts_t.segment_bytes): sx_storage_set_segment. */
static uint64_t g_seg_bytes = 64ull << 20;

void
sx_storage_set_segment(uint64_t bytes)
{
	g_seg_bytes = bytes > 0 ? bytes : (64ull << 20);
}

/* Configure direct I/O + adaptive writeback for the next sx_storage_open. */
/* CLOCK sweep bound for the next sx_storage_open (bm_opts_t
 * claim_threshold).  The bufmgr's default is 0 (unbounded); the server
 * uses 128, the value bufmgr.h documents for opt-in.  TPC-C at 10
 * warehouses, 8 connections, 65536 frames: 0 -> 11-14k tpmC with the
 * CLOCK hand circling a hot pool (evict_one 78% of the server), 128 ->
 * 64k; elsewhere within +-3% (1, 32 connections; 262144 frames). */
static uint32_t g_storage_claim = 128;
void
sx_storage_set_claim(uint32_t threshold)
{
	g_storage_claim = threshold;
}

/* Buffer-pool placement for the next sx_storage_open (bm_opts_t.numa,
 * .huge).  Off by default: the pool is one allocation placed by first
 * touch, which is what every measurement before 2.9 ran. */
static int g_storage_numa = 0;
static int g_storage_huge = 0;
void
sx_storage_set_placement(int numa, int huge)
{
	g_storage_numa = numa;
	g_storage_huge = huge ? 1 : 0;
}

void
sx_storage_set_io(int direct, int adaptive)
{
	g_storage_direct = direct ? 1 : 0;
	g_storage_adaptive = adaptive ? 1 : 0;
}

/* Undo a failed sx_storage_open: the log, the tree, the row log (rl,
 * when not yet the tree's) and the buffer manager. */
static void
sx_storage_open_fail(struct rowlog *rl)
{
	if (g_xwal != NULL) { wal_close(g_xwal); g_xwal = NULL; }
	if (g_xbt != NULL && bt_user(g_xbt) == rl)
		rl = NULL;                    /* the tree owns it */
	if (g_xbt != NULL) { bt_close(g_xbt); g_xbt = NULL; }
	xstore_rowlog_free(rl);
	if (g_xbm != NULL) { bm_destroy(g_xbm); g_xbm = NULL; }
}

/* How long an open waits for a dead writer's last writes (wal.c). */
#define SX_LATE_WRITE_NS (60LL * 1000 * 1000 * 1000)

int
sx_storage_open(const char *path, unsigned int n_frames)
{
	bm_opts_t o = BM_OPTS_DEFAULT;
	wal_opts_t wo;
	const char *dpath = (path && path[0]) ? path : "sqlxtc.xdb";
	xtc_fs_stat_t pst = XTC_FS_STAT_INIT;
	struct rowlog *rl = NULL;
	uint64_t clean = 0, clock = 0, idxtag = 0, idxgarb = 0, rclock = 0;
	uint64_t tail = 0;
	int trusted = 0, used, i, rc;

	if (g_xbt != NULL)
		return SX_OK;                 /* already open */
	/* Prune each written row's dead versions on the write (HOT-style,
	 * adaptive: it backs off when there is nothing to prune).  Without it
	 * every UPDATE kept its predecessor until a full xstore_gc, and a
	 * ledger store of 100k accounts after 2M transfers was 1.17 GB
	 * against 693 MB with it -- and faster with it (smaller tree, fewer
	 * evictions).  Time travel (xstore_as_of) then reaches only
	 * snapshots someone pins, as in PostgreSQL. */
	xstore_autovacuum_default(1);

	o.path = dpath;
	snprintf(g_xwal_path, sizeof g_xwal_path, "%s-wal", dpath);
	/* Size the pool from the store unless the caller named a size (see
	 * sx_pool_frames above).  Both paths report what they chose and what
	 * the store needs, so the operator can see the one from the other. */
	g_pool_hot = sx_hot_set_bytes(dpath, g_xwal_path);
	if (n_frames > 0) {
		uint64_t need = (g_pool_hot + o.page_size - 1) / o.page_size;
		o.n_frames = n_frames;
		g_pool_auto = 0;
		/* Named in pages, not MiB: a pool a little under a small store
		 * rounds to the same MiB figure on both sides, and a warning
		 * that reads "2 MiB, below this store's 2 MiB" tells the
		 * operator nothing.  The KiB of each is there to size by, and
		 * the end names the value to pass: the store's page count IS
		 * the number, but a reader has to notice that (N-2). */
		if ((uint64_t)n_frames < need)
			fprintf(stderr, "sqlxtc: --storage-frames=%u (%llu KiB) is "
			    "below this store's %llu pages of rows and indexes "
			    "(%llu KiB): reads will evict; pass "
			    "--storage-frames=%llu to hold the store\n", n_frames,
			    (unsigned long long)((uint64_t)n_frames *
			    o.page_size >> 10), (unsigned long long)need,
			    (unsigned long long)(g_pool_hot >> 10),
			    (unsigned long long)need);
	} else {
		o.n_frames = sx_pool_frames(g_pool_hot, o.page_size,
		    &g_pool_bound);
		g_pool_auto = 1;
	}
	g_pool_frames = o.n_frames;
	/* No double-write ring.  The page file is trusted only after a CLEAN
	 * close (every page written and fdatasynced before the superblock
	 * says so, below and in sx_storage_close), and the flag is cleared
	 * durably before the first change; after any crash the file is
	 * truncated and rebuilt from the log.  A torn page can therefore
	 * never be read, and the ring -- an image plus an fdatasync before
	 * every page write -- cost ~1,000 fdatasyncs/s under TPC-C for no
	 * protection (test_torn_base).  The ring stays in bufmgr for the
	 * in-place (ARIES) recovery path, which does trust the base. */
	o.double_write = 0;
	o.lsn_off = 0;        /* ARIES page LSN: first field of every btnode */
	o.direct = g_storage_direct;             /* cache-bypass page store */
	o.adaptive_writeback = g_storage_adaptive;  /* GA-tuned trickler */
	o.claim_threshold = g_storage_claim;       /* sweep bound (0 = off) */
	o.numa = (uint8_t)g_storage_numa;          /* frame placement */
	o.huge = (uint8_t)g_storage_huge;
	o.cksum_off = BTNODE_CKSUM_OFF;  /* page checksum: every node + ovf page */
	o.cksum = wal_crc32c;

	/* A store from before the row log (sqlxtc as shipped in v2026.11.23,
	 * libxtc 2.1.x, and earlier) keeps its log in ONE file at <path>-wal
	 * and its rows in the page file.  This build reads neither (no
	 * migration, STORAGE_COMMON): refuse it by name, before anything here
	 * writes. */
	if (sx_storage_is_one_file_log(g_xwal_path)) {
		fprintf(stderr, "sqlxtc: %s is a one-file write-ahead log, the "
		    "store format of sqlxtc as shipped in libxtc v2026.11.23, "
		    "2.1.x, and earlier (rows in the page file, no row log): this "
		    "build reads only the row-log format (a <path>-wal directory "
		    "with a MANIFEST) and does not convert; export the data with "
		    "the older server (SELECT every table) and load it into a new "
		    "store (docs/examples/sqlxtc.md, \"Upgrading from an older "
		    "store\")\n", g_xwal_path);
		return SX_ERROR;
	}

	/* A process killed with writes in flight is reaped before they
	 * land (wal.c, "Late writes"): wait for them before reading a byte,
	 * or the replay reads a log that a dead process is still writing,
	 * and this process's frames are then overwritten by it. */
	if (wal_wait_writes(dpath, SX_LATE_WRITE_NS) != XTC_OK ||
	    wal_wait_seg_writes(g_xwal_path, SX_LATE_WRITE_NS) != XTC_OK) {
		fprintf(stderr, "sqlxtc: %s: a process that wrote the store "
		    "still has writes in flight after %d s; the store is not "
		    "opened (retry once that process is gone)\n", dpath,
		    (int)(SX_LATE_WRITE_NS / 1000000000LL));
		return SX_ERROR;
	}

	/*
	 * Nothing below writes the page file until the store is known to
	 * open: a refusal leaves every file as it was, so the next open
	 * decides the same way (B1).  Whether the page file has been used
	 * comes from the file itself, never from its clean flag: any byte in
	 * it means a store was here, and its rows are in the row log.  A
	 * missing or empty page file is a new store (or one whose page file
	 * was lost: the indexes are rebuilt from the row log).
	 */
	used = xtc_fs_stat(dpath, &pst) == XTC_OK && !pst.is_dir &&
	    pst.bytes > 0;
	/* Open the page file without truncating it, and try to trust a
	 * cleanly shut-down base.  A superblock that fails its checksum, or
	 * one of an older format (1.59 and before: no page checksums,
	 * superblock "XBT1"), is refused by bt_reopen: the page file is then
	 * discarded and its indexes rebuilt from the row log. */
	o.reopen = 1;
	if (bm_create(&o, &g_xbm) != XTC_OK)
		return SX_ERROR;
	if (used && bt_reopen(g_xbm, &g_xbt) == XTC_OK) {
		bt_get_meta(g_xbt, &clean, &clock);
		if (clean == 1)
			trusted = 1;
		else { bt_close(g_xbt); g_xbt = NULL; }  /* torn base */
	}
	/*
	 * The row log (STORAGE_DESIGN 7.4): open the manifest and its runs,
	 * then replay the nursery, every committed frame from the flush
	 * boundary.  A used page file with no MANIFEST or no WAL segment is
	 * refused here.  Replay only reads the log, so a crash here repeats
	 * it.  A replay that cannot finish refuses the open with the log and
	 * the runs untouched.
	 */
	if (xstore_rowlog_open(g_xbm, g_xwal_path, used, &rl, &rclock,
	    &tail) != XTC_OK) {
		sx_storage_open_fail(rl);
		return SX_ERROR;
	}
	/* After a clean close the log must end where the close left it.  A
	 * crash can end it anywhere past the flush boundary, so this is the
	 * only open that can see a lost newest segment that did not hold the
	 * boundary (the replay finds one that did). */
	/* A clean close by a build before the row log set word 4 (its
	 * SX_SUP_TAIL_OK); this format never writes it (the open clears
	 * every word).  So such a page file, copied beside a row-log
	 * directory, is named for what it is rather than taken for a log
	 * missing its segments. */
	if (trusted && bt_get_ext(g_xbt, 4) == 1) {
		fprintf(stderr, "sqlxtc: %s was written by an older sqlxtc (the "
		    "one-file log format, libxtc v2026.11.23, 2.1.x, and "
		    "earlier) and does not belong to the row log in %s: the "
		    "store is not opened\n", dpath, g_xwal_path);
		sx_storage_open_fail(rl);
		return SX_ERROR;
	}
	if (trusted && tail != bt_get_ext(g_xbt, SX_SUP_TAIL)) {
		fprintf(stderr, "sqlxtc: %s: the log ends at %#llx but the clean "
		    "close left it at %#llx: WAL segments are missing, the store "
		    "is damaged and is not opened\n", g_xwal_path,
		    (unsigned long long)tail,
		    (unsigned long long)bt_get_ext(g_xbt, SX_SUP_TAIL));
		sx_storage_open_fail(rl);
		return SX_ERROR;
	}
	/* Open the log (append past whatever is there).  A new store gets
	 * its first segment here, so by the time the page file takes its
	 * first byte the MANIFEST and a segment both exist. */
	memset(&wo, 0, sizeof wo);
	wo.path = g_xwal_path;
	wo.window_ns = 500LL * 1000;       /* 0.5ms group-commit window */
	wo.max_batch = 256;
	wo.append = 1;
	wo.segment_bytes = g_seg_bytes;
	/* The replay above read the log from the flush boundary and checked
	 * it to the end: below it the segments wait for retention, and no
	 * recovery reads them, so the chain check starts there too. */
	wo.check_from = rl_boundary(rl);
	/* A log an older build wrote moves to a version 3 segment only
	 * below, once the page file no longer says "clean": the roll
	 * moves the log's end past the clean close's SX_SUP_TAIL, and a
	 * crash between the two would leave a store this check refuses. */
	wo.defer_upgrade = 1;
	if (wal_open(&wo, &g_xwal) != XTC_OK) {
		sx_storage_open_fail(rl);
		return SX_ERROR;
	}
	/* No snapshot and no STEAL transaction survives a restart, so the
	 * segments below the durable flush boundary are free from here: the
	 * first roll unlinks them (STORAGE_DESIGN 7.4).  Without this they
	 * waited for the session's first flush. */
	wal_set_release(g_xwal, rl_boundary(rl));
	/* The store opens: from here on the page file is written. */
	if (trusted) {
		idxtag = bt_get_ext(g_xbt, SX_SUP_IDX);
		idxgarb = bt_get_ext(g_xbt, SX_SUP_IDX_GARB);
		/* Cleared with the clean flag: a crash from here on must not
		 * trust the indexes. */
		for (i = 0; i < BT_SUPER_EXT; i++)
			bt_set_ext(g_xbt, i, 0);
		bt_set_meta(g_xbt, 0, clock);     /* mark dirty: a crash now rebuilds */
		/* The cleared flag MUST be durable before any change: otherwise
		 * a crash leaves a "clean" base that misses later commits. */
		if (bt_write_super(g_xbt) != XTC_OK || bm_sync(g_xbm) != XTC_OK) {
			sx_storage_open_fail(rl);
			return SX_ERROR;
		}
	} else if (bm_truncate(g_xbm) != XTC_OK ||
	    bt_open(g_xbm, &g_xbt) != XTC_OK) {
		/* A fresh page file: it starts empty. */
		sx_storage_open_fail(rl);
		return SX_ERROR;
	}
	if (wal_upgrade(g_xwal) != XTC_OK) {
		sx_storage_open_fail(rl);
		return SX_ERROR;
	}
	/* The tree becomes an engine store: from here on it holds only the
	 * superseded versions (xstore_rowlog_attach). */
	if (xstore_rowlog_attach(g_xbt, rl, !trusted) != XTC_OK) {
		sx_storage_open_fail(rl);
		return SX_ERROR;
	}
	xstore_set_clock((trusted && clock > rclock ? clock : rclock) + 1);
	xstore_set_wal(g_xwal);
	/* Write-ahead enforcement: before the buffer manager writes a dirty
	 * page it flushes the log through that page's LSN via this hook. */
	bm_set_wal_flush(g_xbm, sx_wal_flush_cb, g_xwal);
	/* A page that fails its checksum fail-stops the log (sx_cksum_cb),
	 * and so does a page write-back that fails (sx_wfail_cb). */
	bm_set_cksum_hook(g_xbm, sx_cksum_cb, g_xwal);
	bm_set_write_fail_hook(g_xbm, sx_wfail_cb, g_xwal);
	/* Secondary indexes are DERIVED data not carried by the WAL body.  A
	 * clean close that left them complete (the trust tag) lets the
	 * trusted base keep them; otherwise every index is rebuilt from the
	 * base rows (on a log rebuild the page file is fresh: nothing to
	 * clear). */
	/* A rebuild runs one index per thread; each pins a descent path of
	 * frames at a time, so a small pool gets one thread. */
	i = xtc_ncpus();
	if (i > 16) i = 16;
	if ((unsigned)i > o.n_frames / 1024u) i = (int)(o.n_frames / 1024u);
	/* rc < 0 fails the open below (after the checksum retry). */
	rc = xstore_index_open(g_xbt, /* RDERR_OK: rc < 0 below */
	    trusted ? idxtag : 0, idxgarb, !trusted, i);
	/* The catalogs come from the row log, so nothing above read the
	 * tree: one descent from the root to the first index leaf checks
	 * the pages every later read goes through first. */
	if (trusted && rc >= 0) {
		uint8_t lead = 0xFE, k[1100];
		uint16_t kl = 0;
		(void)bt_seek_ge(g_xbt, &lead, 1, /* RDERR_OK: cksum below */
		    k, (uint16_t)sizeof k, &kl, NULL, 0, NULL);
	}
	/* A trusted base that failed a page checksum while the open read it
	 * (that descent): drop it and rebuild it from the row log now, rather
	 * than run fail-stopped until the next restart.  The row log is
	 * untouched by a page-file failure. */
	if (trusted && bm_cksum_failures(g_xbm, NULL) > 0) {
		g_cksum_rebuilds++;
		sx_storage_abandon();
		/* Not a loop: this open made the clean flag durably 0 above,
		 * so the next one takes the rebuild path. */
		return sx_storage_open(path, n_frames);
	}
	/* Any other index catalog that cannot be read leaves the
	 * definitions unknown: an index missing from the cache would be
	 * neither maintained nor enforced, so the open fails (the base and
	 * the log are untouched; a retry reads them again). */
	if (rc < 0) {
		sx_storage_abandon();
		return SX_ERROR;
	}
	/* The store opens: only now delete what a flush that died before its
	 * MANIFEST rename left in the WAL directory, so every refusal above
	 * left the directory as it found it. */
	xstore_rowlog_sweep(g_xbt);
	return SX_OK;
}

/*
 * Storage supervision.  The four background storage procs run on one
 * loop; a "storage-watch" proc there holds a monitor on each and acts on
 * a DOWN that arrives while the store runs (any exit then is
 * unexpected: they leave only when sx_storage_quiesce stops them, and
 * it stops the watcher first):
 *   - page provider, trickler: pure background work holding nothing
 *     across passes, so they are restarted, up to SX_SW_RESTARTS times
 *     in SX_SW_PERIOD_NS each; past that the next exit escalates;
 *   - checkpoint, WAL writer: not restarted (one that died mid-flight
 *     cannot be trusted to resume), the exit escalates at once.
 * Escalating calls the sx_storage_on_failure hook (the server drains
 * on it exactly as on SIGTERM and exits non-zero), else logs to stderr.
 * Not xtc_sup: its restart-intensity exhaustion exits with no hook to
 * escalate from, xtc_sup_stop kills children where these need their
 * graceful stop, and the drain runs on the loop it would have to join.
 */
#define SX_SW_RESTARTS  10
#define SX_SW_PERIOD_NS (60LL * 1000 * 1000 * 1000)

static xtc_loop_t  *g_sw_loop;
static xtc_pid_t    g_sw_pid;
static int g_sw_alive, g_sw_stop;

static void
sx_storage_failed(const char *what)
{
	if (g_fail_fn != NULL)
		g_fail_fn(what, g_fail_arg);
	else
		fprintf(stderr, "sqlxtc storage: the %s proc exited while the "
		    "store was running\n", what);
}

/* At-exit hook of the watcher: a watcher that dies while the store runs
 * leaves the storage procs unsupervised, so that escalates too. */
static void
sx_sw_dead(void *arg)
{
	(void)arg;
	xtc_atomic_store_i32(&g_sw_alive, 0, xtc_mo_seq_cst);
	if (!xtc_atomic_load_i32(&g_sw_stop, xtc_mo_seq_cst))
		sx_storage_failed("storage-watch");
}

static void
sx_sw_proc(void *arg)
{
	static const char *const name[4] = { "wal", "checkpoint",
	    "bm-provider", "bm-trickler" };
	xtc_pid_t pid[4], who;
	int64_t win[4] = { 0, 0, 0, 0 }, now;
	int nrs[4] = { 0, 0, 0, 0 }, i;
	uint64_t ref;
	void *m;
	size_t n;

	(void)arg;
	if (xtc_proc_at_exit(sx_sw_dead, NULL) != XTC_OK) {
		xtc_atomic_store_i32(&g_sw_alive, 0, xtc_mo_seq_cst);
		return;                      /* no hook: run unsupervised */
	}
	pid[0] = g_xwal != NULL ? wal_writer_pid(g_xwal) : XTC_PID_NONE;
	pid[1] = xtc_atomic_load_i32(&g_ckpt_alive, xtc_mo_seq_cst) ?
	    g_ckpt_pid :
	    XTC_PID_NONE;
	pid[2] = g_pp_pid;
	pid[3] = g_tr_pid;
	for (i = 0; i < 4; i++)
		if (!xtc_pid_is_none(pid[i]))
			(void)xtc_monitor(pid[i], &ref);   /* dead: DOWN at once */
	while (!xtc_atomic_load_i32(&g_sw_stop, xtc_mo_seq_cst)) {
		if (xtc_recv(&m, &n, -1) != XTC_OK)
			continue;
		if (m == NULL || xtc_down_decode(m, n, &who, NULL) != XTC_OK) {
			xtc_free(m);             /* sx_sw_stop's wake-up */
			continue;
		}
		xtc_free(m);
		if (xtc_atomic_load_i32(&g_sw_stop, xtc_mo_seq_cst))
			break;
		for (i = 0; i < 4 && !xtc_pid_eq(pid[i], who); i++)
			;
		if (i == 4)
			continue;
		pid[i] = XTC_PID_NONE;
		now = xtc_clock_mono();
		if (now - win[i] > SX_SW_PERIOD_NS) {
			win[i] = now;
			nrs[i] = 0;
		}
		if (i >= 2 && nrs[i] < SX_SW_RESTARTS &&
		    (i == 2 ? bm_provider_spawn(g_xbm, g_sw_loop,
		    1LL * 1000 * 1000, &g_pp_pid) : bm_trickler_spawn(g_xbm,
		    g_sw_loop, 5LL * 1000 * 1000, &g_tr_pid)) == XTC_OK) {
			nrs[i]++;
			pid[i] = i == 2 ? g_pp_pid : g_tr_pid;
			(void)xtc_monitor(pid[i], &ref);
			continue;
		}
		sx_storage_failed(name[i]);
	}
}

/* Stop the watcher (first, so nothing restarts during a drain) and, on
 * a proc, wait for it to leave. */
static void
sx_sw_stop(void)
{
	int i;
	xtc_atomic_store_i32(&g_sw_stop, 1, xtc_mo_seq_cst);
	if (!xtc_atomic_load_i32(&g_sw_alive, xtc_mo_seq_cst))
		return;
	(void)xtc_send(g_sw_pid, "q", 1);
	if (xtc_pid_is_none(xtc_self()))
		return;
	for (i = 0;
	     i < 2000 && xtc_atomic_load_i32(&g_sw_alive, xtc_mo_seq_cst); i++)
		(void)xtc_proc_sleep(1LL * 1000 * 1000);
}

/*
 * Start the background storage procs on `loop`: the WAL group-commit
 * writer (one fsync for many commits), the page provider (refills the
 * free/cool list ahead of demand), and the trickler (writes dirty
 * pages out ahead of eviction).  Idempotent; safe to skip if storage
 * is not open.
 */
int
sx_storage_run(xtc_loop_t *loop)
{
	xtc_proc_opts_t so = XTC_PROC_OPTS_INIT;

	if (g_xbt == NULL || g_xrunning || loop == NULL)
		return SX_OK;
	if (g_xwal != NULL)
		(void)wal_writer_spawn(g_xwal, loop, NULL);
	if (g_xwal != NULL) {
		xtc_proc_opts_t co = XTC_PROC_OPTS_INIT;
		xtc_pid_t cp;
		co.name = "checkpoint";
		xtc_atomic_store_i32(&g_ckpt_stop, 0, xtc_mo_seq_cst);
		xtc_atomic_store_i32(&g_ckpt_alive, 1, xtc_mo_seq_cst);
		if (xtc_proc_spawn(loop, sx_ckpt_proc, NULL, &co, &cp) != XTC_OK)
			xtc_atomic_store_i32(&g_ckpt_alive, 0, xtc_mo_seq_cst);
		else
			g_ckpt_pid = cp;
	}
	(void)bm_provider_spawn(g_xbm, loop, 1LL * 1000 * 1000, &g_pp_pid);  /* 1ms */
	(void)bm_trickler_spawn(g_xbm, loop, 5LL * 1000 * 1000, &g_tr_pid);  /* 5ms */
	g_sw_loop = loop;
	xtc_atomic_store_i32(&g_sw_stop, 0, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_sw_alive, 1, xtc_mo_seq_cst);
	so.name = "storage-watch";
	if (xtc_proc_spawn(loop, sx_sw_proc, NULL, &so, &g_sw_pid) != XTC_OK)
		xtc_atomic_store_i32(&g_sw_alive, 0, xtc_mo_seq_cst);
	g_xrunning = 1;
	return SX_OK;
}

/*
 * Checkpoint now: flush dirty pages (memory relief, not durability) and
 * the row log's nursery into a run (see the periodic checkpoint above).
 * Commits may run meanwhile.
 */
int
sx_storage_checkpoint(void)
{
	if (g_xbm == NULL)
		return SX_OK;
	(void)bm_checkpoint(g_xbm);
	if (g_xwal == NULL)
		return SX_OK;
	return sx_flush_once();
}

/*
 * Stop the background storage procs (checkpointer, WAL writer, page
 * provider, trickler) without tearing down the engine, so an executor
 * running them can go idle or be stopped -- after which the caller does
 * sx_storage_close off the loop.  Call from a proc while the loops still
 * run.  Commits already in flight finish (logged, acknowledged and
 * applied) before the writer stops; any later commit waits at the
 * checkpoint gate and is never acknowledged, so the store that
 * sx_storage_close flushes holds every acknowledged commit and no
 * half-applied one.  Idempotent.
 */
void
sx_storage_quiesce(void)
{
	if (!g_xrunning)
		return;
	sx_sw_stop();                      /* first: no restart mid-drain */
	sx_ckpt_stop();
	if (g_xwal != NULL)
		xstore_quiesce_final();        /* closed until the next open */
	if (g_xwal != NULL) wal_writer_stop(g_xwal);
	bm_trickler_stop(g_xbm);
	bm_provider_stop(g_xbm);
	g_xrunning = 0;
}

/*
 * A clean close's nursery flush (STORAGE_DESIGN 7.4).  Every open
 * replays the WAL from the manifest's flush boundary, and walks the
 * boundary's segment from its header (a frame start is found only by
 * walking the frames before it), so the replay costs the nursery's rows
 * plus the WAL bytes from that header to the end.  A clean close keeps
 * both small, but only when they are large: a flush writes a run, and
 * until phase (d) merges runs every lookup and every scan probes each
 * one, so a flush at every close would add a run per restart.  So the
 * close flushes when the next open's replay would be long:
 *   - the nursery holds a sixteenth of its bound (4096 rows or 2 MiB of
 *     records by default): a replay of that is about 10 ms cold, and a
 *     run of fewer rows than that is a run phase (d) would rather not
 *     have, so a close adds at most one run per sixteenth of a nursery
 *     written, never one per restart;
 *   - or the replay would walk SX_CLOSE_WALK bytes of WAL or more.  Then
 *     the close starts a new segment first, so the boundary is at its
 *     start and the next walk reads one checkpoint frame.  4 MiB cold is
 *     about 15 ms of reading and CRC checking, more than the roll costs
 *     (about 10 ms: a segment created, its header and the directory
 *     fsynced).
 * Below both, the nursery stays in the WAL, the open replays it as
 * before, and the replay stays under those bounds.
 *
 * A failed flush keeps the nursery in the WAL, where the open replays it
 * as it does after a crash, so the close stays clean: nothing the open
 * does trusts that the flush ran.  A roll or a flush that fail-stops the
 * log (a segment that cannot be created, a manifest install whose
 * durability is unknown) leaves wal_failed() set, and the caller then
 * does not mark the store clean.
 */
#define SX_CLOSE_WALK (4ull << 20)

static void
sx_close_flush(void)
{
	uint64_t b = rl_boundary(bt_user(g_xbt)), end = wal_end_wa(g_xwal);
	uint64_t walk;
	uint32_t bseg = WAL_WA_SEG(b);
	int due;

	/* The bytes the replay walks: from the boundary segment's header to
	 * the end.  Boundary 0 (no flush yet) replays from segment 1, which
	 * no release has deleted.  A boundary in an older segment than the
	 * end's means a segment that rolled when full: long. */
	if (bseg == 0)
		bseg = 1;
	walk = WAL_WA_SEG(end) != bseg ? SX_CLOSE_WALK :
	    WAL_WA_OFF(end) - WAL_SEG_HDR;
	due = xstore_rowlog_flush_due(g_xbt, g_nursery_rows / 16,
	    g_nursery_bytes / 16) != 0;
	if (!due && walk < SX_CLOSE_WALK)
		return;
	if (walk >= SX_CLOSE_WALK && wal_roll(g_xwal) != XTC_OK)
		return;
	(void)xstore_rowlog_flush(g_xbt);
}

int
sx_storage_close(void)
{
	uint64_t garb = 0, tail = 0;
	int ok = 1;

	if (g_xrunning) {
		sx_sw_stop();
		sx_ckpt_stop();
		if (g_xwal != NULL) wal_writer_stop(g_xwal);
		bm_trickler_stop(g_xbm);
		bm_provider_stop(g_xbm);
		g_xrunning = 0;
	}
	/*
	 * Clean shutdown.  Flush the base durable while the log is still
	 * open (the write-ahead hook reads it), then mark the base clean and
	 * fsync the marker so the next open can trust the page file.  The
	 * marker is written ONLY if every step succeeded: a page that did not
	 * reach the file, a failed sync, or a log that fail-stopped earlier
	 * all leave the flag unset, so the next open discards the page file
	 * and rebuilds its indexes from the row log -- always safe.  The row
	 * log's nursery is flushed into a run first (sx_close_flush), so the
	 * next open's replay is short; the open does not depend on it.
	 */
	if (g_xbt != NULL && g_xbm != NULL) {
		uint64_t rderr = xstore_read_errors();
		if (g_xwal != NULL && wal_failed(g_xwal))
			ok = 0;                    /* do not trust anything after an I/O error */
		/* Reap the queued superseded index entries before the flush, so
		 * the base the next open trusts carries no queued garbage. */
		if (ok)
			garb = xstore_index_close(g_xbt);
		/* Drop the versions no snapshot can reach (autovacuum backs off
		 * when prunes stop paying, so a load leaves several per row):
		 * the closed store's tree keeps none (the current versions are
		 * in the row log). */
		if (ok)
			(void)xstore_gc_close(g_xbt);
		if (ok && g_xwal != NULL) {
			sx_close_flush();
			if (wal_failed(g_xwal))
				ok = 0;            /* the roll or the flush fail-stopped */
		}
		if (ok && bm_checkpoint(g_xbm) != XTC_OK)   /* flush all dirty pages + fsync */
			ok = 0;
		/* A page the close could not read (GC's walk, the reap) may be
		 * one the next open would trust: rebuild the page file instead. */
		if (xstore_read_errors() != rderr)
			ok = 0;
		bm_set_wal_flush(g_xbm, NULL, NULL);   /* drop the hook before closing the log */
	}
	xstore_set_wal(NULL);
	/* Every acknowledged frame is durable and nothing is in flight, so
	 * this is where the log ends on disk (SX_SUP_TAIL). */
	if (g_xwal != NULL)
		tail = wal_end_wa(g_xwal);
	if (g_xwal != NULL) { wal_close(g_xwal); g_xwal = NULL; }
	if (ok && g_xbt != NULL && g_xbm != NULL) {
		/* Written in the same superblock write as the clean flag, so
		 * they are trusted exactly when it is. */
		bt_set_ext(g_xbt, SX_SUP_IDX, xstore_index_trust_tag(g_xbt));
		bt_set_ext(g_xbt, SX_SUP_IDX_GARB, garb);
		bt_set_ext(g_xbt, SX_SUP_TAIL, tail);
		bt_set_meta(g_xbt, 1, xstore_clock());  /* base is consistent up to here */
		if (bt_write_super(g_xbt) != XTC_OK || bm_sync(g_xbm) != XTC_OK)
			ok = 0;                    /* marker may be torn: next open rebuilds */
	}
	if (g_xbt != NULL) { bt_close(g_xbt); g_xbt = NULL; }
	if (g_xbm != NULL) { bm_destroy(g_xbm); g_xbm = NULL; }
	return ok ? SX_OK : SX_ERROR;
}

void
sx_storage_abandon(void)
{
	/* Crash simulation: stop the background procs, then drop all state
	 * WITHOUT a flush or a clean marker.  Dirty pages are lost
	 * (bm_destroy does not flush); the log and the runs stay as they
	 * are on disk.  The next open finds no marker, replays the nursery,
	 * discards the page file and rebuilds the indexes. */
	if (g_xrunning) {
		sx_sw_stop();
		sx_ckpt_stop();
		if (g_xwal != NULL) wal_writer_stop(g_xwal);
		bm_trickler_stop(g_xbm);
		bm_provider_stop(g_xbm);
		g_xrunning = 0;
	}
	xstore_set_wal(NULL);
	if (g_xwal != NULL) { wal_close(g_xwal); g_xwal = NULL; }
	if (g_xbt != NULL) { bt_close(g_xbt); g_xbt = NULL; }
	if (g_xbm != NULL) { bm_destroy(g_xbm); g_xbm = NULL; }
}

struct bt *
sx_storage_bt(void)
{
	return (struct bt *)g_xbt;
}

struct wal *
sx_storage_wal(void)
{
	return (struct wal *)g_xwal;
}

const char *
sx_storage_wal_path(void)
{
	return g_xwal != NULL ? g_xwal_path : NULL;
}

void
sx_storage_bm_stats(struct bm_stats *out)
{
	if (g_xbm != NULL)
		bm_get_stats(g_xbm, out);
	else
		memset(out, 0, sizeof *out);
}

void
sx_storage_wal_counts(uint64_t *commits, uint64_t *fsyncs)
{
	wal_stats_t ws;
	memset(&ws, 0, sizeof ws);
	if (g_xwal != NULL) wal_get_stats(g_xwal, &ws);
	*commits = ws.commits;
	*fsyncs = ws.batches;
}

int
sx_storage_active(void)
{
	return g_xbt != NULL;
}

void
sx_close(sx_db *h)
{
	struct sx_native_db *nd = (struct sx_native_db *)h;
	if (h == NULL) return;
	xstore_unregister_native((struct xsql *)h);   /* frees the ctx too */
	free(nd->errmsg);
	free(nd);
}

#ifdef SQLXTC_HAVE_LIME
/*
 * The bare transaction-control statements, recognized without a parse:
 * BEGIN [DEFERRED|IMMEDIATE|EXCLUSIVE] [TRANSACTION], COMMIT
 * [TRANSACTION], END [TRANSACTION], ROLLBACK [TRANSACTION], in any
 * ASCII case, with leading blanks and trailing blanks / ';' (sx_exec's
 * split drops those anyway).  Blanks are the lexer's: space, tab, CR,
 * LF.  Anything else -- a comment, ROLLBACK TO, a second statement --
 * returns SXN_NONE and takes the full parse.
 */
static enum sx_native_kind
sx_txn_fast(const char *s)
{
	char w[3][12];
	int nw = 0, n;

	for (;;) {
		while (*s == ' ' || *s == '\t' || *s == '\r' || *s == '\n') s++;
		if (*s == '\0' || *s == ';') break;
		if (nw == 3) return SXN_NONE;
		for (n = 0; (*s >= 'A' && *s <= 'Z') || (*s >= 'a' && *s <= 'z'); s++) {
			if (n == 11) return SXN_NONE;
			w[nw][n++] = (char)(*s & ~0x20);
		}
		if (n == 0 || !(*s == '\0' || *s == ';' || *s == ' ' ||
		    *s == '\t' || *s == '\r' || *s == '\n'))
			return SXN_NONE;   /* not a whole keyword */
		w[nw++][n] = '\0';
	}
	for (; *s != '\0'; s++)
		if (!(*s == ';' || *s == ' ' || *s == '\t' || *s == '\r' || *s == '\n'))
			return SXN_NONE;
	if (nw == 0) return SXN_NONE;
	if (strcmp(w[0], "BEGIN") == 0) {
		int mode = nw > 1 && (strcmp(w[1], "DEFERRED") == 0 ||
		    strcmp(w[1], "IMMEDIATE") == 0 || strcmp(w[1], "EXCLUSIVE") == 0);
		if (nw == 1 || (nw == 2 && (mode || strcmp(w[1], "TRANSACTION") == 0)) ||
		    (nw == 3 && mode && strcmp(w[2], "TRANSACTION") == 0))
			return SXN_BEGIN;
		return SXN_NONE;
	}
	if (nw == 2 && strcmp(w[1], "TRANSACTION") != 0) return SXN_NONE;
	if (nw > 2) return SXN_NONE;
	if (strcmp(w[0], "COMMIT") == 0 || strcmp(w[0], "END") == 0) return SXN_COMMIT;
	if (strcmp(w[0], "ROLLBACK") == 0) return SXN_ROLLBACK;
	return SXN_NONE;
}
#endif

int
sx_exec(sx_db *h, const char *sql, char **errmsg)
{
	/* Native multi-statement exec: split the script on top-level ';'
	 * (respecting '...' string and x'...' blob literals), then
	 * prepare/step/finalize each statement through the native driver. */
	const char *p = sql;
	if (errmsg) *errmsg = NULL;
#ifdef SQLXTC_HAVE_LIME
	/* BEGIN / COMMIT / ROLLBACK: run the native kind on a stack statement
	 * (the same sx_step code), with no copy, no prepare and no parse. */
	if (g_native_driver && sql != NULL) {
		struct sx_stmt ts;
		int sc;
		memset(&ts, 0, sizeof ts);
		ts.nkind = sx_txn_fast(sql);
		if (ts.nkind != SXN_NONE) {
			ts.native = 1; ts.db = h; ts.cur = -1;
			sc = sx_step(&ts);
			return sc == SX_DONE ? SX_OK : sc;
		}
	}
#endif
	while (p != NULL && *p != '\0') {
		const char *q = p;
			int in_str = 0;
			char *stmt; size_t n;
			sx_stmt *st = NULL;
			int rc, sc, blank = 1;
			/* Find the end of this statement (next top-level ';'). */
			for (; *q != '\0'; q++) {
				if (in_str) { if (*q == '\'') in_str = 0; continue; }
				if (*q == '\'') { in_str = 1; continue; }
				if (*q == ';') break;
			}
			n = (size_t)(q - p);
			/* Skip a blank/whitespace-only fragment. */
			{ size_t i; for (i = 0; i < n; i++)
				if (p[i] != ' ' && p[i] != '\t' && p[i] != '\n' &&
				    p[i] != '\r') { blank = 0; break; } }
			if (blank) { if (*q == ';') q++; p = q; continue; }
			stmt = (char *)malloc(n + 1);
			if (stmt == NULL) return SX_NOMEM;
			memcpy(stmt, p, n); stmt[n] = '\0';
			rc = sx_prepare(h, stmt, -1, &st, NULL);
			if (rc != SX_OK) { free(stmt); return rc; }
			sc = SX_OK;
			if (st != NULL) {
				(void)sx_column_count(st);   /* run a SELECT/table_info */
				while ((sc = sx_step(st)) == SX_ROW)
					;
				sx_finalize(st);
			}
			free(stmt);
			if (sc != SX_DONE && sc != SX_OK)
				return sc;
			if (*q == ';') q++;
			p = q;
		}
	return SX_OK;
}

#ifdef SQLXTC_HAVE_LIME
/*
 * Classify a single SQL statement for the native driver.  Returns the
 * native kind (SXN_*), or SXN_NONE if the statement is not one the
 * driver handles natively yet (PRAGMA, SAVEPOINT, multi-statement,
 * EXPLAIN, ATTACH, an INDEX/VIEW CREATE, or unparseable) -- the caller
 * then builds a VDBE wrapper.  *tail_more is set when more SQL follows.
 * For CREATE TABLE / DROP TABLE the table name (and, for CREATE, the
 * comma-joined coldefs with the PK column first) are written to the
 * caller's buffers so the AST can be freed here.  *too_deep is set when
 * the parser refused the statement for the depth of an expression.
 */
static enum sx_native_kind
sx_classify(const char *sql, int *tail_more, int *too_deep,
            char *namebuf, size_t namecap, char *colbuf, size_t colcap)
{
	sql_arena_t *ast = NULL;
	sql_stmt_t  *root = NULL;
	const char  *perr = NULL;
	enum sx_native_kind k = SXN_NONE;

	*tail_more = 0;
	*too_deep = 0;
	if (namebuf) namebuf[0] = '\0';
	if (colbuf) colbuf[0] = '\0';
	if (sql_parse_ast(sql, strlen(sql), &ast, &root, &perr) != 0) {
		*too_deep = perr == sql_err_depth;
		if (ast) sql_arena_destroy(ast);
		return SXN_NONE;
	}
	if (root == NULL) { if (ast) sql_arena_destroy(ast); return SXN_NONE; }
	if (root->next != NULL) { *tail_more = 1; sql_arena_destroy(ast); return SXN_NONE; }
	if (root->explain) { sql_arena_destroy(ast); return SXN_NONE; }
	switch (root->kind) {
	case SQL_KIND_SELECT:   k = SXN_SELECT;   break;
	case SQL_KIND_INSERT:
	case SQL_KIND_UPDATE:
	case SQL_KIND_DELETE:   k = SXN_WRITE;    break;
	case SQL_KIND_BEGIN:    k = SXN_BEGIN;    break;
	case SQL_KIND_COMMIT:   k = SXN_COMMIT;   break;
	case SQL_KIND_ROLLBACK:
		/* Bare ROLLBACK -> SXN_ROLLBACK; ROLLBACK TO <name> -> ROLLBACK_TO
		 * with the savepoint name captured. */
		if (root->u.txn != NULL && root->u.txn->name.len > 0 &&
		    (size_t)root->u.txn->name.len < namecap) {
			memcpy(namebuf, root->u.txn->name.p, root->u.txn->name.len);
			namebuf[root->u.txn->name.len] = '\0';
			k = SXN_ROLLBACK_TO;
		} else k = SXN_ROLLBACK;
		break;
	case SQL_KIND_SAVEPOINT:
		if (root->u.txn != NULL && root->u.txn->name.len > 0 &&
		    (size_t)root->u.txn->name.len < namecap) {
			memcpy(namebuf, root->u.txn->name.p, root->u.txn->name.len);
			namebuf[root->u.txn->name.len] = '\0';
			k = SXN_SAVEPOINT;
		} else k = SXN_NONE;
		break;
	case SQL_KIND_RELEASE:
		if (root->u.txn != NULL && root->u.txn->name.len > 0 &&
		    (size_t)root->u.txn->name.len < namecap) {
			memcpy(namebuf, root->u.txn->name.p, root->u.txn->name.len);
			namebuf[root->u.txn->name.len] = '\0';
			k = SXN_RELEASE;
		} else k = SXN_NONE;
		break;
	case SQL_KIND_CREATE: {
		/* Plain CREATE TABLE -> native xstore catalog (no vtab).
		 * CREATE VIEW -> the view registry (name in namebuf, the view's
		 * SELECT text in colbuf).  TABLE AS / INDEX decline.  Coldefs is
		 * "<name> <type>" per column, the INTEGER PRIMARY KEY column first
		 * (it is the rowid).  A table with no single INTEGER PRIMARY KEY
		 * column gets an implicit rowid: a synthetic hidden
		 * "__rowid__ INTEGER" column is prepended as the storage key, and
		 * all declared columns follow as payload (SQLite-equivalent
		 * implicit-rowid table). */
		const sql_create_t *c = root->u.create;
		const sql_coldef_t *col, *pk = NULL;
		size_t co = 0;
		int npk = 0, implicit, has_pkidx = 0;
		int ok;
		/* CREATE [UNIQUE] INDEX name ON table(c1 [ASC|DESC], ...).
		 * namebuf = index name; colbuf = "table\0c1,c2..\0unique\0
		 * descmask\0" (packed). */
		if (c != NULL && c->kind == SX_CR_INDEX && c->name.len > 0 &&
		    (size_t)c->name.len < namecap && c->on_table.len > 0 &&
		    c->index_cols != NULL && c->index_cols->head != NULL) {
			const sql_exprlist_item_t *ic;
			size_t o = 0;
			unsigned dm = 0;
			int ni = 0, w;
			ok = (size_t)c->on_table.len + 2 < colcap;
			if (ok) {
				memcpy(colbuf, c->on_table.p, c->on_table.len);
				o = c->on_table.len; colbuf[o++] = '\0';
			}
			for (ic = c->index_cols->head; ic && ok; ic = ic->next, ni++) {
				const sql_expr_t *ce = ic->expr;
				if (ni >= 16 || ce == NULL || ce->op != SX_E_COLUMN ||
				    ce->nname != 1 || ce->name[0].len == 0) { ok = 0; break; }
				if (ic->sort == 2) dm |= 1u << ni;
				w = snprintf(colbuf + o, colcap - o, "%s%.*s", ni ? "," : "",
				    (int)ce->name[0].len, ce->name[0].p);
				if (w < 0 || o + (size_t)w + 16 >= colcap) { ok = 0; break; }
				o += (size_t)w;
			}
			if (ok) {
				colbuf[o++] = '\0';
				w = snprintf(colbuf + o, colcap - o, "%c%c%u", c->unique ? '1' : '0',
				    '\0', dm);
				memcpy(namebuf, c->name.p, c->name.len);
				namebuf[c->name.len] = '\0';
				k = SXN_CREATE_INDEX;
				break;
			}
			k = SXN_NONE; break;   /* expression index etc.: decline */
		}
		if (c != NULL && c->kind == SX_CR_VIEW && c->select != NULL &&
		    c->name.len > 0 && (size_t)c->name.len < namecap &&
		    c->select->src != NULL) {
			const char *vs = c->select->src;
			size_t vlen = strlen(vs);   /* src runs to end-of-statement */
			while (vlen > 0 && (vs[vlen-1] == ';' || vs[vlen-1] == ' ' ||
			       vs[vlen-1] == '\n' || vs[vlen-1] == '\t')) vlen--;
			if (vlen > 0 && vlen < colcap) {
				memcpy(namebuf, c->name.p, c->name.len);
				namebuf[c->name.len] = '\0';
				memcpy(colbuf, vs, vlen);
				colbuf[vlen] = '\0';
				k = SXN_CREATE_VIEW;
				break;
			}
			k = SXN_NONE; break;
		}
		ok = (c != NULL && c->cols != NULL && c->select == NULL &&
		      c->name.len > 0 && (size_t)c->name.len < namecap);
		if (ok) {
			const sql_coldef_t *pkcons = NULL;
			memcpy(namebuf, c->name.p, c->name.len);
			namebuf[c->name.len] = '\0';
			for (col = c->cols; col; col = col->next) {
				if (col->cons == SX_CONS_PRIMARY) { npk++; pkcons = col; }
				else if (col->cons == SX_CONS_NONE && col->primary) { npk++; pk = col; }
			}
			if (npk > 1) ok = 0;     /* two PRIMARY KEY clauses: an error */
			/* PRIMARY KEY(x) over one column is the same as x PRIMARY KEY. */
			if (ok && pkcons != NULL && pkcons->cons_cols != NULL &&
			    pkcons->cons_cols->n == 1) {
				const sql_expr_t *pe = pkcons->cons_cols->head->expr;
				for (col = c->cols; col; col = col->next)
					if (col->cons == SX_CONS_NONE && pe != NULL &&
					    col->name.len == pe->name[0].len &&
					    memcmp(col->name.p, pe->name[0].p, col->name.len) == 0)
						pk = col;
			}
			/* SQLite: only a PK on one column declared exactly INTEGER is
			 * the rowid; any other PRIMARY KEY is a UNIQUE autoindex over
			 * an implicit rowid. */
			if (pk != NULL && !(pk->type.len == 7 &&
			    strncasecmp(pk->type.p, "INTEGER", 7) == 0))
				pk = NULL;
			if (pk == NULL && npk == 1) has_pkidx = 1;
		}
		implicit = ok && (pk == NULL);
		if (ok && implicit) {
			/* synthetic hidden rowid as storage-column 0 */
			int w = snprintf(colbuf, colcap, "__rowid__ INTEGER");
			if (w < 0 || (size_t)w >= colcap) ok = 0;
			else co = (size_t)w;
		}
		if (ok) {
			int phase, phases = implicit ? 1 : 2;
			/* explicit PK: PK column first (phase 0), then the rest.
			 * implicit: a single pass over all declared columns. */
			for (phase = 0; phase < phases && ok; phase++)
				for (col = c->cols; col && ok; col = col->next) {
					int w, is_pk = (!implicit && col == pk);
					if (col->cons != SX_CONS_NONE) continue;
					if (!implicit && (phase == 0 ? !is_pk : is_pk)) continue;
					/* The catalog's "name type,..." form cannot hold a
					 * name with a space or comma (a quoted "b c"). */
					if (col->name.len == 0 || memchr(col->name.p, ' ', col->name.len) ||
					    memchr(col->name.p, ',', col->name.len)) { ok = 0; break; }
					if (col->type.len > 0)
						w = snprintf(colbuf + co, colcap - co, "%s%.*s %.*s",
						    co ? "," : "", (int)col->name.len, col->name.p,
						    (int)col->type.len, col->type.p);
					else
						w = snprintf(colbuf + co, colcap - co, "%s%.*s",
						    co ? "," : "", (int)col->name.len, col->name.p);
					if (w < 0 || (size_t)(co + (size_t)w) >= colcap) { ok = 0; break; }
					co += (size_t)w;
				}
		}
		/* Constraint autoindexes, after the coldefs and a NUL:
		 * "p:c1,c2;u:c3;" -- one per non-rowid PRIMARY KEY / UNIQUE, in
		 * order of appearance (SQLite numbers sqlite_autoindex_<t>_<n>
		 * the same way). */
		if (ok) {
			size_t so = co + 1;
			if (so + 1 >= colcap) ok = 0;
			else colbuf[co] = '\0';
			for (col = c->cols; col && ok; col = col->next) {
				const sql_exprlist_item_t *ci;
				int w, isp, first = 1;
				isp = (col->cons == SX_CONS_PRIMARY ||
				    (col->cons == SX_CONS_NONE && col->primary));
				if (isp && !has_pkidx) continue;   /* the rowid alias */
				if (!isp && !(col->cons == SX_CONS_UNIQUE ||
				    (col->cons == SX_CONS_NONE && col->unique)))
					continue;
				w = snprintf(colbuf + so, colcap - so, "%c:", isp ? 'p' : 'u');
				if (w < 0 || so + (size_t)w >= colcap) { ok = 0; break; }
				so += (size_t)w;
				if (col->cons == SX_CONS_NONE) {
					w = snprintf(colbuf + so, colcap - so, "%.*s",
					    (int)col->name.len, col->name.p);
					if (w < 0 || so + (size_t)w >= colcap) { ok = 0; break; }
					so += (size_t)w;
				} else {
					for (ci = col->cons_cols ? col->cons_cols->head : NULL;
					    ci; ci = ci->next) {
						const sql_expr_t *ce = ci->expr;
						if (ce == NULL || ce->nname != 1) { ok = 0; break; }
						w = snprintf(colbuf + so, colcap - so, "%s%.*s",
						    first ? "" : ",", (int)ce->name[0].len, ce->name[0].p);
						if (w < 0 || so + (size_t)w >= colcap) { ok = 0; break; }
						so += (size_t)w;
						first = 0;
					}
				}
				if (ok && so + 2 < colcap) { colbuf[so++] = ';'; colbuf[so] = '\0'; }
				else ok = 0;
			}
			if (ok && so == co + 1) colbuf[so] = '\0';
		}
		k = ok ? SXN_CREATE : SXN_NONE;
		break;
	}
	case SQL_KIND_DROP: {
		const sql_drop_t *d = root->u.drop;
		if (d != NULL && d->kind == SX_DR_TABLE &&
		    d->name.len > 0 && (size_t)d->name.len < namecap) {
			memcpy(namebuf, d->name.p, d->name.len);
			namebuf[d->name.len] = '\0';
			k = SXN_DROP;
		} else if (d != NULL && d->kind == SX_DR_VIEW &&
		           d->name.len > 0 && (size_t)d->name.len < namecap) {
			memcpy(namebuf, d->name.p, d->name.len);
			namebuf[d->name.len] = '\0';
			k = SXN_DROP_VIEW;
		} else if (d != NULL && d->kind == SX_DR_INDEX &&
		           d->name.len > 0 && (size_t)d->name.len < namecap) {
			memcpy(namebuf, d->name.p, d->name.len);
			namebuf[d->name.len] = '\0';
			k = SXN_DROP_INDEX;
		} else k = SXN_NONE;
		break;
	}
	case SQL_KIND_ALTER: {
		/* ALTER TABLE old RENAME TO new: old in create->name, new in
		 * create->on_table.  Old -> namebuf, new -> colbuf. */
		const sql_create_t *c = root->u.create;
		if (c != NULL && c->name.len > 0 && (size_t)c->name.len < namecap &&
		    c->on_table.len > 0 && (size_t)c->on_table.len < colcap) {
			memcpy(namebuf, c->name.p, c->name.len);
			namebuf[c->name.len] = '\0';
			memcpy(colbuf, c->on_table.p, c->on_table.len);
			colbuf[c->on_table.len] = '\0';
			k = SXN_ALTER;
		} else k = SXN_NONE;
		break;
	}
	case SQL_KIND_PRAGMA: {
		/* A PRAGMA that SETS a value (journal_mode=WAL, synchronous=...,
		 * busy_timeout=...) is a no-op for the native engine -- it has no
		 * SQLite journal/cache to configure -- so classify it native and
		 * return no rows.  table_info(<t>) is served natively from the
		 * xstore catalog (its table name is captured into namebuf).  Any
		 * other bare read PRAGMA declines. */
		const sql_pragma_t *p = root->u.pragma;
		if (p != NULL && p->name.len == 10 &&
		    strncasecmp(p->name.p, "table_info", 10) == 0 &&
		    p->value != NULL) {
			const sql_expr_t *v = p->value;
			const char *tp = NULL; size_t tl = 0;
			if (v->op == SX_E_COLUMN && v->nname >= 1) {
				tp = v->name[0].p; tl = v->name[0].len;
			} else if (v->op == SX_E_STRING) {
				tp = v->lit.p; tl = v->lit.len;
			}
			if (tp != NULL && tl > 0 && tl < namecap) {
				memcpy(namebuf, tp, tl);
				namebuf[tl] = '\0';
				k = SXN_PRAGMA_TABLE_INFO;
			} else k = SXN_NONE;
		} else if (p != NULL && p->value != NULL) {
			k = SXN_PRAGMA_NOP;
		} else k = SXN_NONE;
		break;
	}
	default:                k = SXN_NONE;     break;   /* other */
	}
	sql_arena_destroy(ast);
	return k;
}
#endif /* SQLXTC_HAVE_LIME */

#ifdef SQLXTC_HAVE_LIME
/* Case-insensitive match of the next word in *pp against `w`; on a
 * match advance *pp past it (and following whitespace) and return 1. */
static int
sx_word(const char **pp, const char *w)
{
	const char *p = *pp;
	size_t n = strlen(w);
	if (strncasecmp(p, w, n) != 0) return 0;
	if (isalnum((unsigned char)p[n]) || p[n] == '_') return 0;
	p += n;
	while (isspace((unsigned char)*p)) p++;
	*pp = p;
	return 1;
}

/*
 * Isolation-level statements, recognized here rather than in the Lime
 * grammar (so the committed generated parser is unchanged):
 *   SET TRANSACTION ISOLATION LEVEL <lvl>              -> txn level
 *   SET SESSION CHARACTERISTICS AS TRANSACTION
 *       ISOLATION LEVEL <lvl>                          -> session level
 *   BEGIN [TRANSACTION] ISOLATION LEVEL <lvl>          -> BEGIN + txn level
 *   START TRANSACTION ISOLATION LEVEL <lvl>            -> BEGIN + txn level
 * <lvl> is SERIALIZABLE | REPEATABLE READ | READ COMMITTED |
 * READ UNCOMMITTED | SNAPSHOT.  Returns the kind (SXN_SET_ISO or
 * SXN_BEGIN) with the canonical level in lvl and *session set, or
 * SXN_NONE if the text is not one of these.
 */
static enum sx_native_kind
sx_classify_iso(const char *sql, char *lvl, size_t cap, int *session)
{
	const char *p = sql, *names[] = { "serializable", "repeatable read",
	    "read committed", "read uncommitted", "snapshot" };
	enum sx_native_kind k;
	size_t i;

	*session = 0;
	while (isspace((unsigned char)*p)) p++;
	if (sx_word(&p, "BEGIN")) {
		(void)sx_word(&p, "TRANSACTION");
		k = SXN_BEGIN;
	} else if (sx_word(&p, "START")) {      /* START TRANSACTION ISOLATION ... */
		if (!sx_word(&p, "TRANSACTION")) return SXN_NONE;
		k = SXN_BEGIN;
	} else if (sx_word(&p, "SET")) {
		if (sx_word(&p, "SESSION")) {
			if (!sx_word(&p, "CHARACTERISTICS") || !sx_word(&p, "AS"))
				return SXN_NONE;
			*session = 1;
		}
		if (!sx_word(&p, "TRANSACTION")) return SXN_NONE;
		k = SXN_SET_ISO;
	} else
		return SXN_NONE;
	if (!sx_word(&p, "ISOLATION") || !sx_word(&p, "LEVEL")) return SXN_NONE;
	for (i = 0; i < sizeof names / sizeof names[0]; i++) {
		const char *q = p, *w = names[i], *sp = strchr(w, ' ');
		char first[16];
		if (sp != NULL) {
			snprintf(first, sizeof first, "%.*s", (int)(sp - w), w);
			if (!sx_word(&q, first) || !sx_word(&q, sp + 1)) continue;
		} else if (!sx_word(&q, w))
			continue;
		while (*q == ';' || isspace((unsigned char)*q)) q++;
		if (*q != '\0') return SXN_NONE;
		snprintf(lvl, cap, "%s", w);
		return k;
	}
	return SXN_NONE;
}
#endif

int
sx_prepare(sx_db *h, const char *sql, int n_bytes, sx_stmt **out,
           const char **tail)
{
	struct sx_stmt *st;
	int too_deep = 0;

	*out = NULL;
#ifdef SQLXTC_HAVE_LIME
	/*
	 * Native-driver path: when enabled, classify the statement.  A kind
	 * the driver handles natively (SELECT / DML / BEGIN / COMMIT /
	 * ROLLBACK, single-statement) becomes a native sx_stmt with NO VDBE
	 * prepare.  Anything else (DDL, PRAGMA, SAVEPOINT, multi-statement,
	 * unparseable) declines to the VDBE wrapper below -- during the
	 * transition the VDBE still covers what the driver does not.  (When
	 * the driver is complete this decline becomes an error instead.)
	 */
	if (g_native_driver && (n_bytes < 0 || (size_t)n_bytes == strlen(sql))) {
		int more = 0, session = 0;
		char nm[128], cols[1024];
		enum sx_native_kind k = sx_classify_iso(sql, nm, sizeof nm, &session);
		if (k == SXN_NONE)
			k = sx_classify(sql, &more, &too_deep, nm, sizeof nm,
			    cols, sizeof cols);
		else
			cols[0] = session ? 's' : 't';    /* level scope */
		if (k != SXN_NONE) {
			st = (struct sx_stmt *)calloc(1, sizeof *st);
			if (st == NULL) return SX_NOMEM;
			st->native = 1;
			st->db = h;
			st->nkind = k;
			st->cur = -1;
			st->sql = strdup(sql);
			if (st->sql == NULL) { free(st); return SX_NOMEM; }
			if (k == SXN_CREATE || k == SXN_DROP) {
				st->ddl_name = strdup(nm);
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
				if (k == SXN_CREATE) {
					/* "coldefs\0p:c1,c2;u:c3;\0": copy both parts. */
					size_t cl = strlen(cols);
					size_t xl = strlen(cols + cl + 1);
					st->ddl_cols = (char *)malloc(cl + xl + 2);
					if (st->ddl_cols == NULL) {
						free(st->ddl_name); free(st->sql); free(st); return SX_NOMEM; }
					memcpy(st->ddl_cols, cols, cl + xl + 2);
				}
			} else if (k == SXN_CREATE_VIEW) {
				st->ddl_name = strdup(nm);
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
				st->ddl_cols = strdup(cols);   /* the view's SELECT text */
				if (st->ddl_cols == NULL) {
					free(st->ddl_name); free(st->sql); free(st); return SX_NOMEM; }
			} else if (k == SXN_ALTER) {
				st->ddl_name = strdup(nm);     /* old table name */
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
				st->ddl_cols = strdup(cols);   /* new table name */
				if (st->ddl_cols == NULL) {
					free(st->ddl_name); free(st->sql); free(st); return SX_NOMEM; }
			} else if (k == SXN_CREATE_INDEX) {
				st->ddl_name = strdup(nm);     /* index name */
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
				/* cols is "table\0c1,c2\0u\0descmask\0"; strdup stops at
				 * the first NUL, so copy the whole packed buffer. */
				{
					size_t tl = strlen(cols);
					size_t cl = strlen(cols + tl + 1);
					size_t ul = strlen(cols + tl + cl + 2);
					size_t dl = strlen(cols + tl + cl + ul + 3);
					size_t total = tl + cl + ul + dl + 4;
					st->ddl_cols = (char *)malloc(total);
					if (st->ddl_cols == NULL) {
						free(st->ddl_name); free(st->sql); free(st); return SX_NOMEM; }
					memcpy(st->ddl_cols, cols, total);
				}
			} else if (k == SXN_SET_ISO || (k == SXN_BEGIN && nm[0] != '\0')) {
				st->ddl_name = strdup(nm);     /* the isolation level */
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
				st->splevel = (cols[0] == 's');   /* 1 = session scope */
			} else if (k == SXN_DROP_INDEX) {
				st->ddl_name = strdup(nm);     /* index name to drop */
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
			} else if (k == SXN_DROP_VIEW || k == SXN_PRAGMA_TABLE_INFO) {
				st->ddl_name = strdup(nm);   /* view to drop / table to introspect */
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
			} else if (k == SXN_SAVEPOINT || k == SXN_RELEASE ||
			           k == SXN_ROLLBACK_TO) {
				st->ddl_name = strdup(nm);   /* the savepoint name */
				if (st->ddl_name == NULL) { free(st->sql); free(st); return SX_NOMEM; }
			}
			if (tail) *tail = sql + strlen(sql);   /* single statement */
			*out = st;
			return SX_OK;
		}
		/* SXN_NONE: fall through to the hard-error path below. */
	}
	/*
	 * A fully native connection has no SQLite object: an unrecognized
	 * statement is a hard error (no VDBE fallback).
	 */
	{
		struct sx_native_db *nd = (struct sx_native_db *)h;
		free(nd->errmsg);
		nd->errmsg = strdup(too_deep ? sql_err_depth :
		    "unsupported SQL (native engine)");
		return SX_ERROR;
	}
#else
	(void)h; (void)sql; (void)n_bytes; (void)tail; (void)st; (void)too_deep;
	return SX_ERROR;
#endif
}

/* Run a native SELECT through vexec into st->vres, once (idempotent).
 * Returns 1 on success (vres ready), 0 on error.  Called from sx_step
 * on the first step AND from sx_column_count / sx_column_name, since the
 * caller (exec_stmt) reads the column count BEFORE the first step. */
#ifdef SQLXTC_HAVE_LIME
static void nat_clear_err(sx_db *db);

static int
nat_select_run(struct sx_stmt *st)
{
	char *verr = NULL;
	uint64_t ck0;
	int rc;
	if (st->ran) return st->vres != NULL;
	xstore_read_err_clear((struct xsql *)st->db);
	nat_clear_err(st->db);
	if (nat_aborted(st->db)) return 0;   /* sx_step reports it */
	ck0 = g_xbm != NULL ? bm_cksum_failures(g_xbm, NULL) : 0;
	if (st->nkind == SXN_PRAGMA_TABLE_INFO) {
		rc = vx_pragma_table_info((struct xsql *)st->db, st->ddl_name, &st->vres);
		st->ran = 1;
		return (rc == 1 && st->vres != NULL);
	}
	if (st->pcache == NULL) st->pcache = vx_pcache_new(st->sql);
	/* One pinned snapshot for the whole SELECT (the result is
	 * materialized here): without it an autocommit SELECT read each row
	 * at the then-latest clock, unpinned, so GC could reclaim the version
	 * it was about to read. */
	(void)xtc_mask_enter();      /* also reached from sx_column_*: see sx_step */
	xstore_stmt_begin((struct xsql *)st->db);
	if (st->pcache != NULL)
		rc = vx_pcache_run(st->pcache, (struct xsql *)st->db,
		    st->nbind ? st->binds : NULL, st->nbind, &st->vres, &verr);
	else
		rc = vx_run_p((struct xsql *)st->db, st->sql,
		    st->nbind ? st->binds : NULL, st->nbind, 1, &st->vres, &verr);
	xstore_stmt_end((struct xsql *)st->db);
	st->ran = 1;
	(void)xtc_mask_leave();
	if (verr) free(verr);
	/* A page failed its checksum during the run: the scan stopped there
	 * or skipped it, so the result may be missing rows.  Never return
	 * it (nat_set_run_error names the page). */
	if (g_xbm != NULL && bm_cksum_failures(g_xbm, NULL) != ck0 &&
	    st->vres != NULL) {
		vx_result_free(st->vres);
		st->vres = NULL;
	}
	/* A read that failed anywhere in the run (a correlated subquery's
	 * inner run, which cannot fail its outer expression, leaves only
	 * this): the result may be missing rows.  nat_set_run_error reports
	 * it. */
	if (xstore_read_err((struct xsql *)st->db)[0] != '\0' &&
	    st->vres != NULL) {
		vx_result_free(st->vres);
		st->vres = NULL;
	}
	return (rc == 1 && st->vres != NULL);
}

/* The native engine has no VDBE fallback: a runtime decline is a hard
 * error (nat_set_run_error reports it). */
#endif /* SQLXTC_HAVE_LIME */

#ifdef SQLXTC_HAVE_LIME
/* Set a descriptive error on a native connection when the native engine
 * declines a statement at run time.  For a SELECT/DML over a table that
 * is not in the catalog, produce SQLite's "no such table: NAME"; for
 * any other decline, a generic "unsupported SQL".  This keeps the error
 * surface compatible with SQLite for the common case (a typo'd table).
 */
/* Message for a write that the log refused (see wal_commit fail-stop). */
#define SX_MSG_WAL_IO "I/O error: a write-ahead log write or fsync failed, " \
	"or the row log could not be flushed; the transaction was not " \
	"committed and the database is read-only until restart"
/* Message for any statement once a tree write after a durable commit
 * failed (xstore_tree_lost): the commit stands, the store is read-only
 * until restart, and reads that need a superseded version fail. */
#define SX_MSG_TREE_LOST "I/O error: a committed change could not be " \
	"written to the page file; the change is committed (a restart " \
	"recovers it) and the database is read-only until restart"
/* The message of a fail-stopped store: the tree write's, else the log's. */
#define SX_MSG_FAILSTOP() \
	(xstore_tree_lost() ? SX_MSG_TREE_LOST : SX_MSG_WAL_IO)
#define SX_MSG_STOPPED "cannot change the schema: the storage engine " \
	"is shutting down"
#define SX_MSG_SERIALIZE "could not serialize access due to concurrent " \
	"update; transaction rolled back"
#define SX_MSG_ABORTED "current transaction is aborted, commands ignored " \
	"until end of transaction block"
/* A write statement discarded because its connection's proc has a kill
 * pending (xstore_write_txn, xstore_stmt_implicit_end).  The proc dies
 * when sx_step returns, so only an embedder that reads sx_errmsg inside
 * the mask sees it. */
#define SX_MSG_CANCELLED "statement cancelled: the connection was killed"

/* A page failed its checksum (sx_cksum_cb): the error a statement gets,
 * naming the page.  Every later write is refused (the log is
 * fail-stopped).  A page of the page file is repaired by the restart,
 * which discards the page file and rebuilds the indexes from the row
 * log.  A page of a run file is not: the run holds the only copy of its
 * rows, so the message names the file and says to restore it. */
static const char *
sx_cksum_msg(char *buf, size_t cap)
{
	bm_pid_t pid = 0;
	uint64_t run;
	if (g_xbm == NULL || bm_cksum_failures(g_xbm, &pid) == 0)
		return NULL;
	if (BM_PID_FILE(pid) == 0) {
		snprintf(buf, cap, "page checksum mismatch at pid %llu: the page "
		    "file is damaged; the database is read-only until restart, "
		    "which rebuilds it from the log", (unsigned long long)pid);
		return buf;
	}
	run = g_xbt != NULL ? rl_run_of_file(bt_user(g_xbt), BM_PID_FILE(pid))
	    : 0;
	snprintf(buf, cap, "page checksum mismatch at page %llu of %s/rl-%llu"
	    ".run: the row log is damaged; the database is read-only until "
	    "restart, and a restart does not repair it: restore that file "
	    "from a backup", (unsigned long long)BM_PID_PAGE(pid), g_xwal_path,
	    (unsigned long long)run);
	return buf;
}

static int
nat_set_err(sx_db *db, const char *msg, int rc)
{
	struct sx_native_db *nd;
	if (!sx_is_native_db(db)) return rc;
	nd = (struct sx_native_db *)db;
	free(nd->errmsg);
	nd->errmsg = strdup(msg);
	return rc;
}

/* Forget the connection's last error message: a statement starts with
 * none, so a failure that sets no message cannot show an earlier one. */
static void
nat_clear_err(sx_db *db)
{
	struct sx_native_db *nd;
	if (!sx_is_native_db(db)) return;
	nd = (struct sx_native_db *)db;
	free(nd->errmsg);
	nd->errmsg = NULL;
}

static int
nat_set_run_error(struct sx_stmt *st)
{
	struct sx_native_db *nd;
	char buf[1400];
	const char *tab = NULL;
	if (!sx_is_native_db(st->db)) return SX_ERROR;
	if ((tab = sx_cksum_msg(buf, sizeof buf)) != NULL)
		return nat_set_err(st->db, tab, SX_ERROR);
	if (xstore_wal_failed())
		return nat_set_err(st->db, SX_MSG_FAILSTOP(), SX_ERROR);
	if (xstore_read_err((struct xsql *)st->db)[0] != '\0')
		return nat_set_err(st->db,
		    xstore_read_err((struct xsql *)st->db), SX_ERROR);
	if (xtc_cancel_requested())
		return nat_set_err(st->db, SX_MSG_CANCELLED, SX_ERROR);
	nd = (struct sx_native_db *)st->db;
	free(nd->errmsg);
	/* A first unresolved base table name -> "no such table: NAME". */
	tab = vx_unknown_table((struct xsql *)st->db, st->sql);
	if (tab != NULL) {
		snprintf(buf, sizeof buf, "no such table: %s", tab);
		nd->errmsg = strdup(buf);
	} else {
		nd->errmsg = strdup("unsupported SQL (native engine)");
	}
	return SX_ERROR;
}
#endif

#ifdef SQLXTC_HAVE_LIME
/* CREATE INDEX (or a constraint autoindex): `csv` is the comma-joined
 * column list.  A UNIQUE index over duplicate rows fails with SQLite's
 * message. */
static int
nat_create_index(struct sx_stmt *st, const char *name, const char *table,
    const char *csv, int unique, uint32_t descmask, int kind)
{
	char buf[1100], *p, *cols[16];
	int n = 0, rc;
	if (strlen(csv) >= sizeof buf) return SX_ERROR;
	snprintf(buf, sizeof buf, "%s", csv);
	for (p = buf; *p && n < 16; ) {
		cols[n++] = p;
		while (*p && *p != ',') p++;
		if (*p == ',') *p++ = '\0';
	}
	rc = xstore_create_index_ex(st->db, name, table, (const char *const *)cols,
	    n, descmask, unique, kind);
	if (rc == 1) return SX_DONE;
	if (rc < -1) {
		char m[256];
		snprintf(m, sizeof m, "index error: cannot build index %s on %s: %s",
		    name, table, xtc_strerror(rc));
		return nat_set_err(st->db, m, SX_ERROR);
	}
	if (rc < 0) {
		char m[400];
		size_t off;
		int i;
		off = (size_t)snprintf(m, sizeof m, "UNIQUE constraint failed: ");
		for (i = 0; i < n && off < sizeof m; i++)
			off += (size_t)snprintf(m + off, sizeof m - off, "%s%s.%s",
			    i ? ", " : "", table, cols[i]);
		return nat_set_err(st->db, m, SX_CONSTRAINT);
	}
	return SX_ERROR;
}

/* Build the UNIQUE autoindexes CREATE TABLE declares, one per non-rowid
 * PRIMARY KEY / UNIQUE constraint ("p:c1,c2;u:c3;" after the coldefs),
 * named sqlite_autoindex_<t>_<n> as SQLite does.  Returns SX_DONE, or
 * the first failure. */
static int
nat_create_autoindexes(struct sx_stmt *st)
{
	const char *ix = st->ddl_cols + strlen(st->ddl_cols) + 1;
	char name[128], csv[1100];
	int n = 0, rc;
	while (*ix) {
		char kind = ix[0];
		const char *e = strchr(ix, ';');
		size_t cl;
		if (e == NULL || ix[1] != ':') return SX_ERROR;
		cl = (size_t)(e - (ix + 2));
		if (cl >= sizeof csv) return SX_ERROR;
		memcpy(csv, ix + 2, cl);
		csv[cl] = '\0';
		snprintf(name, sizeof name, "sqlite_autoindex_%s_%d", st->ddl_name, ++n);
		rc = nat_create_index(st, name, st->ddl_name, csv, 1, 0, kind);
		if (rc != SX_DONE) return rc;
		ix = e + 1;
	}
	return SX_DONE;
}

/* CREATE TABLE: the table, then its autoindexes.  If an autoindex
 * cannot be built, a table this statement created is dropped again; an
 * existing table (IF NOT EXISTS) is left as it was.  An autoindex that
 * failed its build stays defined and refuses writes (xstore.c), so a
 * table the drop could not remove still enforces its constraint: the
 * message says so, and the next open rebuilds the index. */
static int
nat_create_table(struct sx_stmt *st)
{
	char m[400];
	int created = 0, rc;
	if (xstore_create_table(st->db, st->ddl_name, st->ddl_cols,
	    &created) == 0)
		return SX_ERROR;
	rc = nat_create_autoindexes(st);
	if (rc == SX_DONE || !created)
		return rc;
	if (xstore_drop_table(st->db, st->ddl_name) == 0)
		return rc;
	snprintf(m, sizeof m, "%s; table %s was created but could not be "
	    "dropped again: it refuses writes until a restart rebuilds its "
	    "index", sx_errmsg(st->db), st->ddl_name);
	return nat_set_err(st->db, m, SX_ERROR);
}

/* One DDL statement (CREATE / DROP TABLE, ALTER TABLE RENAME, CREATE /
 * DROP INDEX), run under the DDL lock (xstore_ddl_lock) by sx_step. */
static int
nat_ddl(struct sx_stmt *st)
{
	char m[96];
	int dr;
	switch (st->nkind) {
	case SXN_CREATE:
		return nat_create_table(st);
	case SXN_DROP:
		return xstore_drop_table(st->db, st->ddl_name) == 0
		    ? SX_DONE : SX_ERROR;
	case SXN_ALTER:
		return xstore_rename_table(st->db, st->ddl_name, st->ddl_cols) == 0
		    ? SX_DONE : SX_ERROR;
	case SXN_CREATE_INDEX: {
		/* ddl_cols packs "table\0c1,c2\0unique\0descmask". */
		const char *table = st->ddl_cols;
		const char *cl = table + strlen(table) + 1;
		const char *uq = cl + strlen(cl) + 1;
		const char *dm = uq + strlen(uq) + 1;
		return nat_create_index(st, st->ddl_name, table, cl, uq[0] == '1',
		    (uint32_t)strtoul(dm, NULL, 10), 'i');
	}
	case SXN_DROP_INDEX:
		/* Idempotent: dropping an unknown index is not an error. */
		dr = xstore_drop_index(st->db, st->ddl_name);
		if (dr < -1) {
			snprintf(m, sizeof m, "cannot read the catalog: %s",
			    xtc_strerror(dr));
			return nat_set_err(st->db, m, SX_ERROR);
		}
		if (dr < 0)
			return nat_set_err(st->db, "index associated with UNIQUE or "
			    "PRIMARY KEY constraint cannot be dropped", SX_ERROR);
		return SX_DONE;
	default:
		return SX_ERROR;
	}
}
#endif

static int sx_step_body(sx_stmt *st);

/*
 * A statement is the unit of kill delivery.  Its B-tree work holds page
 * latches, pins, cursors and the tree's SMO lock across yields (lock
 * coupling, the eviction wait, a stale-descent retry, a log ack), and a
 * kill delivered at one of those points would unwind the fiber with
 * them held: nothing releases a latch for a dead proc, so the next
 * writer of that page waits forever (test_wal_kill_engine: a killed
 * connection leaked a shared latch on an internal node, a splitter
 * holding the SMO lock waited on it, and every commit behind it).  So a
 * step runs with cancellation masked and a kill raised meanwhile is
 * delivered when it returns -- kill latency is one statement.  A write
 * statement with a kill pending writes nothing: its rows are discarded
 * whether it changes one row or many (xstore_write_txn,
 * xstore_stmt_implicit_end), and it fails with SX_MSG_CANCELLED.  So
 * that a long statement does not hold the kill for its whole run, the
 * row loops poll for it (xtc_cancel_requested, every 256 rows a scan
 * reads and every 1024 a join tries: xs_cur_step, xs_iscan_next1,
 * join_emit_row) and end the statement with that error.  Off a proc
 * these calls are no-ops.
 */
int
sx_step(sx_stmt *st)
{
	int rc;
	(void)xtc_mask_enter();
	rc = sx_step_body(st);
	/* A statement done outside a transaction may have committed. */
	if (rc == SX_DONE && st->native && !xstore_in_txn(st->db))
		sx_nursery_check();
	(void)xtc_mask_leave();      /* may not return: a latched kill */
	return rc;
}

static int
sx_step_body(sx_stmt *st)
{
	if (st == NULL) return SX_MISUSE;
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if (nat_aborted(st->db)) {
			struct sx_native_db *nd = (struct sx_native_db *)st->db;
			if (st->nkind == SXN_ROLLBACK) {
				nd->aborted = 0;   /* already rolled back */
				return SX_DONE;
			}
			if (st->nkind == SXN_COMMIT) {
				nd->aborted = 0;
				return nat_set_err(st->db, SX_MSG_SERIALIZE, SX_BUSY);
			}
			return nat_set_err(st->db, SX_MSG_ABORTED, SX_ERROR);
		}
		if (st->nkind == SXN_SELECT || st->nkind == SXN_PRAGMA_TABLE_INFO) {
			/* First step: run the SELECT (or native PRAGMA table_info)
			 * through vexec into vres; a decline is a hard error. */
			if (!st->ran && !nat_select_run(st))
				return nat_set_run_error(st);
			if (st->vres == NULL)
				return nat_set_run_error(st);
			st->cur++;
			return (st->cur < vx_result_nrow(st->vres)) ? SX_ROW
			                                             : SX_DONE;
		}
		if (st->ran) return SX_DONE;   /* one-shot kinds */
		st->ran = 1;
		xstore_read_err_clear((struct xsql *)st->db);
		nat_clear_err(st->db);
		switch (st->nkind) {
		case SXN_WRITE: {
			int64_t nch = 0;
			int rc, mark, rd, restarts = 0;
			char *verr = NULL;
			const char *w = st->sql;
			uint64_t ck0 = g_xbm != NULL ?
			    bm_cksum_failures(g_xbm, NULL) : 0;
			while (isspace((unsigned char)*w)) w++;
			/* UPDATE/DELETE compute rows from a read: give the statement
			 * one snapshot and a write-write check against it.  An INSERT
			 * reads only "the key is absent", which the insert path checks
			 * atomically with the write (xstore_insert_txn); a multi-row
			 * INSERT's implicit transaction checks it again at its
			 * commit, and the stale conflict re-runs it (below). */
			rd = sx_word(&w, "UPDATE") || sx_word(&w, "DELETE");
			/* In a transaction a failed statement undoes only its own
			 * writes; the transaction stays open (SQLite statement
			 * atomicity), so a harness can ROLLBACK or carry on. */
			mark = xstore_stmt_mark(st->db);
		restart:
			if (rd) xstore_stmt_begin(st->db);
			else xstore_stmt_pin(st->db);   /* INSERT ... SELECT reads */
			if (st->pcache == NULL) st->pcache = vx_pcache_new(st->sql);
			if (st->pcache != NULL)
				rc = vx_pcache_write(st->pcache, (struct xsql *)st->db,
				    st->nbind ? st->binds : NULL, st->nbind, &nch, &verr);
			else
				rc = vx_run_write_p((struct xsql *)st->db, st->sql,
				    st->nbind ? st->binds : NULL, st->nbind, &nch, &verr);
			xstore_stmt_end(st->db);
			/* A page failed its checksum: a read may have missed rows
			 * (an UPDATE that found none would say "0 changed").  Undo
			 * the statement and report the damage. */
			if ((g_xbm != NULL && bm_cksum_failures(g_xbm, NULL) != ck0) ||
			    (rc == 1 && xstore_read_err(st->db)[0] != '\0')) {
				/* Or a read failed where it could not fail its own
				 * step (a correlated subquery): undo all the same. */
				xstore_stmt_undo(st->db, mark);
				free(verr);
				return nat_set_run_error(st);
			}
			if (rc != 1) xstore_stmt_undo(st->db, mark);
			if (rc == 1) { free(verr); st->nchanges = nch; return SX_DONE; }
			/* A statement whose row was committed by the writer it
			 * waited for re-runs on a new snapshot where the client
			 * cannot tell (READ COMMITTED, autocommit, a transaction's
			 * first access: see xstore_stmt_restart) instead of failing.
			 * In autocommit that covers a multi-row INSERT too: its
			 * implicit transaction's commit finds a key committed past
			 * its snapshot, and the re-run's own key check then reports
			 * the duplicate as UNIQUE, as PostgreSQL does.  Bounded: a
			 * hot row under constant churn still fails, with the error
			 * below. */
			if ((rd || !xstore_in_txn(st->db)) && restarts < 8 &&
			    xstore_stmt_restart(st->db)) {
				free(verr); verr = NULL; nch = 0;
				restarts++;
				goto restart;
			}
			if (xstore_last_conflict(st->db)) {
				struct sx_native_db *nd = sx_is_native_db(st->db)
				    ? (struct sx_native_db *)st->db : NULL;
				free(verr);
				/* As the message says (and PostgreSQL does): the
				 * transaction is rolled back now, releasing its row
				 * write intents to the transactions waiting on them;
				 * the block stays aborted until ROLLBACK / COMMIT. */
				if (xstore_in_txn(st->db)) {
					(void)xstore_rollback(st->db);
					if (nd) { nd->spn = 0; nd->aborted = 1; }
				}
				return nat_set_err(st->db, SX_MSG_SERIALIZE, SX_BUSY);
			}
			if (verr != NULL &&
			    (strncmp(verr, "UNIQUE", 6) == 0 ||
			        strncmp(verr, "row too large", 13) == 0 ||
			        strncmp(verr, "too many rows", 13) == 0 ||
			        strncmp(verr, "index error", 11) == 0)) {
				rc = nat_set_err(st->db, verr, verr[0] == 'U'
				    ? SX_CONSTRAINT : SX_ERROR);
				free(verr);
				return rc;
			}
			free(verr);
			/* The native write path declined: a hard error (no VDBE). */
			return nat_set_run_error(st);
		}
		case SXN_BEGIN: {
			struct sx_native_db *nd = sx_is_native_db(st->db)
			    ? (struct sx_native_db *)st->db : NULL;
			if (nd) nd->spn = 0;
			if (xstore_native_begin(st->db) != 0) return SX_ERROR;
			if (st->ddl_name != NULL &&     /* BEGIN ISOLATION LEVEL x */
			    xstore_set_txn_isolation(st->db, st->ddl_name) != 0)
				return nat_set_err(st->db,
				    "cannot set the isolation level", SX_ERROR);
			return SX_DONE;
		}
		case SXN_SET_ISO: {
			int rc;
			if (st->splevel)
				rc = xstore_set_isolation(st->db, st->ddl_name);
			else
				rc = xstore_set_txn_isolation(st->db, st->ddl_name);
			if (rc == 0) return SX_DONE;
			return nat_set_err(st->db, rc == -2
			    ? "SET TRANSACTION must be inside a transaction (BEGIN first)"
			    : rc == -3
			    ? "SET TRANSACTION must precede any query in the transaction"
			    : "cannot set the isolation level", SX_ERROR);
		}
		case SXN_COMMIT: {
			struct sx_native_db *nd = sx_is_native_db(st->db)
			    ? (struct sx_native_db *)st->db : NULL;
			char ckbuf[1400];
			int rc;
			if (nd) nd->spn = 0;
			rc = xstore_commit(st->db);
			if (rc == 0) return SX_DONE;
			if (rc == SX_BUSY)      /* serialization conflict */
				return nat_set_err(st->db, SX_MSG_SERIALIZE, SX_BUSY);
			if (rc == SX_CONSTRAINT)   /* a concurrent commit took the key */
				return nat_set_err(st->db, xstore_uniq_err(st->db),
				    SX_CONSTRAINT);
			const char *ck = sx_cksum_msg(ckbuf, sizeof ckbuf);
			/* A UNIQUE probe or a row read that failed left its
			 * reason. */
			if (ck == NULL && !xstore_wal_failed() &&
			    xstore_uniq_err(st->db)[0] != '\0')
				ck = xstore_uniq_err(st->db);
			if (ck == NULL && !xstore_wal_failed() &&
			    xstore_read_err(st->db)[0] != '\0')
				ck = xstore_read_err(st->db);
			return nat_set_err(st->db, ck != NULL ? ck :
			    xstore_wal_failed() ? SX_MSG_FAILSTOP()
			    : "commit failed; transaction rolled back", SX_ERROR);
		}
		case SXN_ROLLBACK: {
			struct sx_native_db *nd = sx_is_native_db(st->db)
			    ? (struct sx_native_db *)st->db : NULL;
			if (nd) nd->spn = 0;
			return xstore_rollback(st->db) == 0 ? SX_DONE : SX_ERROR;
		}
		case SXN_SAVEPOINT: {
			/* Push a named savepoint at the next level. */
			struct sx_native_db *nd = sx_is_native_db(st->db)
			    ? (struct sx_native_db *)st->db : NULL;
			int lvl;
			if (nd == NULL || nd->spn >= 32) return SX_ERROR;
			lvl = nd->spn;
			if (xstore_savepoint(st->db, lvl) != 0) return SX_ERROR;
			snprintf(nd->spname[lvl], sizeof nd->spname[0], "%s",
			    st->ddl_name ? st->ddl_name : "");
			nd->spn = lvl + 1;
			return SX_DONE;
		}
		case SXN_RELEASE: {
			/* RELEASE name: find the innermost savepoint with that name,
			 * release it and everything nested inside it (pop to it). */
			struct sx_native_db *nd = sx_is_native_db(st->db)
			    ? (struct sx_native_db *)st->db : NULL;
			int i, lvl = -1;
			if (nd == NULL) return SX_ERROR;
			for (i = nd->spn - 1; i >= 0; i--)
				if (st->ddl_name && strcmp(nd->spname[i], st->ddl_name) == 0) { lvl = i; break; }
			if (lvl < 0) return SX_ERROR;   /* no such savepoint */
			if (xstore_release(st->db, lvl) != 0) return SX_ERROR;
			nd->spn = lvl;
			return SX_DONE;
		}
		case SXN_ROLLBACK_TO: {
			/* ROLLBACK TO name: undo to the savepoint (it stays open);
			 * any savepoints nested inside it are discarded. */
			struct sx_native_db *nd = sx_is_native_db(st->db)
			    ? (struct sx_native_db *)st->db : NULL;
			int i, lvl = -1;
			if (nd == NULL) return SX_ERROR;
			for (i = nd->spn - 1; i >= 0; i--)
				if (st->ddl_name && strcmp(nd->spname[i], st->ddl_name) == 0) { lvl = i; break; }
			if (lvl < 0) return SX_ERROR;   /* no such savepoint */
			if (xstore_rollback_to(st->db, lvl) != 0) return SX_ERROR;
			nd->spn = lvl + 1;   /* the named savepoint remains open */
			return SX_DONE;
		}
		case SXN_CREATE:
		case SXN_DROP:
		case SXN_ALTER:
		case SXN_CREATE_INDEX:
		case SXN_DROP_INDEX: {
			int drc;
			if (xstore_ddl_lock() != XTC_OK)
				return nat_set_err(st->db, SX_MSG_STOPPED, SX_ERROR);
			drc = nat_ddl(st);
			xstore_ddl_unlock();
			/* A DDL step that failed without a message of its own: a
			 * catalog read it recorded, or the fail-stopped log. */
			if (drc == SX_ERROR && sx_errmsg(st->db)[0] == '\0') {
				if (xstore_read_err(st->db)[0] != '\0')
					return nat_set_err(st->db, xstore_read_err(st->db),
					    SX_ERROR);
				if (xstore_wal_failed())
					return nat_set_err(st->db, SX_MSG_FAILSTOP(),
					    SX_ERROR);
			}
			return drc;
		}
		case SXN_CREATE_VIEW:
			return xstore_create_view(st->db, st->ddl_name, st->ddl_cols) != 0
			    ? SX_DONE : SX_ERROR;
		case SXN_DROP_VIEW:
			return xstore_drop_view(st->db, st->ddl_name) != 0
			    ? SX_DONE : SX_ERROR;
		case SXN_PRAGMA_NOP:
			return SX_DONE;   /* value-setting PRAGMA: no-op, no rows */
		default:
			return SX_ERROR;
		}
	}
#endif
	return SX_MISUSE;
}
int
sx_reset(sx_stmt *st)
{
	if (st == NULL) return SX_OK;
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if (st->vres) { vx_result_free(st->vres); st->vres = NULL; }
		st->cur = -1; st->ran = 0;
		return SX_OK;
	}
#endif
	return SX_OK;
}
#ifdef SQLXTC_HAVE_LIME
static void bind_slot_release(sx_stmt *st, int idx);
#endif

int
sx_clear_bindings(sx_stmt *st)
{
	if (st == NULL) return SX_OK;
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		int i;
		/* Every slot becomes NULL, as in SQLite: a later bind of a
		 * higher slot raises nbind past these again. */
		for (i = 0; i < st->nbind; i++) {
			bind_slot_release(st, i + 1);
			st->binds[i].type = VX_NULL;
			st->binds[i].nbytes = 0;
		}
		st->nbind = 0;
		return SX_OK;
	}
#endif
	return SX_OK;
}
void
sx_finalize(sx_stmt *st)
{
	if (st == NULL) return;
#ifdef SQLXTC_HAVE_LIME
	/* Free the native-plan resources whether or not the stmt fell back
	 * to the VDBE (nat_fallback_to_vdbe sets native=0 but the sql / bind
	 * buffers / ddl strings were allocated in native mode). */
	{
		int i;
		if (st->vres) vx_result_free(st->vres);
		vx_pcache_free(st->pcache);
		for (i = 0; i < st->nbind; i++)
			if ((st->binds[i].type == VX_TEXT || st->binds[i].type == VX_BLOB) &&
			    st->binds[i].bytes != NULL)
				free((void *)st->binds[i].bytes);
		free(st->sql);
		free(st->ddl_name);
		free(st->ddl_cols);
	}
#endif
	free(st);
}

#ifdef SQLXTC_HAVE_LIME
/* Free the bytes a TEXT or BLOB bind holds in slot idx (1-based), so a
 * rebind of the slot, of any type, does not leak them.  A compiled plan
 * copies bind bytes into its own arena, so nothing still points here. */
static void
bind_slot_release(sx_stmt *st, int idx)
{
	vx_cell_t *c = &st->binds[idx - 1];

	if ((c->type == VX_TEXT || c->type == VX_BLOB) && c->bytes != NULL)
		free((void *)c->bytes);
	c->bytes = NULL;
}
#endif

int
sx_bind_count(sx_stmt *st)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) return st->nbind;   /* binds tracked as they are set */
#endif
	return 0;
}
int
sx_bind_int64(sx_stmt *st, int idx, int64_t v)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if (idx < 1 || idx > 32) return SX_ERROR;
		bind_slot_release(st, idx);
		st->binds[idx-1].type = VX_INT; st->binds[idx-1].i = v;
		if (idx > st->nbind) st->nbind = idx;
		return SX_OK;
	}
#endif
	return SX_MISUSE;
}
int
sx_bind_double(sx_stmt *st, int idx, double v)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if (idx < 1 || idx > 32) return SX_ERROR;
		bind_slot_release(st, idx);
		st->binds[idx-1].type = VX_REAL; st->binds[idx-1].r = v;
		if (idx > st->nbind) st->nbind = idx;
		return SX_OK;
	}
#endif
	return SX_MISUSE;
}
int
sx_bind_text(sx_stmt *st, int idx, const char *s, int n)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		uint8_t *p;
		if (idx < 1 || idx > 32) return SX_ERROR;
		if (n < 0) n = s ? (int)strlen(s) : 0;
		p = (uint8_t *)malloc((size_t)n + 1);
		if (p == NULL) return SX_NOMEM;
		bind_slot_release(st, idx);
		if (n && s) memcpy(p, s, (size_t)n);
		p[n] = '\0';
		/* The cell owns the buffer until a rebind, sx_clear_bindings()
		 * or sx_finalize(). */
		st->binds[idx-1].type = VX_TEXT; st->binds[idx-1].bytes = p;
		st->binds[idx-1].nbytes = (uint32_t)n;
		if (idx > st->nbind) st->nbind = idx;
		return SX_OK;
	}
#endif
	return SX_MISUSE;
}
int
sx_bind_blob(sx_stmt *st, int idx, const void *p, int n)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		uint8_t *b;
		if (idx < 1 || idx > 32) return SX_ERROR;
		if (n < 0) n = 0;
		b = (uint8_t *)malloc((size_t)n + 1);
		if (b == NULL) return SX_NOMEM;
		bind_slot_release(st, idx);
		if (n && p) memcpy(b, p, (size_t)n);
		b[n] = '\0';
		st->binds[idx-1].type = VX_BLOB; st->binds[idx-1].bytes = b;
		st->binds[idx-1].nbytes = (uint32_t)n;
		if (idx > st->nbind) st->nbind = idx;
		return SX_OK;
	}
#endif
	return SX_MISUSE;
}
int
sx_bind_null(sx_stmt *st, int idx)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if (idx < 1 || idx > 32) return SX_ERROR;
		bind_slot_release(st, idx);
		st->binds[idx-1].type = VX_NULL; st->binds[idx-1].nbytes = 0;
		if (idx > st->nbind) st->nbind = idx;
		return SX_OK;
	}
#endif
	return SX_MISUSE;
}

int
sx_column_count(sx_stmt *st)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if (st->nkind != SXN_SELECT && st->nkind != SXN_PRAGMA_TABLE_INFO) return 0;
		if (!st->ran && !nat_select_run(st)) return 0;
		if (st->vres == NULL) return 0;
		return vx_result_ncol(st->vres);
	}
#endif
	return 0;
}
const char *
sx_column_name(sx_stmt *st, int i)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if (st->nkind != SXN_SELECT && st->nkind != SXN_PRAGMA_TABLE_INFO) return NULL;
		if (!st->ran) (void)nat_select_run(st);
		if (st->vres == NULL) return NULL;
		return vx_result_name(st->vres, i);
	}
#endif
	return NULL;
}
int
sx_column_type(sx_stmt *st, int i)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native) {
		if ((st->nkind != SXN_SELECT && st->nkind != SXN_PRAGMA_TABLE_INFO) || st->vres == NULL || st->cur < 0) return SX_NULL;
		switch (vx_result_type(st->vres, st->cur, i)) {
		case VX_INT:  return SX_INTEGER;
		case VX_REAL: return SX_FLOAT;
		case VX_TEXT: return SX_TEXT;
		case VX_BLOB: return SX_BLOB;
		default:      return SX_NULL;
		}
	}
#endif
	return SX_NULL;
}
int64_t
sx_column_int64(sx_stmt *st, int i)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native)
		return (st->vres && st->cur >= 0) ? vx_result_int64(st->vres, st->cur, i) : 0;
#endif
	return 0;
}
double
sx_column_double(sx_stmt *st, int i)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native)
		return (st->vres && st->cur >= 0) ? vx_result_double(st->vres, st->cur, i) : 0.0;
#endif
	return 0.0;
}
const char *
sx_column_text(sx_stmt *st, int i)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native)
		return (st->vres && st->cur >= 0) ? vx_result_text(st->vres, st->cur, i) : NULL;
#endif
	return NULL;
}
const void *
sx_column_blob(sx_stmt *st, int i)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native)
		return (st->vres && st->cur >= 0) ? (const void *)vx_result_text(st->vres, st->cur, i) : NULL;
#endif
	return NULL;
}
int
sx_column_bytes(sx_stmt *st, int i)
{
#ifdef SQLXTC_HAVE_LIME
	if (st->native)
		return (st->vres && st->cur >= 0) ? vx_result_bytes(st->vres, st->cur, i) : 0;
#endif
	return 0;
}

const char *
sx_errmsg(sx_db *h)
{
#ifdef SQLXTC_HAVE_LIME
	if (sx_is_native_db(h)) {
		const struct sx_native_db *nd = (const struct sx_native_db *)h;
		return nd->errmsg != NULL ? nd->errmsg : "";
	}
#endif
	return "";
}
int64_t
sx_changes(sx_db *h)
{
#ifdef SQLXTC_HAVE_LIME
	if (sx_is_native_db(h)) {
		const struct sx_native_db *nd = (const struct sx_native_db *)h;
		return nd->changes;
	}
#endif
	return 0;
}

/* ---- vectorized-executor seam (vexec) ---------------------------- */

#ifdef SQLXTC_HAVE_LIME

int
sx_vexec_try(sx_db *h, const char *sql, int n_workers, sx_vx_result **out)
{
	vx_result_t *r = NULL;
	char *verr = NULL;
	int rc;

	if (out == NULL) return XTC_E_INVAL;
	*out = NULL;
	xstore_stmt_begin((struct xsql *)h);     /* one pinned snapshot */
	rc = vx_run((struct xsql *)h, sql, n_workers, &r, &verr);
	xstore_stmt_end((struct xsql *)h);
	if (verr) free(verr);          /* the caller falls back; no message needed */
	if (rc == 1 && xstore_read_err((struct xsql *)h)[0] != '\0')
		rc = -1;                   /* a read failed: rows may be missing */
	if (rc == 1) { *out = (sx_vx_result *)r; return 1; }
	if (r) vx_result_free(r);
	return rc;                     /* 0 fallback / <0 error */
}

int
sx_vexec_try_p(sx_db *h, const char *sql, const void *binds, int nbinds,
               int n_workers, sx_vx_result **out)
{
	vx_result_t *r = NULL;
	char *verr = NULL;
	int rc;

	if (out == NULL) return XTC_E_INVAL;
	*out = NULL;
	xstore_stmt_begin((struct xsql *)h);     /* one pinned snapshot */
	rc = vx_run_p((struct xsql *)h, sql, (const vx_cell_t *)binds, nbinds,
	              n_workers, &r, &verr);
	xstore_stmt_end((struct xsql *)h);
	if (verr) free(verr);
	if (rc == 1 && xstore_read_err((struct xsql *)h)[0] != '\0')
		rc = -1;                   /* a read failed: rows may be missing */
	if (rc == 1) { *out = (sx_vx_result *)r; return 1; }
	if (r) vx_result_free(r);
	return rc;
}

void
sx_vexec_free(sx_vx_result *r)
{
	vx_result_free((vx_result_t *)r);
}

int sx_vexec_nrow(const sx_vx_result *r) { return vx_result_nrow((const vx_result_t *)r); }
int sx_vexec_ncol(const sx_vx_result *r) { return vx_result_ncol((const vx_result_t *)r); }

int
sx_vexec_type(const sx_vx_result *r, int row, int col)
{
	switch (vx_result_type((const vx_result_t *)r, row, col)) {
	case VX_INT:  return SX_INTEGER;
	case VX_REAL: return SX_FLOAT;
	case VX_TEXT: return SX_TEXT;
	case VX_BLOB: return SX_BLOB;
	case VX_NULL:
	default:      return SX_NULL;
	}
}

int64_t sx_vexec_int64(const sx_vx_result *r, int row, int col)
{ return vx_result_int64((const vx_result_t *)r, row, col); }
double sx_vexec_double(const sx_vx_result *r, int row, int col)
{ return vx_result_double((const vx_result_t *)r, row, col); }
const char *sx_vexec_text(const sx_vx_result *r, int row, int col)
{ return vx_result_text((const vx_result_t *)r, row, col); }
const void *sx_vexec_blob(const sx_vx_result *r, int row, int col)
{ return vx_result_text((const vx_result_t *)r, row, col); }
int sx_vexec_bytes(const sx_vx_result *r, int row, int col)
{ return vx_result_bytes((const vx_result_t *)r, row, col); }
const char *sx_vexec_name(const sx_vx_result *r, int col)
{ return vx_result_name((const vx_result_t *)r, col); }

int
sx_vexec_write(sx_db *h, const char *sql, int64_t *nchanges)
{
	char *verr = NULL;
	int rc;
	xstore_stmt_pin((struct xsql *)h);
	rc = vx_run_write((struct xsql *)h, sql, nchanges, &verr);
	xstore_stmt_end((struct xsql *)h);
	if (verr) free(verr);          /* caller falls back; no message surfaced */
	return rc;
}

int
sx_vexec_write_p(sx_db *h, const char *sql, const void *binds, int nbinds,
                 int64_t *nchanges)
{
	char *verr = NULL;
	int rc;
	xstore_stmt_pin((struct xsql *)h);
	rc = vx_run_write_p((struct xsql *)h, sql, (const vx_cell_t *)binds, nbinds,
	                    nchanges, &verr);
	xstore_stmt_end((struct xsql *)h);
	if (verr) free(verr);
	return rc;
}

void sx_vexec_commit(sx_db *h)   { (void)xstore_commit((struct xsql *)h); }
void sx_vexec_rollback(sx_db *h) { (void)xstore_rollback((struct xsql *)h); }

#else  /* !SQLXTC_HAVE_LIME -- no parser, so no vexec; always fall back. */

int sx_vexec_try(sx_db *h, const char *sql, int n_workers, sx_vx_result **out)
{ (void)h; (void)sql; (void)n_workers; if (out) *out = NULL; return 0; }
int sx_vexec_try_p(sx_db *h, const char *sql, const void *binds, int nbinds,
                   int n_workers, sx_vx_result **out)
{ (void)h; (void)sql; (void)binds; (void)nbinds; (void)n_workers;
  if (out) *out = NULL; return 0; }
void sx_vexec_free(sx_vx_result *r) { (void)r; }
int sx_vexec_nrow(const sx_vx_result *r) { (void)r; return 0; }
int sx_vexec_ncol(const sx_vx_result *r) { (void)r; return 0; }
int sx_vexec_type(const sx_vx_result *r, int row, int col)
{ (void)r; (void)row; (void)col; return SX_NULL; }
int64_t sx_vexec_int64(const sx_vx_result *r, int row, int col)
{ (void)r; (void)row; (void)col; return 0; }
double sx_vexec_double(const sx_vx_result *r, int row, int col)
{ (void)r; (void)row; (void)col; return 0.0; }
const char *sx_vexec_text(const sx_vx_result *r, int row, int col)
{ (void)r; (void)row; (void)col; return ""; }
const void *sx_vexec_blob(const sx_vx_result *r, int row, int col)
{ (void)r; (void)row; (void)col; return NULL; }
int sx_vexec_bytes(const sx_vx_result *r, int row, int col)
{ (void)r; (void)row; (void)col; return 0; }
const char *sx_vexec_name(const sx_vx_result *r, int col)
{ (void)r; (void)col; return NULL; }

int sx_vexec_write(sx_db *h, const char *sql, int64_t *nchanges)
{ (void)h; (void)sql; if (nchanges) *nchanges = 0; return 0; }
int sx_vexec_write_p(sx_db *h, const char *sql, const void *binds, int nbinds,
                     int64_t *nchanges)
{ (void)h; (void)sql; (void)binds; (void)nbinds;
  if (nchanges) *nchanges = 0; return 0; }

void sx_vexec_commit(sx_db *h)   { (void)h; }
void sx_vexec_rollback(sx_db *h) { (void)h; }

#endif /* SQLXTC_HAVE_LIME */

