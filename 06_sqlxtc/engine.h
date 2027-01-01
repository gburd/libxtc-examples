/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/engine.h
 *	The sqlxtc storage-engine API: an "sx_" surface the rest of the
 *	server is written against, so the application code names no
 *	vendored-engine symbols.  engine.c is the single boundary to the
 *	embedded SQL engine; swapping the backend (today SQLite, later a
 *	from-scratch xtc-native engine) touches only that file.  The
 *	storage seams (vfs.c / pcache.c / mutex.c) implement the engine's
 *	own extension interfaces and so name those interface types
 *	directly; everything else speaks sx_.
 *
 *	sx_open applies the concurrency policy: WAL journaling (readers
 *	run concurrently with a writer), a busy timeout (concurrent
 *	writers queue and retry rather than failing), and NORMAL sync.
 *	Each connection opens its own handle, so executions proceed in
 *	parallel.
 */

#ifndef SQLXTC_ENGINE_H
#define SQLXTC_ENGINE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque handles -- the application never references the vendored type
 * names.  sx_db is still the engine connection; sx_stmt is a WRAPPER
 * (defined in engine.c) that is either a VDBE statement (the default)
 * or a NATIVE plan (when the native driver owns the connection), so the
 * sx_* accessors can dispatch without the application caring. */
typedef struct xsql      sx_db;
typedef struct sx_stmt   sx_stmt;
struct xtc_loop;                 /* fwd: background storage procs run here */

/* Result codes (values match the engine ABI; engine.c static-asserts). */
#define SX_OK        0
#define SX_ERROR     1
#define SX_MISUSE   21     /* API misuse (NULL stmt, out-of-range bind) */
#define SX_NOMEM     7     /* out of memory */
#define SX_BUSY      5     /* serialization conflict / contention */
#define SX_CONSTRAINT 19   /* unique / primary-key violation */
#define SX_ROW     100
#define SX_DONE    101

/* Column datatypes. */
#define SX_INTEGER   1
#define SX_FLOAT     2
#define SX_TEXT      3
#define SX_BLOB      4
#define SX_NULL      5

/* Process-global engine lifecycle. */
int  sx_init(void);
int  sx_shutdown(void);

/*
 * Open the libxtc-native storage engine (an on-disk B-tree over the
 * cooling buffer pool) at `path`.  `n_frames` is the buffer pool's size
 * in pages; 0 SIZES IT FROM THE STORE AND THE HOST: a quarter of the
 * page file and run files it finds, but never more than a quarter of
 * xtc_mem_max() (the cgroup v2 memory.max of this process's cgroup, or
 * the host's physical memory) nor more than 1 GiB of frames, and never
 * fewer than 256 pages (KNOWN_ISSUES KI-009; the bufmgr's own default of
 * 256 pages is 1 MiB, which costs a store of any size several times its
 * throughput, while a pool sized from the store alone can be one a small
 * cgroup is OOM-killed for).  A non-zero `n_frames` is used as given,
 * with a warning on stderr when it is below the store's pages and runs.
 * sx_storage_pool reports what the open chose and sx_storage_pool_bound
 * which bound decided.  The size does not change while the store is
 * open.
 *
 * Reopens an existing store (its page file, and the row log in the
 * directory `path`-wal: the MANIFEST's runs plus the WAL replayed from
 * the flush boundary); otherwise creates a fresh one.  A store from
 * before the row log (sqlxtc 2.2 and earlier: `path`-wal is one file)
 * is refused with SX_ERROR and an error on stderr naming that format;
 * nothing is changed or converted.  Once open,
 * every connection exposes it as the "xstore" virtual table: SQL
 * against an xstore table runs on this engine, larger-than-RAM and
 * durable, instead of SQLite's built-in B-tree.  Needs no loop.
 */
int  sx_storage_open(const char *path, unsigned int n_frames);

/* What the last sx_storage_open chose for the buffer pool: its size in
 * pages, the bytes of page file and run files it measured, and 1 when it
 * sized the pool itself (0 when the caller named a size).  Any output
 * pointer may be NULL. */
void sx_storage_pool(unsigned int *frames, uint64_t *hot_bytes,
    int *automatic);

/* Which bound decided the last automatic size: 0 the store's hot set,
 * 1 the memory cap (xtc_mem_max), 2 the 1 GiB frame cap, 3 the 256-page
 * floor.  Undefined when the caller named a size. */
int sx_storage_pool_bound(void);

/* Use `bytes` as the memory cap the next automatic pool size is measured
 * against, instead of asking xtc_mem_max(); 0 restores asking.  For
 * tests, which cannot lower the host's memory and may not have a cgroup
 * to run under. */
void sx_storage_set_mem_max(int64_t bytes);

/* Configure the page store's I/O for the next sx_storage_open:
 * direct = cache-bypass (direct I/O), adaptive = GA-tuned writeback. */
void sx_storage_set_io(int direct, int adaptive);
/* CLOCK sweep bound (bm_opts_t.claim_threshold) for the next open. */
void sx_storage_set_claim(uint32_t threshold);
/* Buffer-pool placement for the next open: numa is BM_NUMA_OFF (0),
 * BM_NUMA_LOCAL (1) or BM_NUMA_INTERLEAVE (2), huge != 0 asks for huge
 * pages (bm_opts_t.numa, .huge; xtc_mem(3)). */
void sx_storage_set_placement(int numa, int huge);
/* Start the background storage procs (WAL group-commit writer, page
 * provider, trickler) on `loop`.  Call after the loop exists. */
int  sx_storage_run(struct xtc_loop *loop);
/* Checkpoint now: flush the row log's nursery into a run, so recovery
 * replays the WAL from there (commits keep running).  The server also
 * does this from a background proc whenever the WAL written since the
 * last flush passes min_bytes or the nursery passes 2^16 rows; set the
 * floor with sx_storage_set_checkpoint before sx_storage_run (default
 * 64 MiB). */
int  sx_storage_checkpoint(void);
#define SX_HAVE_PERIODIC_CHECKPOINT 1
void sx_storage_set_checkpoint(uint64_t min_bytes);
/* The nursery's bound (default 65536 rows, 32 MiB of records; 0 keeps a
 * default): past it a flush runs, from the checkpoint proc or from the
 * statement that committed (see engine.c).  A flush that fails with the
 * nursery at twice the bound (a full disk) makes the store read-only
 * until restart (every write gets an I/O error), so the nursery's
 * memory stays bounded. */
void sx_storage_set_nursery(uint64_t rows, uint64_t bytes);
/* WAL segment size for the next sx_storage_open (default 64 MiB). */
void sx_storage_set_segment(uint64_t bytes);
uint64_t sx_storage_checkpoints(void);   /* checkpoints completed */
/* The checkpoint proc's pid in *out: 1, or 0 when none is running.
 * For tests that kill it. */
struct xtc_pid;
int  sx_storage_ckpt_pid(struct xtc_pid *out);
/* The live pid of a background storage proc in *out: 1, or 0 when that
 * proc is not running.  For tests that kill them. */
enum { SX_PROC_WAL, SX_PROC_CKPT, SX_PROC_PROVIDER, SX_PROC_TRICKLER };
int  sx_storage_proc_pid(int which, struct xtc_pid *out);
/* Called (from a proc on the storage loop) when a storage proc that
 * cannot be restarted exits while the store runs, or one that can has
 * used up its restart budget: `what` names it.  The embedder should stop
 * (the server drains as on SIGTERM).  Without a hook it is logged. */
void sx_storage_on_failure(void (*fn)(const char *what, void *arg),
    void *arg);
void sx_storage_quiesce(void);
/* Clean shutdown: write the page file's dirty pages, sync it, record
 * the log's end and mark the page file clean.  The row log's runs are
 * durable and the log holds its nursery; the close flushes the nursery
 * into a run when the next open's replay would be long (a sixteenth of
 * the nursery's bound, or 4 MiB of log to walk), so a clean restart
 * replays little.  A failed flush leaves the nursery to that replay.
 * Returns SX_OK, or SX_ERROR if any write or sync failed, or the log
 * had fail-stopped -- the page file is then NOT marked clean and the
 * next open discards it and rebuilds the indexes from the row log. */
int  sx_storage_close(void);
/* Drop all in-memory engine state WITHOUT a flush or clean marker,
 * simulating a crash (dirty pages lost, the log and the runs left as
 * they are on disk).  The next sx_storage_open replays the nursery from
 * the log, discards the page file and rebuilds the indexes from the row
 * log.  Intended for
 * crash-recovery tests. */
void sx_storage_abandon(void);
/* Opens that found the cleanly closed base failing a page checksum (the
 * open's one descent to the first index leaf reads it) and rebuilt it
 * from the row log instead. */
uint64_t sx_storage_cksum_rebuilds(void);
/* Index entries the last open found disagreeing with their rows, in a
 * store whose indexes a clean close by v2026.11.29 to v2026.12.03 kept:
 * nonzero means the store may hold rows those releases reverted to an
 * earlier write of their transaction (KNOWN_ISSUES, FIXED 2.7.0), and the
 * open named the tables at ERROR.  The store is open either way, with its
 * indexes rebuilt from the rows as they are; an embedder that must not
 * serve such a store checks this after sx_storage_open.  0 for every
 * other store. */
uint64_t sx_storage_index_mismatches(void);
/* Buffer-pool statistics of the open store (zeroed when closed). */
struct bm_stats;
void sx_storage_bm_stats(struct bm_stats *out);
/* WAL records made durable and fsyncs so far (commits/fsyncs is the
 * group-commit factor); 0 / 0 without a log. */
void sx_storage_wal_counts(uint64_t *commits, uint64_t *fsyncs);
/* The row log's shape now: the rows in its nursery (the active delta),
 * the runs on disk, and the nursery flushes done since the open; all 0
 * when the store is closed.  SHOW STORAGE reports them. */
void sx_storage_rowlog_stats(uint64_t *nursery, uint64_t *runs,
         uint64_t *flushes);

/* 1 if the libxtc-native storage engine is open (so plain CREATE TABLE
 * is routed to it).  0 otherwise. */
int  sx_storage_active(void);
/* The open store's tree, log and log path (NULL when closed); for tests
 * and tools that drive the storage layer directly. */
struct bt *sx_storage_bt(void);
struct wal *sx_storage_wal(void);
const char *sx_storage_wal_path(void);

/* Engine configuration shims (now no-ops: the native engine has no
 * SQLite mutex/mem subsystems).  Retained on the sx_* surface for
 * source compatibility; call before sx_init. */
int  sx_config_mutex(const void *methods);
int  sx_config_mem(const void *methods);

/* Threading mode (no-ops; the native engine guards every handle and
 * the xtc_amutex paths yield the fiber rather than block the loop). */
int  sx_config_serialized(void);
int  sx_config_multithread(void);

/* Open a connection on `path` (":memory:" / "" for in-memory).  File-
 * backed databases go through the xtc VFS and get the concurrency
 * policy (WAL + busy timeout).  Each call is an independent handle. */
int  sx_open(const char *path, sx_db **out);
/* Open a SQLite-free native connection over a caller-provided B-tree
 * (for storage-engine tests that manage their own bm/bt).  Lime build. */
struct bt;
int  sx_open_bt(struct bt *bt, sx_db **out);
void sx_close(sx_db *h);

/* NB: running SQL needs a large stack.  On a fiber, sx_exec, sx_prepare
 * and sx_step (and sx_column_* of a SELECT, which runs at the first
 * step) need about 32 KiB natively for the write path's frame alone,
 * and twice that under AddressSanitizer: more than the 64 KiB default
 * fiber stack leaves for the caller.  An expression takes up to 1 KB more
 * for each level it is nested (at most SQL_MAX_EXPR_DEPTH), and a SELECT
 * nested in another about 20 KB.  The server gives every fiber 512 KiB,
 * or 2 MiB without optimization or under AddressSanitizer
 * (xtc_runtime_set_stack_size in main.c); an embedder that runs
 * SQL on its own fibers should do the same, or set .stack_size on the
 * fibers that run SQL.  A plain thread's stack is large enough. */

/* One-shot statement (no result rows expected), e.g. a PRAGMA. */
int  sx_exec(sx_db *h, const char *sql, char **errmsg);

/* Prepared-statement cursor. */
int  sx_prepare(sx_db *h, const char *sql, int n_bytes, sx_stmt **out,
                const char **tail);
int  sx_step(sx_stmt *st);
int  sx_reset(sx_stmt *st);
int  sx_clear_bindings(sx_stmt *st);
void sx_finalize(sx_stmt *st);

/* Native-driver toggle (subsystems A+B).  When ON, sx_prepare builds a
 * native plan (vexec / native write / native txn) instead of a VDBE
 * statement and the engine runs WITHOUT the SQLite VDBE.  OFF by
 * default until the recognition surface is complete; enabling it on an
 * unhandled statement makes sx_prepare ERROR (no VDBE fallback). */
void sx_native_driver(int on);
int  sx_native_driver_enabled(void);
/* Enable the fully SQLite-free connection (sx_open returns a native
 * handle; an unrecognized statement is a hard error).  Default off. */
void sx_native_conn(int on);
/* Is `st` a native (VDBE-free) prepared statement (driver on + a kind
 * the driver handles)?  The live path drives such a statement straight
 * through sx_step, with no VDBE prepare/fast-path dance. */
int  sx_stmt_is_native(const sx_stmt *st);
/* Native CREATE/DROP TABLE -- the server's live path declines these to
 * the VDBE so its CREATE-VIRTUAL-TABLE rewrite + vtab schema stay
 * consistent; native DDL is used via the sx_prepare-direct path. */
int  sx_stmt_is_ddl(const sx_stmt *st);
/* Rows changed by a native DML statement (INSERT/UPDATE/DELETE) -- the
 * count for the {"done":N} reply, since sx_changes reads SQLite. */
int64_t sx_stmt_changes(const sx_stmt *st);

/* Parameter binding (1-based index), for prepared statements. */
int  sx_bind_count(sx_stmt *st);
int  sx_bind_int64(sx_stmt *st, int idx, int64_t v);
int  sx_bind_double(sx_stmt *st, int idx, double v);
int  sx_bind_text(sx_stmt *st, int idx, const char *s, int n);
int  sx_bind_blob(sx_stmt *st, int idx, const void *p, int n);
int  sx_bind_null(sx_stmt *st, int idx);

/* Result-row column accessors. */
int          sx_column_count(sx_stmt *st);
const char  *sx_column_name(sx_stmt *st, int i);
int          sx_column_type(sx_stmt *st, int i);
int64_t      sx_column_int64(sx_stmt *st, int i);
double       sx_column_double(sx_stmt *st, int i);
const char  *sx_column_text(sx_stmt *st, int i);
const void  *sx_column_blob(sx_stmt *st, int i);
int          sx_column_bytes(sx_stmt *st, int i);

/* Diagnostics + DML row count. */
const char  *sx_errmsg(sx_db *h);
int64_t      sx_changes(sx_db *h);

/*
 * Vectorized-executor fast path.  sx_vexec_try recognizes a read-only
 * query and, when it can run it on the libxtc-native vectorized executor
 * (vexec) over the xstore B-tree, materializes the full result and
 * returns 1 with *out set (caller must sx_vexec_free it).  It returns 0
 * when the query is not recognized (the caller runs the VDBE), or a
 * negative XTC_E_* on error.  n_workers > 1 requests morsel-parallel
 * execution where the plan supports it.  This is correct-by-fallback:
 * anything vexec cannot reproduce exactly is left to the VDBE.
 *
 * The result carries typed cells but NOT column names; the caller
 * supplies names from the parallel VDBE prepare (so a client sees
 * identical headers whichever path served the rows).
 */
typedef struct sx_vx_result sx_vx_result;
int              sx_vexec_try(sx_db *h, const char *sql, int n_workers,
                             sx_vx_result **out);
/* Parametrized form: `binds` is a vexec vx_cell array (1-based by
 * ordinal, nbinds of them).  Declared with void* to keep vexec's type
 * out of engine.h; db.c passes a vx_cell_t* and engine.c casts it. */
int              sx_vexec_try_p(sx_db *h, const char *sql,
                               const void *binds, int nbinds, int n_workers,
                               sx_vx_result **out);
void             sx_vexec_free(sx_vx_result *r);
int              sx_vexec_nrow(const sx_vx_result *r);
int              sx_vexec_ncol(const sx_vx_result *r);
/* Column cell type: returns one of SX_INTEGER/SX_FLOAT/SX_TEXT/SX_BLOB/SX_NULL. */
int              sx_vexec_type(const sx_vx_result *r, int row, int col);
int64_t          sx_vexec_int64(const sx_vx_result *r, int row, int col);
double           sx_vexec_double(const sx_vx_result *r, int row, int col);
const char      *sx_vexec_text(const sx_vx_result *r, int row, int col);
const void      *sx_vexec_blob(const sx_vx_result *r, int row, int col);
int              sx_vexec_bytes(const sx_vx_result *r, int row, int col);
/* Output column name from the plan, or NULL when the caller should use
 * the VDBE-prepared name (an expression column whose name is its source
 * text). */
const char      *sx_vexec_name(const sx_vx_result *r, int col);

/*
 * Native write fast path.  Recognizes a simple literal-row INSERT into
 * an xstore table and applies it directly to the B-tree (no VDBE / no
 * vtab round-trip), returning 1 with *nchanges set.  Returns 0 when the
 * statement is not a recognized native write (the caller runs the
 * VDBE), or <0 on a storage error.  All-or-nothing on a 0 return.
 */
int              sx_vexec_write(sx_db *h, const char *sql, int64_t *nchanges);
/* Parametrized native write: `binds` is a vexec vx_cell array (void* to
 * keep vexec's type out of engine.h; db.c passes vx_cell_t*). */
int              sx_vexec_write_p(sx_db *h, const char *sql,
                                 const void *binds, int nbinds,
                                 int64_t *nchanges);

/* Native transaction control: flush / discard the connection's buffered
 * native writes at one timestamp.  The live path calls the matching one
 * just before running a COMMIT / ROLLBACK statement, so VDBE-free writes
 * buffered during a BEGIN..COMMIT are made durable / discarded
 * atomically.  No-ops when not in a transaction or not xstore-backed. */
void             sx_vexec_commit(sx_db *h);
void             sx_vexec_rollback(sx_db *h);

#ifdef __cplusplus
}
#endif

#endif /* SQLXTC_ENGINE_H */
