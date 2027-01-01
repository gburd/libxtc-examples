/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/xstore.h
 *	SQLite virtual-table module backed by the libxtc-native B-tree
 *	storage engine.  See xstore.c.
 */

#ifndef SQLXTC_XSTORE_H
#define SQLXTC_XSTORE_H

#include <stdint.h>

struct xsql;
typedef struct bt bt_t;
typedef struct bm bm_t;
struct wal;

/* Register the "xstore" virtual-table module on `db`, backed by the
 * shared engine B-tree `bt`.  Thereafter:
 *	CREATE VIRTUAL TABLE t USING xstore;
 * creates a t(k INTEGER PRIMARY KEY, v) table whose rows live in `bt`
 * (the cooling buffer pool) rather than in SQLite's built-in B-tree.
 * Each row's current version is also in the row log: the rows committed
 * since its last flush in memory, the rest in run files. */
int xstore_register(struct xsql *db, bt_t *bt);
/* Native registration: the only connection model.  Wires the ctx +
 * g_dbmap mapping over the shared engine B-tree `bt` (no vtab module /
 * SQL functions / hooks).  Runs in native_mode from the start.
 * (The vtab-based xstore_register is compiled only under SQLXTC_VTAB,
 * kept for reference; the shipping engine never uses it.) */
int xstore_register_native(struct xsql *db, bt_t *bt);
/* Drop a connection's xstore association on close (releases its g_dbmap
 * slot so the fixed-size map does not overflow under many connections).
 * Safe for an unregistered handle. */
void xstore_unregister(struct xsql *db);
/* Like xstore_unregister, but also frees the connection ctx (the native
 * connection has no module ctx_free hook to run it on close). */
void xstore_unregister_native(struct xsql *db);

/* Attach a write-ahead log to the engine (process-global, like the
 * shared B-tree and commit clock).  When set, each commit logs its
 * versions durably BEFORE applying them to the B-tree, so a crash
 * after commit can redo it and a crash before leaves no trace.  NULL
 * (the default) means no durability. */
void xstore_set_wal(struct wal *w);
/* 1 once the attached log has fail-stopped after a write/fsync error:
 * every later write fails until the store is reopened. */
int  xstore_wal_failed(void);
/* 1 once a tree write that followed a durable commit failed: the commit
 * stands (the next open recovers it), the log is fail-stopped, and a read
 * that would fall back to the tree's superseded versions fails with
 * XTC_E_IO until the store is reopened. */
int  xstore_tree_lost(void);
/* Hold back every commit (and STEAL spill) and wait for in-flight ones
 * to finish, so the tree and log are stable for a checkpoint; readers
 * keep running.  Pair with xstore_quiesce_end.  Call from a proc or off
 * a loop, holding no engine lock. */
void xstore_quiesce_begin(void);
/* The engine's final quiesce (sx_storage_quiesce): as
 * xstore_quiesce_begin, and the store is marked stopped until a log is
 * attached again, so a DDL statement that meets it fails (see
 * xstore_ddl_lock) instead of waiting for the gate. */
void xstore_quiesce_final(void);
/* Serialize DDL statements (the engine holds it across one CREATE /
 * DROP / ALTER, including a CREATE TABLE's autoindex build and its
 * clean-up), so a concurrent CREATE of the same table cannot find a
 * half-made one and report it created.  A parking lock: hold it on a
 * proc or an OS thread, never across a wait on another DDL.
 *
 * It is held for the whole statement, so its hold time is the
 * statement's: a CREATE INDEX or a CREATE TABLE with constraints holds
 * it across a scan of the whole table (the index build), and every
 * other DDL statement, an unrelated CREATE TABLE included, waits that
 * long.  Writes and reads do not take it.  The holder runs masked, so a
 * kill of its connection takes effect when the statement ends.  Returns
 * XTC_OK when held, or XTC_E_STATE when the store has been stopped
 * (xstore_quiesce_final): its holder may be parked at the closed gate
 * for good, and a DDL statement there could not commit anyway. */
int  xstore_ddl_lock(void);
void xstore_ddl_unlock(void);
void xstore_quiesce_end(void);

/*
 * The row log's durable stage (STORAGE_DESIGN 7.4, 9.2).  The WAL is a
 * segmented log in directory `dir`, which also holds the MANIFEST and
 * the run files.  The open is in two steps, so the caller can decide
 * whether the store opens before anything writes its page file:
 *
 * xstore_rowlog_open builds a row log over the manifest's runs (read
 * through bm) and replays its nursery: every committed frame of the WAL
 * from the manifest's flush boundary.  used 1 says the page file beside
 * `dir` has been written before: a MANIFEST or a WAL segment missing
 * then is damage, refused with XTC_E_IO and nothing created.  used 0 (no
 * page file, or an empty one) creates `dir` and an empty MANIFEST when
 * they are absent.  Writes nothing else; the page file is never touched.
 * *out gets the row log, *clock (optional) the highest commit stamp the
 * replay saw, *end_wa (optional) the WAL address where the log ends
 * (wal_scan_segs_end), which a caller that recorded the end at a clean
 * close compares to find lost newest segments.  Call before the log is opened for append.  XTC_OK, or the
 * manifest's or the replay's error (the store is not usable).
 *
 * xstore_rowlog_attach gives `bt` that row log (it owns it from then on;
 * the bt close hook frees it), making bt an engine store: from then on
 * the tree holds only superseded versions (the MVCC interim of phase
 * (b)), and its row log the current ones.  `fresh` 1 says the page file
 * was just created (a crash open): nothing is copied into it.  On an
 * error the caller still owns rl and frees it with xstore_rowlog_free.
 *
 * xstore_rowlog_flush moves the nursery into a run at level n0, with
 * the flush boundary computed under the commit lock from the commits in
 * flight (each records wal_end_wa() when it is linked), and raises the
 * WAL release boundary to min(flush boundary, the first spill record of
 * a live STEAL transaction).  A failure after the manifest's rename
 * fail-stops the log.  XTC_OK (an empty nursery too), or an error with
 * the nursery kept (frozen) for a later retry.  One flusher at a time;
 * commits run meanwhile.
 */
struct rowlog;
int  xstore_rowlog_open(bm_t *bm, const char *dir, int used,
         struct rowlog **out, uint64_t *clock, uint64_t *end_wa);
int  xstore_rowlog_attach(bt_t *bt, struct rowlog *rl, int fresh);
void xstore_rowlog_free(struct rowlog *rl);
/* Delete the leftovers of a flush that died before its MANIFEST rename
 * (mf_sweep).  sx_storage_open calls it last, once the store opens, so a
 * refused open changes nothing in the WAL directory. */
void xstore_rowlog_sweep(bt_t *bt);
int  xstore_rowlog_flush(bt_t *bt);
/* xstore_rowlog_flush unless a flush is running already: then
 * XTC_E_AGAIN at once. */
int  xstore_rowlog_try_flush(bt_t *bt);
/* Is the nursery due for a flush?  0: no; 1: it holds max_rows rows or
 * max_bytes record bytes (frozen ones included); 2: twice either, where
 * a writer must wait for the flush.  0 for a row log with no manifest. */
int  xstore_rowlog_flush_due(bt_t *bt, uint64_t max_rows, uint64_t max_bytes);
/* Rows in the nursery (0 with no row log), and runs on disk (0 with no
 * manifest). */
uint64_t xstore_rowlog_nursery_rows(bt_t *bt);
uint64_t xstore_rowlog_runs(bt_t *bt);
/* Test hook: runs at each step of xstore_rowlog_flush and of the open's
 * replay (a crash test kills itself there).  NULL disarms.  A flush
 * passes XS_RLFLUSH_BEGIN, XS_RLFLUSH_BOUNDARY once the boundary is
 * read and the commit lock released, then the manifest's steps (MF_STEP_*,
 * manifest.h: frozen, run written, MANIFEST.tmp written, renamed,
 * frozen delta dropped), then XS_RLFLUSH_INSTALLED and
 * XS_RLFLUSH_RELEASED; the replay XS_RLREPLAY_FRAME per WAL frame and
 * XS_RLREPLAY_FILL once a crash open has made a fresh page file. */
#define XS_RLFLUSH_BEGIN     11  /* before the boundary and the freeze */
#define XS_RLFLUSH_BOUNDARY  14  /* the boundary read, the lock released */
#define XS_RLFLUSH_INSTALLED 12  /* the run is installed, before release */
#define XS_RLFLUSH_RELEASED  13  /* the WAL release boundary raised */
#define XS_RLREPLAY_FRAME    21  /* a WAL frame replayed */
#define XS_RLREPLAY_FILL     22  /* a crash open's fresh page file */
void xstore_rowlog_flush_hook(void (*fn)(int step));

/*
 * ---- LEGACY: the one-file-WAL recovery (tests only, until phase (f)) ----
 *
 * xstore_recover, xstore_recover_ex, xstore_recover_inplace,
 * xstore_checkpoint_wal and xstore_fuzzy_checkpoint are the recovery of
 * sqlxtc 2.2: a bare tree rebuilt (or repaired in place) from a one-file
 * write-ahead log, after which the tree's row log is loaded from the
 * replayed tree.  The engine does not use them: its store is the row log
 * over a segmented WAL (sx_storage_open).  They are kept for the tests
 * and two libxtc sim tiers (test_sim_crash_recover, and
 * test_sim_compose_crash, the home of plant 3) until phase (f) replaces
 * them with in-place recovery over the segmented WAL (STORAGE_DESIGN
 * 12, row (f)), and those tests with it.  They live in
 * xstore_legacy.c, an object that sqlxtc-server and the engine object
 * set do not link (a test that uses them links xstore_legacy.o itself),
 * so nothing in the engine can reach them: test/test_legacy_reach.sh
 * checks the server's link and the engine objects with nm.  All four
 * refuse an engine store (a tree whose row log has a manifest) with
 * XTC_E_INVAL before they touch it.
 */

/* Recover the B-tree from the log at `wal_path`: replay every committed
 * transaction's versions (idempotent -- version keys are immutable),
 * and advance the commit clock past the highest recovered timestamp.
 * Call once, after bt_open of an empty tree, before serving.  Returns
 * XTC_OK; XTC_E_INVAL for an engine store. */
int xstore_recover(bt_t *bt, const char *wal_path);

/*
 * In-place crash recovery (ARIES physiological redo).  Like
 * xstore_recover, but trusts a possibly-torn base IN PLACE (bm opened
 * reopen=1, not truncated) and applies the XL_PAGE full-page
 * after-images logged on the structure-modification path, page-LSN
 * gated, to repair a torn split/merge rather than discarding the base.
 * Ordinary row writes still redo logically (idempotent).  `out_pages`
 * (optional) receives the count of page images applied.  See xstore.c
 * for the precise scope (mechanism + test; not the live default).
 */
int xstore_recover_inplace(bt_t *bt, bm_t *bm, const char *wal_path,
    uint64_t *out_pages);

/* Enable (or disable) physiological SMO logging on the B-tree: each
 * split/merge logs its modified pages as XL_PAGE after-images inside a
 * nested-top-action bracket (a dummy CLR).  Enable before driving
 * writes whose torn structure should be repairable in place by
 * xstore_recover_inplace. */
void xstore_register_smo(int enable);

/* In-WAL checkpoint: compact the log to a CHECKPOINT record plus a dump
 * of the live tree, bounding it.  Call only when commits are quiesced. */
int xstore_checkpoint_wal(bt_t *bt, struct wal *w, const char *wal_path);

/*
 * Fuzzy (ARIES-style) checkpoint -- O(dirty), not O(live-data).  Instead
 * of dumping the whole live tree (xstore_checkpoint_wal), this flushes
 * the dirty page set to the base (making it durable) and truncates the
 * log below the redo horizon.  The recLSN horizon (bm_min_rec_lsn) is
 * the oldest change not yet on the base -- the floor a pure no-flush
 * fuzzy checkpoint would use; because this checkpoint flushes the whole
 * dirty set, the safe horizon advances to the post-flush durable LSN
 * (at or above bm_min_rec_lsn).  It marks the base clean/trusted, writes
 * a CHECKPOINT record carrying that horizon as its start-LSN, and
 * retains only records at or after it.  Recovery of such a checkpoint
 * trusts the base in place (xstore_recover_inplace) and replays only
 * the retained tail, so restart cost is O(dirty), not O(database).
 *
 * Requires bm to be the buffer manager bt runs on, opened with
 * lsn_off >= 0, and physiological logging installed (xstore_register_smo
 * / non-split-leaf images) so the trusted base is torn-safe.  Call only
 * when commits are quiesced.  `out_horizon` (optional) receives the
 * captured horizon.  Returns XTC_OK or an error (log unchanged on error).
 */
int xstore_fuzzy_checkpoint(bt_t *bt, bm_t *bm, struct wal *w,
    const char *wal_path, uint64_t *out_horizon);

/* The MVCC commit clock: read it to persist at a clean shutdown,
 * restore it when trusting the base on a clean restart. */
uint64_t xstore_clock(void);
void xstore_set_clock(uint64_t v);
/* HLC merge-on-observe: fold a peer's commit timestamp into the local
 * clock so the next minted stamp is causally after it (for the future
 * distributed engine; an alias over xstore_set_clock). */
void xstore_clock_observe(uint64_t peer_ts);
/* Test seam for deterministic simulation: put the commit clock and the
 * read horizon back to their process-start value (1), and clear the
 * per-table, per-row and per-UNIQUE-key commit stamps, so a run's stamps
 * do not continue from an earlier run's in the same process.  Only with
 * no store open and no commit in flight; never on a live store (the
 * clock must not run backwards under data it has stamped). */
void xstore_clock_reset(void);

/* Number of CLRs written during recovery undo passes (test/metric). */
uint64_t xstore_undo_clrs(void);

/* ---- storage-native scan (for a from-scratch executor) ----------- *
 *
 * A read-only MVCC snapshot scan over one table's rows, driven WITHOUT
 * a SQLite connection or the VDBE: the vectorized executor uses this to
 * read rows directly from the store (the row log, and the tree for a
 * version older than a row's current one), applying the same snapshot
 * visibility (newest non-tombstone version per rowid with commit_ts <=
 * snap) the vtab cursor applies.  The row payload is returned as the
 * engine's record bytes (see xstore's record codec); column 0 is the
 * INTEGER PRIMARY KEY (the rowid), columns 1.. are the payload.
 *
 * The rowid range [lo, hi] (inclusive) bounds the scan -- pass
 * has_lo / has_hi = 0 for an unbounded end -- so a morsel-parallel
 * executor can hand each worker a disjoint slice and they scan
 * independently (each opens its own xstore_scan).  snap = 0 selects the
 * latest committed snapshot (xstore_clock()). */
typedef struct xstore_scan xstore_scan_t;

/* The B-tree a connection's xstore tables are backed by (from
 * xstore_register), so an executor with only the connection handle can
 * open a storage-native scan over it.  NULL if db was never registered. */
bt_t *xstore_bt_of(struct xsql *db);

xstore_scan_t *xstore_scan_open(bt_t *bt, const char *table,
                                uint64_t snap,
                                int64_t lo, int has_lo,
                                int64_t hi, int has_hi);
/* MAX(rowid) of `table` at `snap` (0 = the connection's snapshot), with
 * the connection's buffered writes, optionally <= hi: O(log n) per dead
 * rowid skipped.  1 with *out, 0 if no live row, -1 if a read failed
 * (xstore_read_err says why). */
int xstore_max_live_rowid(struct xsql *db, const char *table, uint64_t snap,
    int64_t hi, int has_hi, int64_t *out);
/* Like xstore_scan_open, but honours the connection's uncommitted
 * writes (read-your-writes): inside a transaction the scan overlays the
 * write buffer (UPDATE replaces, DELETE hides, INSERT appended).  When
 * the connection is not in a txn (or the buffer is empty) it is exactly
 * xstore_scan_open over the connection's bt. */
xstore_scan_t *xstore_scan_open_txn(struct xsql *db, const char *table,
                                    uint64_t snap,
                                    int64_t lo, int has_lo,
                                    int64_t hi, int has_hi);

/* Advance to the next visible row.  Returns 1 with *rowid set and
 * *rec / *reclen pointing at the row's payload record (valid until the
 * next xstore_scan_next or close), 0 at end of scan, or <0 on error.
 * The table's resolved id is 0 (not found) -> open returns NULL. */
int xstore_scan_next(xstore_scan_t *s, int64_t *rowid,
                     const uint8_t **rec, int *reclen);
/* Test hook: the n-th read (1-based) of a base-table scan from now fails
 * with XTC_E_IO, as a page read can; 0 disarms.  A read is a row-log
 * lookup (including the one that finds the end), a tree read of an older
 * version, or bringing back a spilled payload.  The
 * scan's xstore_scan_next must then return < 0.  Returns the previous
 * setting: still positive when fewer reads ran.  Note that the count is
 * one for the process. */
int xstore_scan_read_fail_at(int n);
/* Test hook, as xstore_scan_read_fail_at, for the reads of one row's or
 * one catalog entry's versions outside a scan: the primary-key check of
 * an INSERT, the write-write and serializable checks, a row's pre-image
 * and a spilled payload brought back at COMMIT, MAX(rowid), the catalog
 * lookups and id allocation, and version GC. */
int xstore_row_read_fail_at(int n);
/* Test hook: while on, every cursor step of the UNIQUE reap's check that
 * a newer version reuses a superseded entry fails with XTC_E_IO, and no
 * other read does, so a test fails the reads the reap makes whatever the
 * reads around them.  Its faults count in xstore_row_read_faults.
 * Returns the previous setting. */
int xstore_reap_read_fail(int on);
/* Test hook: fn(phase) runs inside the commit of a multi-row autocommit
 * statement's implicit transaction, on the committing proc, at two
 * points: XS_ICOMMIT_PRELOG once the commit has its timestamp and before
 * its log record is written (a crash there must leave none of the
 * statement's rows), and XS_ICOMMIT_LOGGED once the record is durable
 * and before any row is applied (a crash there must leave all of them,
 * redone by recovery).  The crash oracle kills its process from it.
 * NULL disarms.  Note that the hook is one for the process. */
#define XS_ICOMMIT_PRELOG 0
#define XS_ICOMMIT_LOGGED 1
void xstore_implicit_commit_hook(void (*fn)(int phase));
/* Test hook: how many reads xstore_row_read_fail_at has failed so far. */
int xstore_row_read_faults(void);
/* Reads of the tree that failed with an error (not "no such key"), over
 * the process: the read-error metric.  A read that GC could not make
 * counts here too, though GC only stops early. */
uint64_t xstore_read_errors(void);

void xstore_scan_close(xstore_scan_t *s);

/* Base-table rows examined by all storage scans so far, in the row log (metric:
 * tests assert a point statement visits O(1) rows, not O(table)). */
uint64_t xstore_rows_visited(void);

/* Storage value classes returned by xstore_rec_col. */
enum {
	XSTORE_C_NULL = 0, XSTORE_C_INT, XSTORE_C_REAL, XSTORE_C_TEXT, XSTORE_C_BLOB
};

/* Decode payload column `idx` (0-based over the non-key columns) of a
 * scan record into a typed value.  Returns the XSTORE_C_* class; for
 * INT/REAL the value is in iout / rout, for TEXT/BLOB pout / nout point
 * into rec (valid for rec's lifetime).  Pass NULL for unwanted outs. */
int xstore_rec_col(const uint8_t *rec, int reclen, int idx,
                   int64_t *iout, double *rout,
                   const uint8_t **pout, int *nout);
/* Number of payload columns in a record (0 for an empty one). */
int xstore_rec_ncol(const uint8_t *rec, int reclen);
/* A typed value: one decoded payload column (xstore_rec_cols), or an
 * index bound (xstore_iscan_open). */
typedef struct xstore_val {
	int            cls;   /* XSTORE_C_* */
	int64_t        i;     /* INT */
	double         r;     /* REAL */
	const uint8_t *p;     /* TEXT / BLOB, into the record */
	int            n;
} xstore_val_t;
/* Decode every payload column of a record in one pass (xstore_rec_col
 * re-walks the record from its start for each column).  Fills
 * out[0..min(ncol, cap)) and returns that count; a malformed tail reads
 * as NULL. */
int xstore_rec_cols(const uint8_t *rec, int reclen, xstore_val_t *out, int cap);
/* Append one payload column of class `cls` (XSTORE_C_*; iv for INT, rv
 * for REAL, p/n for TEXT and BLOB) to a record being built in out[0..cap)
 * at offset `off` (the column count byte at out[0] is the caller's).
 * Returns the new offset, or -1 if it does not fit.  The one encoder of
 * the record format, shared by every write path so a row is encoded the
 * same way whichever path writes it. */
int xstore_rec_put(uint8_t *out, int off, int cap, int cls, int64_t iv,
                   double rv, const uint8_t *p, int n);
/* The order-preserving index key element of one value: the bytes an
 * index entry stores for it (desc != 0 complements them).  memcmp order
 * of two elements is SQLite's order of the values, and no element is a
 * prefix of another.  Returns the length, or -1 if it exceeds cap. */
int xstore_index_elem(uint8_t *out, int cap, const xstore_val_t *v, int desc);

/*
 * Native autocommit write path -- the storage side of bypassing the
 * VDBE for a recognized INSERT.  These run a write WITHOUT a SQLite
 * connection / VDBE / vtab, reusing the engine's own commit machinery
 * (one hlc_tick commit timestamp per row, WAL-durable before apply,
 * the same versioned record the vtab xUpdate path writes), so a native
 * insert and a VDBE insert are byte-identical on disk.
 */

/* Resolve a table name to its catalog id.  Returns 1 with *tableid set,
 * 0 if the table is unknown, or the XTC_E_* code of a catalog read that
 * failed (the table may well exist: a caller must not take it for
 * unknown).  Read-only catalog lookup. */
int xstore_table_id(bt_t *bt, const char *name, uint32_t *tableid);

/* The smallest rowid strictly greater than every existing rowid in the
 * table (max existing + 1, or 1 for an empty table) -- the value SQLite
 * would assign to a NULL INTEGER PRIMARY KEY.  Snapshot value; callers
 * needing concurrency-safe allocation must serialize.  Sets *out to the
 * largest rowid (0 for an empty table) and returns XTC_OK, or returns the
 * XTC_E_* code of a read that failed (counted; *out is 0, and must not be
 * taken for an empty table). */
int xstore_max_rowid(bt_t *bt, uint32_t tableid, int64_t *out);
/* Rowid cut points of `tableid` inside the rowid range [lo, hi): up to
 * n strictly increasing rowids in (lo, hi) written to out[], each the
 * first rowid the table holds past one of n evenly spaced probes (n
 * ordered lookups -- never a scan).  The ranges [lo, out[0]), [out[0],
 * out[1]), ... hold about the same number of rows when the rowids are
 * dense or evenly sparse; rowids bunched in part of the span give fewer
 * cuts.  Returns the count (callers fall back to a uniform split when
 * it is short). */
int xstore_rowid_split_points(bt_t *bt, uint32_t tableid, int64_t lo,
                              int64_t hi, int n, int64_t *out);
/* Largest rowid in `tableid` including this connection's uncommitted
 * buffered writes -- the auto-rowid base for an in-txn INSERT (a
 * db-handle variant of xstore_max_rowid that also scans the wbuf).
 * 0 with *out set, or -1 when a read failed (xstore_read_err says why). */
int xstore_max_rowid_txn(struct xsql *db, uint32_t tableid, int64_t *out);
/* Buffered writes examined by xstore_max_rowid_txn so far (metric: an
 * in-txn bulk INSERT must not rescan the buffer per row). */
uint64_t xstore_wbuf_scan_count(void);
/* Does `rowid` exist as a live row of `tableid`, including this
 * connection's uncommitted buffered writes (a buffered tombstone hides
 * a committed row, a buffered upsert reveals one)?  Lets the native
 * INSERT enforce PK uniqueness inside a transaction.  Returns 1 / 0. */
int xstore_row_exists_txn(struct xsql *db, uint32_t tableid, int64_t rowid);
/* INSERT one new row (the key must not already exist).  Autocommit
 * checks absence atomically with the write, waiting out an in-flight
 * writer of the key; in a transaction, the implicit one of a multi-row
 * statement included, the commit's write-write check refuses a row
 * committed since the snapshot (a stale conflict: the engine re-runs an
 * autocommit statement, whose key check then reports UNIQUE).  Returns
 * 0, 1 on a unique violation, -1 on any other error (an autocommit
 * insert refuses to commit after a read error or with a kill pending,
 * as xstore_write_txn does). */
int xstore_insert_txn(struct xsql *db, uint32_t tableid, int64_t rowid,
                      const uint8_t *rec, int reclen);
/* Reserve an auto-assigned rowid for `tableid`: greater than `floor`
 * (the visible max, including this txn's buffered rows) and than any
 * rowid already handed out in this process, so concurrent INSERTs that
 * omit the key never pick the same one. */
int64_t xstore_next_rowid(struct xsql *db, uint32_t tableid, int64_t floor);
/* Native table schema (replaces PRAGMA table_info / sqlite_master).  One
 * column descriptor per declared column, in declared order; column 0 is
 * the INTEGER PRIMARY KEY (the rowid).  `affinity` is the SQLite type
 * affinity letter derived from the declared type ('i' INTEGER, 'r'
 * REAL/numeric, 't' TEXT, 'b' BLOB/none). */
typedef struct xstore_col {
	char name[64];
	char decltype[32];
	char affinity;
	int  is_pk;
	int  hidden;   /* synthetic rowid column for an implicit-rowid table;
	                * stored as storage-column 0 but NOT a user column
	                * (excluded from SELECT * and positional INSERT). */
} xstore_col_t;

/* Fill `cols` (capacity `cap`) with the schema of `name` from the
 * persisted catalog.  Returns the column count (>=1) on success, 0 if
 * the table is unknown or has no recorded schema (caller falls back to
 * sqlite_master), -1 on a bad argument, or the XTC_E_* code (below -1)
 * of a catalog read that failed. */
int xstore_table_schema(bt_t *bt, const char *name,
                        xstore_col_t *cols, int cap);

/* Autocommit-insert one already-encoded payload record at `rowid` (a new
 * committed version).  `rec` is the xstore payload record (the same
 * format xstore_rec_col decodes).  Returns 0 on success or <0 on error. */
int xstore_put_rec(bt_t *bt, uint32_t tableid, int64_t rowid,
                   const uint8_t *rec, int reclen);

/* Autocommit-delete `rowid` (write a tombstone version).  Returns 0 on
 * success or <0 on error.  Deleting an absent rowid still writes a
 * tombstone (idempotent), matching the vtab DELETE path. */
int xstore_delete_rec(bt_t *bt, uint32_t tableid, int64_t rowid);

/* Transaction-aware native write: buffers into the connection's write
 * set when a transaction is open, a BEGIN..COMMIT or a multi-row
 * statement's implicit one (committing atomically at one timestamp with
 * the transaction's other writes), or autocommits the row at once (a
 * one-row statement).  A one-row write fails instead of committing
 * when the statement already recorded a read error (a failed subquery
 * read that did not fail its own step; xstore_read_err) or a kill is
 * pending for the connection's proc, as xstore_stmt_implicit_end
 * discards a multi-row statement, so a failed statement leaves nothing.
 * `deleted` writes a tombstone (rec/reclen ignored).  Returns 0 on
 * success, <0 on error. */
int xstore_write_txn(struct xsql *db, uint32_t tableid, int64_t rowid,
                     const uint8_t *rec, int reclen, int deleted);

/* True if the connection has an open (non-autocommit) transaction. */
int xstore_in_txn(struct xsql *db);
/* Statement atomicity in autocommit: a statement about to write more
 * than one row opens an implicit transaction (begin returns 1; 0 inside
 * a transaction, where it does nothing), and ends it after its last
 * write, committing every row at one timestamp when ok and nothing
 * failed, else discarding them all.  end returns 0, 1 (a UNIQUE
 * violation at the commit; xstore_uniq_err), or -1.  See xstore.c.
 *
 * NB the one-fsync gain holds only while the statement's buffered rows
 * stay under the 256 KiB spill mark (XS_SPILL_HI).  Past it, older rows
 * spill (STEAL) as stage records, and each one waits for its own fsync
 * (xs_wal_emit_stage), so a statement with large or many rows runs at
 * about the per-row commit speed it had before: 1,443 rows/s for a
 * 5,000-row UPDATE of 100-byte rows, against 117,000 for 40-byte ones.
 * Memory at the commit is not bounded by the spill either: the commit
 * reads every spilled row back and logs them in one record. */
int xstore_stmt_implicit_begin(struct xsql *db);
int xstore_stmt_implicit_end(struct xsql *db, int ok);

/*
 * 1 if the current transaction holds any buffered (uncommitted) write
 * for `tableid`, else 0 (also 0 outside a transaction).  A native read
 * path may run in-transaction only when this is 0: then a committed
 * scan sees exactly what a vtab cursor would.
 */
int xstore_txn_table_dirty(struct xsql *db, uint32_t tableid);
/* Native transaction control: flush (commit) or discard (rollback) the
 * connection's buffered write set at one timestamp.  The live path runs
 * these just before the SQLite COMMIT/ROLLBACK statement so native
 * (VDBE-free) buffered writes are durable / discarded atomically.
 * No-ops when not in a transaction.  Return 0 / <0. */
int xstore_commit(struct xsql *db);
int xstore_rollback(struct xsql *db);

/* Native-driver transaction ownership (subsystems A+B).  A native
 * sx_stmt driver calls xstore_native_mode(db, 1) to take autocommit
 * ownership from SQLite, then drives BEGIN via xstore_native_begin and
 * COMMIT/ROLLBACK via xstore_commit/xstore_rollback.  Savepoints (0-
 * based level) go through xstore_savepoint/_release/_rollback_to.  When
 * native_mode is off the engine behaves exactly as the SQLite-driven
 * path.  Return 0 / -1 (not xstore-backed). */
int xstore_native_mode(struct xsql *db, int on);
/* Set the connection isolation level from a name (the native C-API
 * equivalent of the xstore_isolation() SQL function). */
int xstore_set_isolation(struct xsql *db, const char *level);
/* Level for the current transaction only (SET TRANSACTION ISOLATION
 * LEVEL); 0 ok, -1 bad level, -2 not in a txn, -3 txn already queried. */
int xstore_set_txn_isolation(struct xsql *db, const char *level);
/* Mark the start and end of a statement: its one read snapshot (the
 * write-write conflict base for a write), pinned against GC in
 * autocommit until xstore_stmt_end. */
void xstore_stmt_begin(struct xsql *db);
void xstore_stmt_end(struct xsql *db);
/* Pin the GC horizon for an autocommit statement without giving it a
 * statement snapshot (released by xstore_stmt_end). */
void xstore_stmt_pin(struct xsql *db);
/* 1 if the current statement's last write was refused as a conflict. */
int  xstore_last_conflict(struct xsql *db);
/* After a write statement failed on a stale-read conflict: 1 if it may
 * re-run on a fresh snapshot (READ COMMITTED; the first access of a
 * snapshot transaction, whose snapshot then moves; autocommit before
 * any row applied, which covers every multi-row statement, since its
 * implicit transaction applies nothing until it commits).  An autocommit
 * re-run first waits until every commit so far is visible.  Prepares
 * the re-run. */
int  xstore_stmt_restart(struct xsql *db);
/* Native C-API equivalents of the MVCC SQL functions. */
int64_t xstore_clock_now(void);              /* xstore_now() */
/* Pin db's reads at snapshot ts (0: latest).  NB: only a snapshot some
 * connection pins keeps its versions.  At an unpinned ts below the
 * reclaimed horizon, and at any ts from before a restart (a clean close
 * or a crash: no snapshot survives either), a row superseded or deleted
 * since reads as it is now, or as absent, without an error. */
int xstore_as_of(struct xsql *db, int64_t ts);   /* xstore_as_of(ts) */
int xstore_gc_run(struct xsql *db);          /* xstore_gc() -> reclaimed */
/* xstore_gc_run for the engine's clean close (no connection needed):
 * reclaims every version behind the live-snapshot horizon, so a closed
 * engine store keeps no tree version at all (each row's current version
 * is in the row log).  Returns the number reclaimed. */
uint64_t xstore_gc_close(bt_t *bt);
/* Tests: cap a version-GC batch at n keys (0 = the default, 512). */
void xstore_gc_set_batch(int n);
int xstore_autovacuum_set(struct xsql *db, int on); /* xstore_autovacuum(on) */
/* The autovacuum setting new connections start with (default 0 for a
 * bare tree; sx_storage_open turns it on).  On, a write prunes its row's
 * dead versions behind the live-snapshot horizon, so xstore_as_of time
 * travel reaches only snapshots someone pins; off keeps every version. */
void xstore_autovacuum_default(int on);
int64_t xstore_prune_count(void);            /* xstore_prune_count() */
/* STEAL staging rows in the tree (test hook). */
uint64_t xstore_stage_rows(bt_t *bt);
int xstore_native_begin(struct xsql *db);
int xstore_savepoint(struct xsql *db, int level);
int xstore_release(struct xsql *db, int level);
int xstore_rollback_to(struct xsql *db, int level);

/* Native DDL over the xstore catalog (subsystem D).  create_table
 * allocates a tableid + persists the column schema (coldefs = the
 * comma-joined column list, first column the INTEGER PRIMARY KEY), the
 * same catalog row the vtab xConnect writes -- vexec / the native write
 * path then operate on the table with no SQLite schema.  Returns the
 * tableid (>0) or 0; *created (if not NULL) says whether this call
 * created the table (0: it existed).  drop_table tombstones the catalog
 * row (lookup skips it).  Returns 0 / -1.  These bypass SQLite's schema
 * -- for the native driver, where there is no VDBE to keep in sync. */
uint32_t xstore_create_table(struct xsql *db, const char *name,
    const char *coldefs, int *created);
int xstore_drop_table(struct xsql *db, const char *name);
/* ALTER TABLE oldname RENAME TO newname (re-keys the catalog entry). */
int xstore_rename_table(struct xsql *db, const char *oldname, const char *newname);
/* Views (CREATE VIEW / DROP VIEW): the executor expands a FROM
 * reference to a view as a derived table (its SELECT text). */
int xstore_create_view(struct xsql *db, const char *name, const char *select_sql);
int xstore_view_sql(bt_t *bt, const char *name, char *out, int cap);
int xstore_drop_view(struct xsql *db, const char *name);

/* ---- secondary indexes, UNIQUE, composite PRIMARY KEY ------------ *
 *
 * An index maps a tuple of column values (1..16 columns, each ASC or
 * DESC) to the rowids carrying it, in an order-preserving key encoding,
 * so an equality prefix plus an optional range on the next column is a
 * contiguous range and walks in index order.  Entries live in the SAME
 * B-tree as base rows under a per-index namespace; they are DERIVED
 * data (rebuilt from the base rows at open).  The index catalog IS
 * persisted (WAL-durable version rows), so the set of indexes survives
 * a crash.  A UNIQUE index is enforced (statement time + re-validated at
 * commit under the commit lock); a PRIMARY KEY that is not a rowid alias
 * and every UNIQUE constraint are such indexes (kind 'p' / 'u', named
 * sqlite_autoindex_<t>_<n>, as SQLite does).  See xstore.c.
 */

/* Create index `name` on `table`(`cols[0..ncol)`), DESC per bit of
 * descmask, unique 0/1, kind 'i' (CREATE INDEX) / 'p' (PRIMARY KEY) /
 * 'u' (UNIQUE constraint).  Persists the catalog row and builds entries
 * from the existing rows.  Returns 1 on success (also when an index of
 * that name exists), 0 on failure (unknown table / column), -1 when a
 * UNIQUE index cannot be built because existing rows duplicate a key,
 * or an XTC_E_* code (below -1) when the table could not be read whole
 * or memory ran out.  Nothing is created on -1 or below. */
int xstore_create_index_ex(struct xsql *db, const char *name, const char *table,
                           const char *const *cols, int ncol, uint32_t descmask,
                           int unique, int kind);
/* Single-column ascending CREATE INDEX (compat wrapper).  1 / 0. */
int xstore_create_index(struct xsql *db, const char *name, const char *table,
                        const char *col, int unique);
/* Drop CREATE INDEX `name`.  1 on success, 0 if unknown, -1 if it is a
 * constraint index (PRIMARY KEY / UNIQUE: not droppable, as SQLite), or
 * the XTC_E_* code (below -1) of a catalog read or write that failed
 * (the index is left whole). */
int xstore_drop_index(struct xsql *db, const char *name);

/* The indexes of `table` (planner support): up to cap entries. */
typedef struct xstore_index_info {
	uint32_t idx_id;
	char     name[64];
	int      ncol;
	char     col[16][64];
	uint32_t descmask;
	int      unique;
	char     kind;
	uint64_t k0, k1;      /* SipHash key of truncated entries */
} xstore_index_info_t;
int xstore_index_list(bt_t *bt, const char *table, xstore_index_info_t *out,
                      int cap);

/* Is there an ascending index whose leading column is `table`.`col`?
 * Fills *idx_id and returns 1; else 0. */
int xstore_index_lookup(bt_t *bt, const char *table, const char *col,
                        uint32_t *idx_id);


/* xstore_val_t (a typed value: XSTORE_C_*, p/n for TEXT/BLOB) is
 * defined with the record codec above; it also carries index bounds. */

/* Verified index range scan on the connection's snapshot: rows whose
 * first neq index columns equal eq[], and (optionally) whose next
 * column lies in [lo, hi] (inclusive per lo_incl / hi_incl; NULL bound =
 * open; NULLs never match a range), in index order (reverse = 1:
 * descending).  Each row returned is the version visible to the
 * connection (its own buffered writes included) and carries the key, so
 * the caller only needs to re-apply residual predicates.  NULL if the
 * index or bounds are unusable (caller scans). */
typedef struct xstore_iscan xstore_iscan_t;
xstore_iscan_t *xstore_iscan_open(struct xsql *db, const char *table,
                                  uint32_t idx_id, const xstore_val_t *eq,
                                  int neq, const xstore_val_t *lo, int lo_incl,
                                  const xstore_val_t *hi, int hi_incl,
                                  int reverse);
/* 1 with the row (rec valid until the next call), 0 at the end, <0 error. */
int  xstore_iscan_next(xstore_iscan_t *s, int64_t *rowid,
                       const uint8_t **rec, int *reclen);
void xstore_iscan_close(xstore_iscan_t *s);
/* Expect about `nrows` rows to be taken (LIMIT; 1 for MIN/MAX): the
 * scan reads rows ahead in batches, and the first batch is capped at
 * this so a short walk does not read rows it never returns.  Call
 * before the first xstore_iscan_next. */
void xstore_iscan_hint(xstore_iscan_t *s, int64_t nrows);

/* The connection's last UNIQUE-index violation message ("UNIQUE
 * constraint failed: t.a, t.b"), "" if none (a rowid-key conflict). */
const char *xstore_uniq_err(struct xsql *db);
/* The current statement's first read error, "" if none: an index scan's
 * ("index error: cannot read index t_g on t: I/O error"), a table's
 * ("cannot read table t: I/O error"), or the catalog's ("cannot read the
 * catalog: I/O error").  Cleared when a statement starts
 * (xstore_read_err_clear, xstore_stmt_begin, xstore_stmt_pin). */
const char *xstore_read_err(struct xsql *db);
/* Record that a catalog read of the current statement failed with rc
 * (an XTC_E_* code from xstore_table_id or xstore_table_schema), so
 * xstore_read_err says "cannot read the catalog: ...".  A statement's
 * first read error wins. */
void xstore_read_err_catalog(struct xsql *db, int rc);
/* 1 if the current statement has used more than max bytes of stack since
 * it began (xstore_stmt_begin, xstore_stmt_pin): its error, if it has
 * none yet, is then "statement nested too deeply".  0 off a statement. */
int  xstore_stmt_too_deep(struct xsql *db, size_t max);
/* Counts n more expression nodes compiled for the connection's statement:
 * 1 once it has more than max, and its error, if it has none yet, is then
 * "statement too complex".  Yields now and then, and is 1 too when the
 * connection is killed meanwhile.  0 off a statement. */
int  xstore_stmt_too_big(struct xsql *db, size_t n, size_t max);
/* Fail the connection's statement with this error, if it has none yet, for
 * an expression that cannot: its value is then not used. */
void xstore_stmt_fail(struct xsql *db, const char *why);
/* The count so far, and a count to go on from. */
size_t xstore_stmt_nodes(struct xsql *db);
void   xstore_stmt_nodes_set(struct xsql *db, size_t n);
/* Forget the last statement's read error.  The engine calls it
 * when any statement starts, so a statement that never reaches the store
 * (PRAGMA table_info) cannot report an earlier one's. */
void xstore_read_err_clear(struct xsql *db);

/* Statement atomicity in a transaction: mark the write buffer before a
 * statement; undo back to the mark if the statement fails (the
 * transaction stays open, as in SQLite).  mark is -1 outside a txn. */
int  xstore_stmt_mark(struct xsql *db);
void xstore_stmt_undo(struct xsql *db, int mark);

/* Catalog generation (bumped by every CREATE / DROP / ALTER / INDEX /
 * VIEW): a cached plan built at another generation must be rebuilt. */
uint64_t xstore_catalog_gen(void);
/* Acquisitions of the global catalog mutex so far (metric: a statement
 * on a warm connection must not take it -- every connection contends on
 * it, and each contended release is a cross-loop wake). */
uint64_t xstore_cat_lock_count(void);
/* Scans of the catalog B-tree (table-id 0) to resolve a name (metric). */
uint64_t xstore_cat_scan_count(void);
/* Row write intents (first-updater-wins): writes that waited for
 * another transaction's intent, writes refused at the statement (a
 * version committed past the write's snapshot, a deadlock, or a wait
 * that could not happen / hit the cap), and of those the deadlocks. */
uint64_t xstore_intent_waits(void);
uint64_t xstore_intent_conflicts(void);
uint64_t xstore_intent_deadlocks(void);
uint64_t xstore_intent_wait_ns(void);    /* total nap time of those waits */

/* Count of index seeks served (metric / test evidence that the planner
 * took the index rather than a full table scan). */
uint64_t xstore_index_seek_count(void);

/* Rebuild every catalog-recorded index for `bt` from its base rows
 * (clearing the old entries first).  Returns 0, or the XTC_E_* code of
 * an index catalog that could not be read. */
int xstore_index_rebuild_all(bt_t *bt);

/*
 * Index trust across a clean restart.  At a clean close the engine calls
 * xstore_index_close (reaps the queued superseded entries; returns how
 * many superseded entries the run left in the tree, carried over from
 * the open) and records it with xstore_index_trust_tag in the superblock:
 * the tag is nonzero only when every index entry insert of the run
 * succeeded and every index was maintained, coded with the entry format.
 * At open the engine hands both back to xstore_index_open: the matching
 * tag on a trusted base, with little garbage, loads the index catalog and
 * keeps the entries (returns 1); anything else -- 0 after a crash, a
 * tainted run, another format, too many stale entries -- rebuilds every
 * index (returns 0).  An index catalog that cannot be read returns its
 * XTC_E_* code: the definitions are unknown, so the store must not run
 * (an index missing from the cache is neither maintained nor enforced).
 * fresh = 1: the tree was rebuilt from the log on an
 * empty page file (no entries to clear).  A rebuild runs one index per
 * thread on up to `workers` threads (the caller and blocking-pool
 * workers; 1 under simulation).  Each pins a few frames at a time, so
 * size it to the buffer pool.
 */
uint64_t xstore_index_trust_tag(bt_t *bt);
int      xstore_index_open(bt_t *bt, uint64_t tag, uint64_t garbage, int fresh,
    int workers);
uint64_t xstore_index_close(bt_t *bt);
/* Full rebuilds run so far (metric; tests prove a trusted reopen does none). */
uint64_t xstore_index_rebuild_count(void);
/* Index entries that disagreed with their rows when the last open checked
 * the indexes a clean close by v2026.11.29 to v2026.12.03 kept, before it
 * rebuilt them (rows with no entry, plus entries no row carries beyond
 * the stale ones that close counted); 0 for any other open.  Nonzero:
 * the store may hold rows that defect reverted (KNOWN_ISSUES, FIXED
 * 2.7.0), and the open logged which tables at ERROR. */
uint64_t xstore_index_mismatches(void);
/* Check every index against the base: *missing = live rows with no entry
 * (wrong answers), *stale = entries no row's newest version carries
 * (harmless).  Quiesced only.  Returns the number of indexes checked,
 * or the XTC_E_* code of a read that failed. */
int      xstore_index_check(bt_t *bt, uint64_t *missing, uint64_t *stale);
/* Test hook: the next n index entry inserts fail (as bt_insert can). */
void     xstore_index_fail_inject(int n);
/* Test hook: the next n UNIQUE probes of the committed index fail with
 * XTC_E_IO (as a page read can); the write or COMMIT must then fail. */
void xstore_uniq_fail_inject(int n);
/* Test hook: the n-th B-tree read (1-based) of an index scan or a UNIQUE
 * probe from now fails with XTC_E_IO, as a page read can; 0 disarms.
 * The scan's xstore_iscan_next, or the write, must then fail.  Returns
 * the previous setting: still positive when fewer reads ran.  Note that
 * the count is one for the process: the n-th read of any connection
 * fails.  Under real threads the count can go below 0, which is
 * harmless (only the step from 1 fails a read). */
int xstore_index_read_fail_at(int n);
/* Test hook: how many reads xstore_index_read_fail_at has failed so far,
 * so a test can tell its injected fault from any other read error. */
int xstore_index_read_faults(void);

/* LEGACY (see xstore_recover): xstore_recover that also reports where
 * the log ends after recovery (wal_scan_ex form; tail->valid = 0 if
 * unknown), so a caller's wal_open need not scan the log again. */
struct wal_tail;
int xstore_recover_ex(bt_t *bt, const char *wal_path, struct wal_tail *tail);

#endif /* SQLXTC_XSTORE_H */
