/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/rowlog.h
 *	The row log's current-version store (STORAGE_DESIGN 3.5, 3.6, 5.4):
 *	for every RID (tableid, rowid) the newest committed version, held
 *	in a row frame and found through the keydir's delta (keydir.h).
 *
 *	A frame is a heap copy of one version: its commit_ts, its flags
 *	(RL_F_DELETED for a tombstone) and its record bytes (the
 *	xstore_rec_put encoding).  Frames are never changed: a commit
 *	installs a new frame and the frame it replaced is freed.  The
 *	newest version is the one with the highest commit_ts, so two
 *	installs of one RID may arrive in either order (two blind
 *	autocommit writes in flight at once) and the store keeps the newer.
 *
 *	Locking: installs of one RID, and reads of a delta's frame,
 *	serialize on the RID's stripe, an xtc_amutex (a holder may park in
 *	the keydir's delta lock), held with cancellation masked.  So a
 *	reader copies a frame that no one can free under it, and a frame
 *	number reused for another RID is never read: every read takes the
 *	frame through the RID's own lookup under the RID's lock.  No stripe
 *	is held across a run read, which may wait for a page from disk: a
 *	run is never changed, so its copy is read with no lock.  A read
 *	(rl_get) needs nothing more: the copy was current when it found no
 *	delta holding the RID.  An install and GC's forget act on what they
 *	read, so they take the stripe again and revalidate (the install: no
 *	delta holds the RID and the keydir's generation did not move; the
 *	forget: its tombstone is still there), and look again on a change.
 *	The scan iterator (rl_iter_next) reads a run's row the same way; a
 *	row a delta holds it reads through rl_get.
 *
 *	A RID no delta holds is looked up in the runs of the attached
 *	manifest (rl_attach), newest first.  Rows of the delta stay resident
 *	until a flush writes them to a run (rl_flush); there is no row cache
 *	yet (phase e).  NB: a row log loaded from a tree (rl_create plus
 *	rl_install of every row, no manifest) holds every row in the delta;
 *	the engine's is attached to a manifest and flushed.
 */

#ifndef SQLXTC_ROWLOG_H
#define SQLXTC_ROWLOG_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define RL_F_DELETED 0x01u          /* the version is a tombstone */

typedef struct rowlog rowlog_t;
struct manifest;

/* Create an empty store.  XTC_OK or XTC_E_NOMEM. */
int  rl_create(rowlog_t **out);
/* Free every frame, and close the attached manifest (and its runs).
 * NB: no install or read may be running. */
void rl_destroy(rowlog_t *rl);

/*
 * Install the committed version (tid, rid) @ ts: flags (RL_F_DELETED or
 * 0) and len record bytes.  With expect = RL_NEWER the version replaces
 * the one held only if ts is higher; otherwise it replaces it only if
 * the version held has commit_ts expect (0: the store holds none), so a
 * caller that read the current version, wrote it somewhere else, and
 * then installs, knows nothing replaced it meanwhile.  1 installed, 0
 * not (a newer version is held, or the held one is not `expect`), or a
 * negative XTC_E_*: XTC_E_INVAL for ts 0, XTC_E_NOMEM (the store is
 * then broken: see rl_broken).
 */
#define RL_NEWER UINT64_MAX
int  rl_install(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t ts,
         uint8_t flags, const void *rec, uint32_t len, uint64_t expect);

/*
 * Forget the RID if its current version is a tombstone with commit_ts
 * ts (GC dropped it: no snapshot can tell it from no row).  1 if
 * forgotten, 0 if the RID holds another version (a newer commit).
 */
int  rl_forget(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t ts);

/*
 * rl_forget every tombstone of table tid with commit_ts <= horizon and a
 * rowid <= keep_above: the GC's pass over the row log.  It walks the
 * active delta only, the one place rl_forget can drop a tombstone, so it
 * costs the nursery's rows of the table, not the table's.  Returns the
 * RIDs forgotten.
 */
uint64_t rl_forget_table(rowlog_t *rl, uint32_t tid, uint64_t horizon,
         int64_t keep_above);

/*
 * Forget every version of table tid (its rows were dropped and its id is
 * never handed out again).  Returns the versions freed.
 */
uint64_t rl_drop_table(rowlog_t *rl, uint32_t tid);

/* One version as a read returns it. */
typedef struct rl_ver {
	int64_t  rid;
	uint64_t ts;
	uint8_t  flags;
	uint32_t len;                /* the record's full length */
} rl_ver_t;

/*
 * The newest version of (tid, rid): 1 with *v filled and up to cap
 * record bytes copied into buf (buf may be NULL with cap 0), 0 if the
 * store holds none.  A tombstone is returned like any version.  Every
 * read returns XTC_E_IO once the store is broken (rl_broken): it may
 * miss a committed version, so no answer from it can be trusted.
 */
int  rl_get(rowlog_t *rl, uint32_t tid, int64_t rid, rl_ver_t *v,
         void *buf, uint32_t cap);

/*
 * The version of the smallest rowid >= from in table tid: 1 with *v
 * (v->rid is the rowid) and its record as rl_get, 0 if there is none.
 * Each call is a fresh lookup, so a walk may park between calls and
 * sees rows installed meanwhile.  XTC_E_IO as rl_get.
 */
int  rl_next(rowlog_t *rl, uint32_t tid, int64_t from, rl_ver_t *v,
         void *buf, uint32_t cap);

/*
 * A scan iterator over table tid: one merge over the active delta, the
 * frozen one and every run, with a cursor per source, positioned once
 * and advanced in rowid order.  rl_iter_next(it, from, ...) answers what
 * rl_next(rl, tid, from, ...) answers (the same codes, XTC_E_IO as
 * rl_get), but a call whose `from` is one past the rowid the previous
 * call returned (or skipped) reuses the cursors: a run's row is copied
 * from the cursor's page, and a row a delta holds is copied under its
 * stripe once the delta still names the frame the delta's cursor saw
 * (else it is read as rl_get reads it).  Any other `from`, or a source
 * set that changed (a freeze, a flush's install, a dropped frozen
 * delta), seeks every cursor again.  Nothing is held between calls.
 *
 * NB: a cursor reused across calls does not see a version installed
 * after it was positioned: a row added to a delta behind the delta's
 * cursor is not returned, and a run's row shadowed afterwards is
 * returned from the run.  So the iterator returns, for each rowid, a
 * version at least as new as the one current when the cursors were
 * positioned.  A caller that needs no newer version than that (a scan
 * whose snapshot every commit at or below it had installed before the
 * iterator was opened) may use it in place of rl_next; any other caller
 * must use rl_next.
 */
typedef struct rl_iter rl_iter_t;
/* XTC_OK or XTC_E_NOMEM. */
int  rl_iter_open(rowlog_t *rl, uint32_t tid, rl_iter_t **out);
void rl_iter_close(rl_iter_t *it);
int  rl_iter_next(rl_iter_t *it, int64_t from, rl_ver_t *v, void *buf,
         uint32_t cap);
/*
 * Bound the iterator: it returns no rowid above hi (0 instead), so a
 * run whose rows of the table lie outside [from, hi] is not positioned
 * at all, and a cursor stops at hi without loading the page after it.
 * A range scan sets its upper bound before its first call.
 */
void rl_iter_bound(rl_iter_t *it, int64_t hi);

/*
 * The largest rowid <= upto in table tid that the store holds a version
 * of (a tombstone counts): 1 with *rid, 0 if none, XTC_E_IO as rl_get.
 * One probe for upto = INT64_MAX, else about 64 ordered probes.
 */
int  rl_prev(rowlog_t *rl, uint32_t tid, int64_t upto, int64_t *rid);

/*
 * The largest table id below `below` with a version in the store (a
 * tombstone counts): 1 with *tid, 0 if none, XTC_E_IO as rl_get.  About
 * 32 ordered probes.
 */
int  rl_max_tid(rowlog_t *rl, uint32_t below, uint32_t *tid);

/*
 * The durable stage (STORAGE_DESIGN 9.2).  rl_attach gives the store
 * its manifest (mf_open over the store's keydir, rl_keydir): from then
 * on a RID no delta holds is looked up in the manifest's runs, newest
 * first.  rl_flush freezes the nursery (the active delta), writes it
 * into a new run at level n0 and installs it with the flush boundary
 * boundary_fn returns, then frees the frozen frames; it returns
 * mf_flush's code (a frozen delta a failed flush left is retried
 * first, with its own boundary).  NB: XTC_E_IO after the manifest's
 * rename means the install may be durable: the caller must fail-stop
 * its log (wal_fail_stop).  One flusher at a time.
 */
struct keydir;
struct keydir *rl_keydir(rowlog_t *rl);
/* The store owns mf from here: rl_destroy closes it. */
int  rl_attach(rowlog_t *rl, struct manifest *mf);
int  rl_flush(rowlog_t *rl, uint64_t (*boundary_fn)(void *ctx), void *bctx);
/* Test hook: the n-th row the next flushes write fails (the run is
 * abandoned, the delta stays frozen); 0 disarms.  Returns the old n. */
int  rl_flush_fail_at(int n);
/* Test hook: the n-th rl_install from now fails as out of memory (the
 * store goes broken, as a real one does); 0 disarms.  Returns the old n. */
int  rl_install_fail_at(int n);
/* Test hook: fn(ctx) runs right after every run read made with no lock
 * (rl_get, rl_install, rl_forget), before what follows it; NULL
 * disarms. */
void rl_run_read_hook(void (*fn)(void *ctx), void *ctx);
/* The installed manifest's flush boundary (0 when not attached), and the
 * rows in the nursery. */
uint64_t rl_boundary(const rowlog_t *rl);
/* 1 once rl_attach gave the store a manifest. */
int  rl_attached(const rowlog_t *rl);
/* 1 once the attached manifest fail-stopped (mf_failed). */
int  rl_manifest_failed(const rowlog_t *rl);
/* mf_sweep of the attached manifest (none: a no-op). */
void rl_sweep(rowlog_t *rl);
uint64_t rl_nursery_rows(rowlog_t *rl);
/* Runs of the attached manifest (0 when not attached). */
uint32_t rl_runs(rowlog_t *rl);

/* The id of the attached run whose pages are buffer-manager file `file`
 * (RUN_FILE), or 0 if none is: it names a damaged run page's file. */
uint64_t rl_run_of_file(rowlog_t *rl, uint16_t file);

/* Versions held, and record bytes held (frame memory, approximately). */
uint64_t rl_rows(const rowlog_t *rl);
uint64_t rl_bytes(const rowlog_t *rl);

/* 1 once an install ran out of memory, or rl_set_broken: the store may
 * miss a committed version, and every read fails from then on. */
int  rl_broken(const rowlog_t *rl);
void rl_set_broken(rowlog_t *rl);

#ifdef __cplusplus
}
#endif

#endif /* SQLXTC_ROWLOG_H */
