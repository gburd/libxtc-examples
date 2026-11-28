/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/keydir.h
 *	The row log's keydir (STORAGE_DESIGN 5): where is the current
 *	version of RID (tableid, rowid)?  Three parts (5.1):
 *
 *	  resident map  RID -> frame number for every resident row frame:
 *	                a striped open-addressing hash, lock-free readers
 *	                (a per-stripe sequence count), a short writer lock
 *	                per stripe that never parks, and a per-stripe
 *	                change counter for the miss-publish protocol (4.5,
 *	                5.4);
 *	  delta         the nursery: RID -> frame for rows committed since
 *	                the last flush, one ordered map (xtc_cskip) per
 *	                table, an active one taking writes and at most one
 *	                frozen one being flushed (9.2);
 *	  static stage  the runs (run.h), newest first, RCU-published.
 *
 *	A frame number is the caller's (the row cache, phase e); the keydir
 *	stores it and never interprets it.  0 is never a frame.
 *
 *	Readers of the delta and the run set must hold an xtc_rcu read-side
 *	(xtc_rcu_read_lock) across the call and across any use of what it
 *	returns; the resident map needs none.  Writers of the delta are
 *	serialized per table by xtc_cskip; kd_freeze and kd_runs_set are
 *	the flusher's and must not race each other.
 */

#ifndef SQLXTC_KEYDIR_H
#define SQLXTC_KEYDIR_H

#include <stddef.h>
#include <stdint.h>

#include "run.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct keydir keydir_t;

/* Create a keydir whose resident map holds up to `cap` entries (the row
 * cache's frame count; rounded up). */
int  kd_create(uint32_t cap, keydir_t **out);
/* NB: no reader or writer may be active; runs are not closed. */
void kd_destroy(keydir_t *kd);

/* ---- resident map ---- */

/* The frame of a resident RID: 1 and *frame, or 0.  Lock-free. */
int      kd_res_get(keydir_t *kd, uint32_t tid, int64_t rid, uint32_t *frame);

/* The change counter of RID's stripe: sample it before a miss reads
 * the durable copy (4.5). */
uint64_t kd_res_ver(keydir_t *kd, uint32_t tid, int64_t rid);

/* A commit installs RID's current frame: insert or replace, and bump
 * the stripe's change counter.  XTC_E_RESOURCE when the map is full. */
int      kd_res_put(keydir_t *kd, uint32_t tid, int64_t rid, uint32_t frame);

/*
 * A miss publishes the frame it filled, only if RID is still absent and
 * the stripe's change counter still equals `ver` (no commit or drop
 * changed an entry of the stripe since the reader sampled it).  1 if
 * published; 0 if not, with *cur the resident frame if one won the race
 * (0 if none: the counter moved, retry the miss).  Does not bump.
 */
int      kd_res_publish(keydir_t *kd, uint32_t tid, int64_t rid,
             uint32_t frame, uint64_t ver, uint32_t *cur);

/* Remove RID if its frame is `frame` (an eviction: bump = 0; a merge
 * that drops a tombstone: bump = 1).  1 if removed. */
int      kd_res_del(keydir_t *kd, uint32_t tid, int64_t rid, uint32_t frame,
             int bump);

/* Live entries in the resident map. */
uint32_t kd_res_count(keydir_t *kd);

/* ---- delta (the nursery) ---- */

/* A commit adds RID -> frame to the active delta (replacing).  If
 * replaced is not NULL it gets the frame the active delta held for the
 * RID before (0 if none): that frame is in no delta any more. */
int  kd_delta_put(keydir_t *kd, uint32_t tid, int64_t rid, uint32_t frame,
         uint32_t *replaced);

/* Remove RID from the active delta (a frozen one is the flush's and is
 * never changed).  1 with *frame the frame it mapped to, 0 if the
 * active delta does not hold it. */
int  kd_delta_del(keydir_t *kd, uint32_t tid, int64_t rid, uint32_t *frame);

/* RID in the active delta, then the frozen one.  RCU read-side held. */
int  kd_delta_get(keydir_t *kd, uint32_t tid, int64_t rid, uint32_t *frame);

/* RID in the active delta only, and in the frozen one only.  RCU
 * read-side held. */
int  kd_delta_get_active(keydir_t *kd, uint32_t tid, int64_t rid,
         uint32_t *frame);
int  kd_delta_get_frozen(keydir_t *kd, uint32_t tid, int64_t rid,
         uint32_t *frame);

/* Rows in the active delta. */
uint64_t kd_delta_rows(keydir_t *kd);

/*
 * Freeze the active delta for a flush and start an empty one.
 * XTC_E_AGAIN while a frozen delta exists (back-pressure, 9.2).  If
 * at_freeze is not NULL it runs at the switch, while no commit is
 * between the start and the end of a kd_delta_put; it must not park or
 * call into the keydir.  The flush boundary is not computed there: see
 * kd_flush_boundary.
 */
int  kd_freeze(keydir_t *kd, void (*at_freeze)(void *ctx), void *ctx);

/*
 * The flush boundary B (STORAGE_DESIGN 9.2 step 2): the minimum of the
 * WAL addresses entry_wa[0..n) that the commits in flight recorded when
 * they entered the registry (0: an unused slot), or wal_end when none is
 * in flight.  Every commit whose frame is below B finished its
 * kd_delta_put before the freeze.  Phase (b) callers then take the
 * minimum with the steal low-water mark before wal_set_release.
 * NB: B is computed BEFORE kd_freeze, in one step under the in-flight
 * registry's lock: the entries and wal_end_wa() are both read while
 * that lock is held (the lock may park; this runs on the flusher, not
 * in at_freeze).  A commit links its entry, with wal_end_wa() recorded,
 * under that same lock before its wal_commit_wa, and leaves only after
 * its kd_delta_put.  Then a commit with a frame below B was not in the
 * registry at the read (B would be at or below its entry, which is at
 * or below its frame) and did not enter after it (its frame would be
 * at or past that WAL end): it had left, so its put came before the
 * switch and is in the frozen delta.  Reading the two at different
 * times is unsound: a commit that enters and writes in between is in
 * neither the copy nor past the earlier end.  So is reading after the
 * switch: a commit that put into the new delta and left meanwhile is
 * below the later end.
 */
uint64_t kd_flush_boundary(const uint64_t *entry_wa, uint32_t n,
             uint64_t wal_end);

/* 1 while a frozen delta exists. */
int  kd_has_frozen(keydir_t *kd);

/*
 * Walk a delta in (tableid, rowid) order from the first RID >= (tid,
 * rid): 1 with the RID and frame, 0 at the end.  frozen = 1 walks the
 * frozen delta (the flush), 0 the active one (a scan).  RCU read-side
 * held.  Each call is a fresh lookup, so it may run across parks.
 */
int  kd_delta_next(keydir_t *kd, int frozen, uint32_t *tid, int64_t *rid,
         uint32_t *frame);

/*
 * The largest rowid of table tid in a delta (frozen = 1: the frozen one,
 * 0: the active one): 1 with *rid, 0 if the delta holds no row of the
 * table.  RCU read-side held.
 */
int  kd_delta_max(keydir_t *kd, int frozen, uint32_t tid, int64_t *rid);

/* Drop the frozen delta once its rows are in an installed run; its
 * memory is retired through RCU. */
void kd_drop_frozen(keydir_t *kd);

/* ---- static stage ---- */

/* Publish the run set, newest first (the array is copied).  The old set
 * is retired through RCU; the run_t objects stay the caller's. */
int  kd_runs_set(keydir_t *kd, run_t *const *runs, uint32_t n);

/* The published run set, newest first: *n runs at the returned array.
 * RCU read-side held (the array and the runs stay valid inside it). */
run_t *const *kd_runs_get(keydir_t *kd, uint32_t *n);

/* ---- views ---- */

/*
 * The sources a row-log iterator walks: the active delta, the frozen one
 * and the run set, as one capture.  The keydir's generation moves after
 * a freeze, a frozen delta's drop or a new run set is stored, and before
 * the old object is retired.  So a caller that, inside a later read-side,
 * reads kd_view_gen() equal to v->gen knows no pointer of the capture has
 * been retired before that read-side began: every one is live in it.
 * Once it differs the capture must be taken again, never used (a retired
 * delta may be freed at the next grace period).  RCU read-side held
 * across kd_view_get and across every use.
 */
struct kd_delta;
typedef struct kd_view {
	uint64_t          gen;
	struct kd_delta  *d[2];       /* 0: the active delta, 1: the frozen one */
	run_t *const     *runs;       /* newest first */
	uint32_t          nruns;
} kd_view_t;

uint64_t kd_view_gen(keydir_t *kd);
void     kd_view_get(keydir_t *kd, kd_view_t *v);
/* The smallest rowid >= from of table tid in delta k of the view: 1 with
 * *rid and its frame number in *frame (frame may be NULL), 0 if none. */
int      kd_view_next(const kd_view_t *v, int k, uint32_t tid, int64_t from,
             int64_t *rid, uint32_t *frame);

/* ---- lookup (5.5) ---- */

typedef struct kd_loc {
	int      kind;              /* KD_NONE, KD_FRAME, KD_RUN */
	uint32_t frame;             /* KD_FRAME */
	run_t   *run;               /* KD_RUN */
	uint64_t rank;
	uint32_t page;
} kd_loc_t;

#define KD_NONE  0
#define KD_FRAME 1
#define KD_RUN   2

/*
 * Where RID's current version is: the resident map, else the newest run
 * holding it.  XTC_OK (out->kind KD_NONE if nowhere), or XTC_E_IO from
 * a damaged run.  RCU read-side held (out->run is valid inside it).
 */
int  kd_lookup(keydir_t *kd, uint32_t tid, int64_t rid, kd_loc_t *out);

#ifdef __cplusplus
}
#endif

#endif /* SQLXTC_KEYDIR_H */
