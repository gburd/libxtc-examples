/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/rowlog.c
 *	The row log's current-version store.  See rowlog.h.
 *
 *	The keydir's delta maps each RID to a frame number; the frame table
 *	here maps the number to the frame.  The table is a fixed directory
 *	of chunks of RL_CHUNK slots, allocated as they fill and never moved,
 *	so a slot's address is stable.  Free numbers go on a free list.
 *
 *	The keydir's resident map is not used: phase (b) has no row cache,
 *	so every resident row is a delta row, and the delta answers both
 *	point reads (kd_delta_get) and ordered walks (kd_delta_next).
 */

#include "rowlog.h"

#include "keydir.h"

#include "xtc.h"
#include "xtc_atomic.h"
#include "xtc_proc.h"
#include "xtc_rcu.h"
#include "xtc_sync.h"

#include <string.h>

#define RL_STRIPES 1024u
#define RL_CHUNK   4096u
#define RL_DIR     65536u            /* chunks: 2^28 frames at most */

/* One version, immutable once installed. */
typedef struct rl_frame {
	uint32_t tid;
	int64_t  rid;
	uint64_t ts;
	uint8_t  flags;
	uint32_t len;
	uint8_t  rec[];
} rl_frame_t;

struct rowlog {
	keydir_t     *kd;
	xtc_amutex_t *st[RL_STRIPES];    /* per-RID install / read lock */
	xtc_amutex_t *fl;                /* the frame table's free list */
	rl_frame_t  **dir[RL_DIR];       /* frame number -> frame */
	uint32_t      nchunks;
	uint32_t      next;              /* the next never-used number */
	uint32_t     *free;              /* free numbers */
	uint32_t      nfree, capfree;
	uint64_t      rows, bytes;
	int           broken;
};

/* The stripe of a RID. */
static xtc_amutex_t *
rl_stripe(rowlog_t *rl, uint32_t tid, int64_t rid)
{
	uint64_t x = (uint64_t)rid * 0x9E3779B97F4A7C15ull ^ tid;

	x ^= x >> 31;
	return rl->st[x & (RL_STRIPES - 1u)];
}

/* Lock / unlock with cancellation masked: a kill delivered while the
 * lock is held would leave it held for good. */
static void
rl_lock(xtc_amutex_t *m)
{
	(void)xtc_mask_enter();
	(void)xtc_amutex_lock(m, -1);
}

static void
rl_unlock(xtc_amutex_t *m)
{
	(void)xtc_amutex_unlock(m);
	(void)xtc_mask_leave();
}

/* The slot of frame number n (n >= 1, below rl->next). */
static rl_frame_t **
rl_slot(rowlog_t *rl, uint32_t n)
{
	return &rl->dir[(n - 1u) / RL_CHUNK][(n - 1u) % RL_CHUNK];
}

/* Take a free frame number for f: 0 when the table is full or out of
 * memory. */
static uint32_t
rl_num_take(rowlog_t *rl, rl_frame_t *f)
{
	uint32_t n = 0;

	rl_lock(rl->fl);
	if (rl->nfree > 0) {
		n = rl->free[--rl->nfree];
	} else if (rl->next <= RL_DIR * RL_CHUNK) {
		if ((rl->next - 1u) / RL_CHUNK == rl->nchunks) {
			rl_frame_t **c = xtc_calloc(RL_CHUNK,
			    sizeof(rl_frame_t *));
			if (c != NULL) {
				xtc_atomic_store_ptr(&rl->dir[rl->nchunks], c,
				    xtc_mo_release);
				rl->nchunks++;
			}
		}
		if ((rl->next - 1u) / RL_CHUNK < rl->nchunks)
			n = rl->next++;
	}
	if (n != 0)
		xtc_atomic_store_ptr(rl_slot(rl, n), f, xtc_mo_release);
	rl_unlock(rl->fl);
	return n;
}

/* Free frame number n and its frame. */
static void
rl_num_put(rowlog_t *rl, uint32_t n)
{
	rl_frame_t *f;
	uint32_t *nf;

	rl_lock(rl->fl);
	f = *rl_slot(rl, n);
	xtc_atomic_store_ptr(rl_slot(rl, n), NULL, xtc_mo_release);
	if (rl->nfree == rl->capfree) {
		uint32_t cap = rl->capfree ? rl->capfree * 2u : 1024u;
		if ((nf = xtc_realloc(rl->free, cap * sizeof *nf)) != NULL) {
			rl->free = nf;
			rl->capfree = cap;
		}
	}
	/* A number that cannot be listed is lost, never reused twice. */
	if (rl->nfree < rl->capfree)
		rl->free[rl->nfree++] = n;
	if (f != NULL) {
		xtc_atomic_fetch_sub_u64(&rl->rows, 1, xtc_mo_relaxed);
		xtc_atomic_fetch_sub_u64(&rl->bytes, f->len, xtc_mo_relaxed);
	}
	rl_unlock(rl->fl);
	xtc_free(f);
}

/* The frame number n's frame.  The caller holds the RID's stripe and
 * took n from the delta: the frame was stored (with release, by
 * rl_num_take) before the delta named it, and only a holder of that
 * stripe frees it, so the read needs no lock. */
static rl_frame_t *
rl_frame(rowlog_t *rl, uint32_t n)
{
	rl_frame_t **c;

	if (n == 0 || (n - 1u) / RL_CHUNK >= RL_DIR)
		return NULL;
	c = xtc_atomic_load_ptr(&rl->dir[(n - 1u) / RL_CHUNK], xtc_mo_acquire);
	return c == NULL ? NULL :
	    xtc_atomic_load_ptr(&c[(n - 1u) % RL_CHUNK], xtc_mo_acquire);
}

int
rl_create(rowlog_t **out)
{
	rowlog_t *rl;
	uint32_t i;

	if ((rl = xtc_calloc(1, sizeof *rl)) == NULL)
		return XTC_E_NOMEM;
	rl->next = 1;
	if (kd_create(16, &rl->kd) != XTC_OK ||
	    xtc_amutex_create(&rl->fl) != XTC_OK)
		goto fail;
	for (i = 0; i < RL_STRIPES; i++)
		if (xtc_amutex_create(&rl->st[i]) != XTC_OK)
			goto fail;
	*out = rl;
	return XTC_OK;
fail:
	rl_destroy(rl);
	return XTC_E_NOMEM;
}

void
rl_destroy(rowlog_t *rl)
{
	uint32_t i, j;

	if (rl == NULL)
		return;
	/* Delta nodes a delete retired are freed at an RCU grace period,
	 * and libxtc frees at the second synchronize after the retire. */
	xtc_rcu_synchronize();
	xtc_rcu_synchronize();
	for (i = 0; i < rl->nchunks; i++) {
		for (j = 0; j < RL_CHUNK; j++)
			xtc_free(rl->dir[i][j]);
		xtc_free(rl->dir[i]);
	}
	for (i = 0; i < RL_STRIPES; i++)
		if (rl->st[i] != NULL)
			xtc_amutex_destroy(rl->st[i]);
	if (rl->fl != NULL)
		xtc_amutex_destroy(rl->fl);
	kd_destroy(rl->kd);
	xtc_free(rl->free);
	xtc_free(rl);
}

/* The RID's current frame number, or 0 (RCU read-side taken here). */
static uint32_t
rl_cur(rowlog_t *rl, uint32_t tid, int64_t rid)
{
	uint32_t n = 0;

	xtc_rcu_read_lock();
	if (!kd_delta_get(rl->kd, tid, rid, &n))
		n = 0;
	xtc_rcu_read_unlock();
	return n;
}

int
rl_install(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t ts,
    uint8_t flags, const void *rec, uint32_t len, uint64_t expect)
{
	xtc_amutex_t *m = rl_stripe(rl, tid, rid);
	rl_frame_t *f, *old;
	uint32_t n, cur, rep = 0;
	uint64_t held;
	int rc;

	if (ts == 0)
		return XTC_E_INVAL;
	if ((f = xtc_malloc(sizeof *f + len)) == NULL)
		goto oom;
	f->tid = tid;
	f->rid = rid;
	f->ts = ts;
	f->flags = flags;
	f->len = len;
	if (len > 0)
		memcpy(f->rec, rec, len);
	rl_lock(m);
	cur = rl_cur(rl, tid, rid);
	old = cur != 0 ? rl_frame(rl, cur) : NULL;
	held = old != NULL ? old->ts : 0;
	if (expect == RL_NEWER ? held >= ts : held != expect) {
		rl_unlock(m);
		xtc_free(f);
		return 0;
	}
	if ((n = rl_num_take(rl, f)) == 0) {
		rl_unlock(m);
		xtc_free(f);
		goto oom;
	}
	xtc_atomic_fetch_add_u64(&rl->rows, 1, xtc_mo_relaxed);
	xtc_atomic_fetch_add_u64(&rl->bytes, len, xtc_mo_relaxed);
	rc = kd_delta_put(rl->kd, tid, rid, n, &rep);
	rl_unlock(m);
	if (rc != XTC_OK) {
		rl_num_put(rl, n);
		goto oom;
	}
	/* The replaced frame is in no delta now.  A reader that took its
	 * number from the delta did so under the stripe and finished its
	 * copy before the lock came to us, so it can go. */
	if (rep != 0)
		rl_num_put(rl, rep);
	return 1;
oom:
	rl_set_broken(rl);
	return XTC_E_NOMEM;
}

/* The smallest rowid >= from of table tid in the delta: 1 and *rid. */
static int
rl_succ(rowlog_t *rl, uint32_t tid, int64_t from, int64_t *rid)
{
	uint32_t t = tid, n;
	int64_t r = from;
	int hit;

	xtc_rcu_read_lock();
	hit = kd_delta_next(rl->kd, 0, &t, &r, &n) && t == tid;
	xtc_rcu_read_unlock();
	if (hit)
		*rid = r;
	return hit;
}

int
rl_forget(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t ts)
{
	xtc_amutex_t *m = rl_stripe(rl, tid, rid);
	rl_frame_t *f;
	uint32_t n;
	int hit = 0;

	rl_lock(m);
	if ((n = rl_cur(rl, tid, rid)) != 0 && (f = rl_frame(rl, n)) != NULL &&
	    f->ts == ts && (f->flags & RL_F_DELETED) &&
	    kd_delta_del(rl->kd, tid, rid, &n)) {
		rl_num_put(rl, n);
		hit = 1;
	}
	rl_unlock(m);
	return hit;
}

uint64_t
rl_drop_table(rowlog_t *rl, uint32_t tid)
{
	xtc_amutex_t *m;
	uint64_t n = 0;
	uint32_t f;
	int64_t r, from = INT64_MIN;

	while (rl_succ(rl, tid, from, &r)) {
		m = rl_stripe(rl, tid, r);
		rl_lock(m);
		if (kd_delta_del(rl->kd, tid, r, &f)) {
			rl_num_put(rl, f);
			n++;
		}
		rl_unlock(m);
		if (r == INT64_MAX)
			break;
		from = r + 1;
	}
	return n;
}

/* Copy frame f out (stripe held). */
static void
rl_copy(const rl_frame_t *f, rl_ver_t *v, void *buf, uint32_t cap)
{
	v->rid = f->rid;
	v->ts = f->ts;
	v->flags = f->flags;
	v->len = f->len;
	if (buf != NULL && cap > 0)
		memcpy(buf, f->rec, f->len < cap ? f->len : cap);
}

int
rl_get(rowlog_t *rl, uint32_t tid, int64_t rid, rl_ver_t *v, void *buf,
    uint32_t cap)
{
	xtc_amutex_t *m = rl_stripe(rl, tid, rid);
	rl_frame_t *f;
	uint32_t n;
	int hit = 0;

	if (rl_broken(rl))
		return XTC_E_IO;
	rl_lock(m);
	if ((n = rl_cur(rl, tid, rid)) != 0 && (f = rl_frame(rl, n)) != NULL &&
	    f->tid == tid && f->rid == rid) {
		rl_copy(f, v, buf, cap);
		hit = 1;
	}
	rl_unlock(m);
	return hit;
}


int
rl_next(rowlog_t *rl, uint32_t tid, int64_t from, rl_ver_t *v, void *buf,
    uint32_t cap)
{
	int64_t r;
	int rc;

	if (rl_broken(rl))
		return XTC_E_IO;
	/* A row found by the walk may be replaced before rl_get locks it:
	 * the get then returns the replacement, which is the row's current
	 * version, as a fresh walk would. */
	while (rl_succ(rl, tid, from, &r)) {
		if ((rc = rl_get(rl, tid, r, v, buf, cap)) != 0)
			return rc;
		if (r == INT64_MAX)
			break;
		from = r + 1;
	}
	return 0;
}

int
rl_prev(rowlog_t *rl, uint32_t tid, int64_t upto, int64_t *rid)
{
	int64_t lo, hi, mid, r;
	int have;

	if (rl_broken(rl))
		return XTC_E_IO;
	if (upto == INT64_MAX) {
		xtc_rcu_read_lock();
		have = kd_delta_max(rl->kd, 0, tid, rid);
		xtc_rcu_read_unlock();
		return have;
	}
	/* The delta has no predecessor query.  P(v) = "some rowid lies in
	 * [v, upto]" holds for every v up to the answer and for none past
	 * it, so binary-search the largest v with P(v): it is the answer. */
	if (!rl_succ(rl, tid, INT64_MIN, &r) || r > upto)
		return 0;
	lo = r;                          /* P(lo) */
	hi = upto;                       /* the answer is in [lo, hi] */
	while (lo < hi) {
		mid = lo + (int64_t)(((uint64_t)hi - (uint64_t)lo + 1u) / 2u);
		if (rl_succ(rl, tid, mid, &r) && r <= upto)
			lo = r;              /* r >= mid > old lo, and P(r) */
		else
			hi = mid - 1;
	}
	*rid = lo;
	return 1;
}

/* 1 if some table with an id in [from, below) holds a version. */
static int
rl_any_tid(rowlog_t *rl, uint32_t from, uint32_t below)
{
	uint32_t t = from, n;
	int64_t r = INT64_MIN;
	int hit;

	xtc_rcu_read_lock();
	hit = kd_delta_next(rl->kd, 0, &t, &r, &n) && t < below;
	xtc_rcu_read_unlock();
	return hit;
}

int
rl_max_tid(rowlog_t *rl, uint32_t below, uint32_t *tid)
{
	uint32_t lo = 0, hi, mid;

	if (rl_broken(rl))
		return XTC_E_IO;
	if (below == 0 || !rl_any_tid(rl, 0, below))
		return 0;
	/* The largest t < below with a version: P(t) = "some table in
	 * [t, below) holds one" is true up to the answer and false past it. */
	hi = below - 1u;
	while (lo < hi) {
		mid = lo + (hi - lo + 1u) / 2u;
		if (rl_any_tid(rl, mid, below))
			lo = mid;
		else
			hi = mid - 1u;
	}
	*tid = lo;
	return 1;
}

uint64_t
rl_rows(const rowlog_t *rl)
{
	return xtc_atomic_load_u64(&((rowlog_t *)rl)->rows, xtc_mo_relaxed);
}

uint64_t
rl_bytes(const rowlog_t *rl)
{
	return xtc_atomic_load_u64(&((rowlog_t *)rl)->bytes, xtc_mo_relaxed);
}

int
rl_broken(const rowlog_t *rl)
{
	return xtc_atomic_load_i32(&((rowlog_t *)rl)->broken, xtc_mo_acquire);
}

void
rl_set_broken(rowlog_t *rl)
{
	xtc_atomic_store_i32(&rl->broken, 1, xtc_mo_release);
}
