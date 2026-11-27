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
#include "manifest.h"

#include "xtc.h"
#include "xtc_atomic.h"
#include "xtc_proc.h"
#include "xtc_rcu.h"
#include "xtc_sync.h"
#include "sx_dst.h"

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
	manifest_t   *mf;               /* rl_attach: the durable stage */
	uint32_t     *drop;             /* tables dropped (sorted), whose rows
	                                 * runs may still hold */
	uint32_t      ndrop, capdrop;
	uint32_t     *frz;              /* the frozen delta's frames, to free
	                                 * once its run is installed */
	uint32_t      nfrz, capfrz;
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
	mf_close(rl->mf);                /* it publishes into rl's keydir */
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
	xtc_free(rl->drop);
	xtc_free(rl->frz);
	xtc_free(rl);
}

/* The RID's frame number in the active delta (frozen = 0) or in either
 * delta, active first (frozen = 1), or 0 (RCU read-side taken here). */
static uint32_t
rl_cur2(rowlog_t *rl, uint32_t tid, int64_t rid, int frozen)
{
	uint32_t n = 0;

	xtc_rcu_read_lock();
	if (frozen ? !kd_delta_get(rl->kd, tid, rid, &n) :
	    !kd_delta_get_active(rl->kd, tid, rid, &n))
		n = 0;
	xtc_rcu_read_unlock();
	return n;
}

static uint32_t
rl_cur(rowlog_t *rl, uint32_t tid, int64_t rid)
{
	return rl_cur2(rl, tid, rid, 1);
}

/* 1 if table tid was dropped (rl_drop_table): its rows left in the
 * frozen delta or in runs are not current versions (its id is never
 * handed out again).  One load while nothing was dropped. */
static int
rl_dropped(rowlog_t *rl, uint32_t tid)
{
	uint32_t lo = 0, hi, m;
	int hit;

	if (xtc_atomic_load_u32(&rl->ndrop, xtc_mo_acquire) == 0)
		return 0;
	rl_lock(rl->fl);
	hi = rl->ndrop;
	while (lo < hi) {
		m = lo + (hi - lo) / 2u;
		if (rl->drop[m] < tid)
			lo = m + 1u;
		else
			hi = m;
	}
	hit = lo < rl->ndrop && rl->drop[lo] == tid;
	rl_unlock(rl->fl);
	return hit;
}

/*
 * The RID's newest version in the runs: 1 with *v and its record, 0 if
 * no run holds it, or XTC_E_IO.  v and buf NULL ask only whether a run
 * holds it.  The caller holds NO stripe: the read may wait for a run
 * page from disk, and a stripe held across that wait made every reader
 * and writer of the stripe's rows wait for it (REVIEW-phaseb B1, B2).
 * The caller decides what the copy is worth (rl_get, rl_install's
 * rl_run_check, rl_forget's recheck of its tombstone).  Masked: a kill
 * inside the RCU read-side would leave the read-side held for good.
 */
static int
rl_run_get(rowlog_t *rl, uint32_t tid, int64_t rid, rl_ver_t *v, void *buf,
    uint32_t cap)
{
	static uint8_t none[1];
	kd_loc_t loc;
	run_row_t row;
	int rc;

	if (rl->mf == NULL)
		return 0;
	(void)xtc_mask_enter();
	xtc_rcu_read_lock();
	rc = kd_lookup(rl->kd, tid, rid, &loc);
	if (rc == XTC_OK && loc.kind == KD_RUN)
		rc = run_read(loc.run, loc.page, tid, rid, &row,
		    buf != NULL ? buf : (void *)none, buf != NULL ? cap : 0);
	else if (rc == XTC_OK)
		rc = XTC_E_NOTFOUND;
	xtc_rcu_read_unlock();
	(void)xtc_mask_leave();
	if (rc == XTC_E_NOTFOUND)
		return 0;
	if (rc != XTC_OK)
		return XTC_E_IO;
	if (v == NULL)
		return 1;
	v->rid = rid;
	v->ts = row.commit_ts;
	v->flags = row.flags & RUN_F_DELETED ? RL_F_DELETED : 0;
	v->len = row.len;
	return 1;
}

static void (*g_run_hook)(void *ctx);   /* test hook: rl_run_read_hook */
static void *g_run_hook_ctx;

void
rl_run_read_hook(void (*fn)(void *ctx), void *ctx)
{
	xtc_atomic_store_ptr(&g_run_hook_ctx, ctx, xtc_mo_relaxed);
	xtc_atomic_store_ptr(&g_run_hook, fn, xtc_mo_release);
}

/*
 * The window right after a run read made with no stripe held
 * (rl_run_get), before the caller acts on it.  Under the simulator with
 * buggify on, park 1 to 5 ms (virtual) on the site's seeded coin, so
 * installs and flushes of the RID run inside it (DST pessimal point
 * "rowlog.run.unlocked").  Then the test hook, if one is set.  Two
 * relaxed loads in production.
 */
static void
rl_run_window(void)
{
	void (*fn)(void *);

	if (XTC_SIM_BUGGIFY("rowlog.run.unlocked") &&
	    xtc_sim_buggify_fault(300) && !xtc_pid_is_none(xtc_self()))
		(void)xtc_proc_sleep((int64_t)(1000 +
		    (int64_t)xtc_sim_rand(4000)) * 1000);
	if ((fn = xtc_atomic_load_ptr(&g_run_hook, xtc_mo_acquire)) != NULL)
		fn(xtc_atomic_load_ptr(&g_run_hook_ctx, xtc_mo_relaxed));
}

/*
 * rl_install's revalidation, under the RID's stripe: 1 if the run copy
 * read since the keydir's generation was gen is still the RID's current
 * version, else 0 and the install looks again.  A newer version reaches
 * a RID that no delta holds only through a delta install, which the
 * first test sees, or through a flush that moves one from the frozen
 * delta into a new run, which moves the generation (the freeze, the run
 * set's install and the frozen delta's drop each do).  The stripe then
 * keeps the version current until the install is done.
 */
static int
rl_run_check(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t gen)
{
	return rl_cur(rl, tid, rid) == 0 && kd_view_gen(rl->kd) == gen;
}

static int g_install_failat;  /* test hook: the install to fail, 1-based */

int
rl_install_fail_at(int n)
{
	return xtc_atomic_exchange_i32(&g_install_failat, n, xtc_mo_relaxed);
}

/* Should this install fail as out of memory (rl_install_fail_at)? */
static int
rl_install_fault(void)
{
	return xtc_atomic_load_i32(&g_install_failat, xtc_mo_relaxed) > 0 &&
	    xtc_atomic_fetch_sub_i32(&g_install_failat, 1, xtc_mo_relaxed) == 1;
}

int
rl_install(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t ts,
    uint8_t flags, const void *rec, uint32_t len, uint64_t expect)
{
	xtc_amutex_t *m = rl_stripe(rl, tid, rid);
	rl_frame_t *f, *old;
	rl_ver_t rv;
	uint32_t n, cur, rep = 0;
	uint64_t held = 0, gen;
	int rc;

	if (ts == 0)
		return XTC_E_INVAL;
	if (rl_install_fault() || (f = xtc_malloc(sizeof *f + len)) == NULL)
		goto oom;
	f->tid = tid;
	f->rid = rid;
	f->ts = ts;
	f->flags = flags;
	f->len = len;
	if (len > 0)
		memcpy(f->rec, rec, len);
	rl_lock(m);
	/* The version held: either delta's frame, else a run's copy, read
	 * with the stripe released and revalidated (rl_run_check). */
	for (;;) {
		gen = kd_view_gen(rl->kd);
		if ((cur = rl_cur(rl, tid, rid)) != 0) {
			/* Under the stripe a delta's number names this RID's
			 * frame: only a holder of the stripe frees it. */
			if ((old = rl_frame(rl, cur)) == NULL) {
				rl_unlock(m);
				xtc_free(f);
				rl_set_broken(rl);
				return XTC_E_IO;
			}
			held = old->ts;
			break;
		}
		rl_unlock(m);
		rc = rl_run_get(rl, tid, rid, &rv, NULL, 0);
		rl_run_window();
		if (rc < 0) {
			xtc_free(f);
			rl_set_broken(rl);
			return rc;
		}
		rl_lock(m);
		if (rl_run_check(rl, tid, rid, gen)) {
			held = rc == 1 ? rv.ts : 0;
			break;
		}
	}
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
	/* kd_delta_put replaces only in the ACTIVE delta: a frozen delta's
	 * frame is the flush's until its run is installed. */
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

/* The smallest rowid >= from of table tid in the active delta (frozen
 * 0) or the frozen one (frozen 1): 1 and *rid. */
static int
rl_dsucc(rowlog_t *rl, int frozen, uint32_t tid, int64_t from, int64_t *rid)
{
	uint32_t t = tid, n;
	int64_t r = from;
	int hit;

	xtc_rcu_read_lock();
	hit = kd_delta_next(rl->kd, frozen, &t, &r, &n) && t == tid;
	xtc_rcu_read_unlock();
	if (hit)
		*rid = r;
	return hit;
}

/*
 * The smallest rowid >= from (dir > 0) or the largest <= from (dir < 0)
 * that any layer holds for table tid: 1 with *rid, 0 if none, XTC_E_IO.
 * The deltas answer a predecessor by a binary search over successor
 * probes (dpred); the runs by run_seek.
 */
static int rl_dpred(rowlog_t *rl, int frozen, uint32_t tid, int64_t upto,
    int64_t *rid);

static int
rl_seek(rowlog_t *rl, uint32_t tid, int64_t from, int dir, int64_t *rid)
{
	run_t *const *runs;
	uint32_t nr = 0, i;
	int64_t r, best = 0;
	int have = 0, k, rc = 0;

	if (rl_dropped(rl, tid))
		return 0;
	for (k = 0; k < 2; k++) {
		if (dir > 0 ? rl_dsucc(rl, k, tid, from, &r) :
		    rl_dpred(rl, k, tid, from, &r)) {
			if (!have || (dir > 0 ? r < best : r > best))
				best = r;
			have = 1;
		}
	}
	if (rl->mf != NULL) {
		xtc_rcu_read_lock();
		runs = kd_runs_get(rl->kd, &nr);
		for (i = 0; i < nr; i++) {
			rc = run_seek(runs[i], tid, from, dir, &r);
			if (rc == XTC_E_NOTFOUND)
				continue;
			if (rc != XTC_OK)
				break;
			if (!have || (dir > 0 ? r < best : r > best))
				best = r;
			have = 1;
		}
		xtc_rcu_read_unlock();
		if (rc != XTC_OK && rc != XTC_E_NOTFOUND)
			return XTC_E_IO;
	}
	if (have)
		*rid = best;
	return have;
}

/* The active delta's successor (the dropped-table walk). */
static int
rl_succ(rowlog_t *rl, uint32_t tid, int64_t from, int64_t *rid)
{
	return rl_dsucc(rl, 0, tid, from, rid);
}

/* Under the RID's stripe: the active delta's frame number for the RID
 * if it is the tombstone at ts and the frozen delta does not hold the
 * RID, else 0. */
static uint32_t
rl_forgettable(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t ts)
{
	rl_frame_t *f;
	uint32_t n;
	int frz;

	if ((n = rl_cur2(rl, tid, rid, 0)) == 0 ||
	    (f = rl_frame(rl, n)) == NULL || f->ts != ts ||
	    !(f->flags & RL_F_DELETED))
		return 0;
	xtc_rcu_read_lock();
	frz = kd_delta_get_frozen(rl->kd, tid, rid, NULL);
	xtc_rcu_read_unlock();
	return frz ? 0 : n;
}

int
rl_forget(rowlog_t *rl, uint32_t tid, int64_t rid, uint64_t ts)
{
	xtc_amutex_t *m = rl_stripe(rl, tid, rid);
	uint32_t n;
	int inrun, hit = 0;

	/* Only a tombstone in the active delta alone: one hiding an older
	 * copy in the frozen delta or a run must stay, or that copy would
	 * come back.  Whether a run holds the RID is read with the stripe
	 * released (it may wait for a run page), then the tombstone is
	 * checked again.  That is enough: a run gains a copy of the RID only
	 * from a flush of a frozen delta holding it, and either the frozen
	 * delta held it already (the first check refuses) or the freeze
	 * moved this tombstone out of the active delta (the second does). */
	rl_lock(m);
	for (;;) {
		if ((n = rl_forgettable(rl, tid, rid, ts)) == 0)
			break;
		rl_unlock(m);
		inrun = rl_run_get(rl, tid, rid, NULL, NULL, 0);
		rl_run_window();
		rl_lock(m);
		if (inrun != 0)
			break;             /* a run copy (or a read error): keep it */
		/* planted 144 acts on the tombstone it saw before the read: a
		 * re-INSERT of the rowid in the window is forgotten with it */
		if (!XTC_DST_BUG(XTC_DST_BUG_FORGETRACE) &&
		    rl_forgettable(rl, tid, rid, ts) != n)
			continue;          /* it changed meanwhile: look again */
		if (kd_delta_del(rl->kd, tid, rid, &n)) {
			rl_num_put(rl, n);
			hit = 1;
		}
		break;
	}
	rl_unlock(m);
	return hit;
}

uint64_t
rl_forget_table(rowlog_t *rl, uint32_t tid, uint64_t horizon,
    int64_t keep_above)
{
	xtc_amutex_t *m;
	rl_frame_t *f;
	uint64_t n = 0, ts;
	uint32_t fr;
	int64_t r, from = INT64_MIN;
	int dead;

	/* Only the active delta can hold a tombstone rl_forget would drop
	 * (one over a frozen or run copy stays), so walk it alone: the walk
	 * is O(nursery), not O(table).  Each candidate is read under its
	 * stripe and handed to rl_forget, which checks it again. */
	while (rl_succ(rl, tid, from, &r)) {
		dead = 0;
		ts = 0;
		if (r <= keep_above) {
			m = rl_stripe(rl, tid, r);
			rl_lock(m);
			if ((fr = rl_cur2(rl, tid, r, 0)) != 0 &&
			    (f = rl_frame(rl, fr)) != NULL &&
			    (f->flags & RL_F_DELETED) && f->ts <= horizon) {
				dead = 1;
				ts = f->ts;
			}
			rl_unlock(m);
		}
		if (dead)
			n += (uint64_t)rl_forget(rl, tid, r, ts);
		if (r == INT64_MAX)
			break;
		from = r + 1;
	}
	return n;
}

uint64_t
rl_drop_table(rowlog_t *rl, uint32_t tid)
{
	xtc_amutex_t *m;
	uint64_t n = 0;
	uint32_t f, *nv, i;
	int64_t r, from = INT64_MIN;

	/* Mark it first: from here a run's copy of its rows is not read. */
	rl_lock(rl->fl);
	for (i = 0; i < rl->ndrop && rl->drop[i] < tid; i++)
		;
	if (i == rl->ndrop || rl->drop[i] != tid) {
		if (rl->ndrop == rl->capdrop) {
			uint32_t cap = rl->capdrop ? rl->capdrop * 2u : 16u;
			if ((nv = xtc_realloc(rl->drop, cap * sizeof *nv)) != NULL) {
				rl->drop = nv;
				rl->capdrop = cap;
			}
		}
		if (rl->ndrop < rl->capdrop) {
			memmove(rl->drop + i + 1, rl->drop + i,
			    (rl->ndrop - i) * sizeof *rl->drop);
			rl->drop[i] = tid;
			xtc_atomic_store_u32(&rl->ndrop, rl->ndrop + 1u,
			    xtc_mo_release);
		} else {
			rl->broken = 1;      /* cannot hide the runs' rows */
		}
	}
	rl_unlock(rl->fl);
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

/*
 * A delta row the scan iterator met, frame number n from its cursor: the
 * RID's current version, as rl_get returns it.  Under the RID's stripe,
 * the frame is the current one if the delta still names n for the RID
 * (only a holder of the stripe frees a frame or replaces a delta entry,
 * so a match means the frame is live and current); one delta lookup,
 * not rl_get's two.  On a mismatch (a newer install, a flush that moved
 * the row into a run, GC's forget) the row is read as rl_get reads it.
 */
static int
rl_get_delta(rowlog_t *rl, uint32_t tid, int64_t rid, uint32_t n,
    rl_ver_t *v, void *buf, uint32_t cap)
{
	xtc_amutex_t *m = rl_stripe(rl, tid, rid);
	rl_frame_t *f;

	rl_lock(m);
	if (rl_cur(rl, tid, rid) == n && (f = rl_frame(rl, n)) != NULL &&
	    f->tid == tid && f->rid == rid) {
		rl_copy(f, v, buf, cap);
		rl_unlock(m);
		return 1;
	}
	rl_unlock(m);
	return rl_get(rl, tid, rid, v, buf, cap);
}

int
rl_get(rowlog_t *rl, uint32_t tid, int64_t rid, rl_ver_t *v, void *buf,
    uint32_t cap)
{
	xtc_amutex_t *m = rl_stripe(rl, tid, rid);
	rl_frame_t *f;
	uint32_t n;
	int hit;

	if (rl_broken(rl))
		return XTC_E_IO;
	if (rl_dropped(rl, tid))
		return 0;
	for (;;) {
		/* No delta holds the RID: read the run copy with no lock (it
		 * may wait for a run page from disk).  No recheck is needed:
		 * the copy found was current when this test passed, because a
		 * newer version is in a delta or in a newer run, and until
		 * phase (d)'s merge the run set only gains runs, so the lookup
		 * after the test sees every run that held one then.  The read
		 * is linearized at the test. */
		if (rl_cur(rl, tid, rid) == 0) {
			hit = rl_run_get(rl, tid, rid, v, buf, cap);
			rl_run_window();
			if (hit < 0)
				rl_set_broken(rl);
			return hit;
		}
		/* A delta's frame is copied under the stripe: only a holder of
		 * the stripe frees it, so the number names this RID's frame.
		 * None now (a flush moved it into a run): look again. */
		rl_lock(m);
		if ((n = rl_cur(rl, tid, rid)) != 0) {
			f = rl_frame(rl, n);
			if (f == NULL || f->tid != tid || f->rid != rid) {
				rl_unlock(m);
				rl_set_broken(rl);
				return XTC_E_IO;
			}
			rl_copy(f, v, buf, cap);
			rl_unlock(m);
			return 1;
		}
		rl_unlock(m);
	}
}

int
rl_next(rowlog_t *rl, uint32_t tid, int64_t from, rl_ver_t *v, void *buf,
    uint32_t cap)
{
	int64_t r;
	int rc;

	if (rl_broken(rl))
		return XTC_E_IO;
	/* A row found by the seek may be replaced before rl_get locks it:
	 * the get then returns the replacement, which is the row's current
	 * version, as a fresh walk would. */
	while ((rc = rl_seek(rl, tid, from, 1, &r)) == 1) {
		if ((rc = rl_get(rl, tid, r, v, buf, cap)) != 0)
			return rc;
		if (r == INT64_MAX)
			break;
		from = r + 1;
	}
	return rc < 0 ? rc : 0;
}

/* ---- the scan iterator (rl_iter_*) ---- */

struct rl_iter {
	rowlog_t    *rl;
	uint32_t     tid;
	int64_t      hi;             /* rl_iter_bound: no rowid above it */
	int          pos;            /* the cursors are positioned at next */
	int          end;            /* past INT64_MAX: nothing follows */
	int64_t      next;           /* the `from` the cursors are at */
	kd_view_t    view;           /* the sources they were positioned in */
	int          dhave[2];       /* delta k has a head, dhead[k] */
	int64_t      dhead[2];
	uint32_t     dframe[2];      /* the head's frame number */
	run_cur_t  **rc;             /* one per run of the view, newest first */
	uint32_t     nrc, caprc;
};

int
rl_iter_open(rowlog_t *rl, uint32_t tid, rl_iter_t **out)
{
	rl_iter_t *it;

	if ((it = xtc_calloc(1, sizeof *it)) == NULL)
		return XTC_E_NOMEM;
	it->rl = rl;
	it->tid = tid;
	it->hi = INT64_MAX;
	*out = it;
	return XTC_OK;
}

void
rl_iter_bound(rl_iter_t *it, int64_t hi)
{
	it->hi = hi;
	it->pos = 0;                     /* position again under the bound */
}

void
rl_iter_close(rl_iter_t *it)
{
	uint32_t i;

	if (it == NULL)
		return;
	for (i = 0; i < it->caprc; i++)
		run_cur_free(it->rc[i]);
	xtc_free(it->rc);
	xtc_free(it);
}

/*
 * Position every cursor at the table's first rowid >= from in the
 * keydir's current sources.  RCU read-side held.  XTC_OK, XTC_E_NOMEM
 * or XTC_E_IO.
 */
static int
rl_iter_seek(rl_iter_t *it, int64_t from)
{
	run_cur_t **nv;
	uint32_t i, cap;
	int k, rc;

	it->pos = 0;
	kd_view_get(it->rl->kd, &it->view);
	if (it->rl->mf == NULL)
		it->view.nruns = 0;
	for (k = 0; k < 2; k++)
		it->dhave[k] = kd_view_next(&it->view, k, it->tid, from,
		    &it->dhead[k], &it->dframe[k]) && it->dhead[k] <= it->hi;
	if (it->view.nruns > it->caprc) {
		cap = it->view.nruns;
		if ((nv = xtc_realloc(it->rc, cap * sizeof *nv)) == NULL)
			return XTC_E_NOMEM;
		it->rc = nv;
		for (i = it->caprc; i < cap; i++)
			nv[i] = NULL;
		it->caprc = cap;
	}
	for (i = 0; i < it->view.nruns; i++) {
		if (it->rc[i] == NULL && run_cur_create(&it->rc[i]) != XTC_OK)
			return XTC_E_NOMEM;
		/* A run whose rows of the table all lie outside [from, hi]
		 * gets no position: no chunk is read, no page loaded. */
		if (!run_may_span(it->view.runs[i], it->tid, from, it->hi)) {
			run_cur_clear(it->rc[i]);
			continue;
		}
		rc = run_cur_seek(it->rc[i], it->view.runs[i], it->tid, from);
		if (rc != XTC_OK && rc != XTC_E_NOTFOUND)
			return rc == XTC_E_NOMEM ? rc : XTC_E_IO;
	}
	it->nrc = it->view.nruns;
	it->next = from;
	it->end = 0;
	it->pos = 1;
	return XTC_OK;
}

/*
 * Move every cursor at rowid r past it, and the iterator's position to
 * r + 1.  RCU read-side held.  XTC_OK or XTC_E_IO.
 */
static int
rl_iter_pass(rl_iter_t *it, int64_t r, uint32_t won)
{
	int64_t h;
	uint32_t i;
	int k, rc;

	/* Nothing follows the largest rowid: the next call seeks again. */
	if (r == INT64_MAX) {
		it->end = 1;
		it->pos = 0;
		return XTC_OK;
	}
	for (k = 0; k < 2; k++)
		if (it->dhave[k] && it->dhead[k] == r)
			it->dhave[k] = r < it->hi &&
			    kd_view_next(&it->view, k, it->tid, r + 1,
			    &it->dhead[k], &it->dframe[k]) && it->dhead[k] <= it->hi;
	for (i = 0; i < it->nrc; i++) {
		/* planted 116: a run keeps the row a newer source won */
		if (XTC_DST_BUG(XTC_DST_BUG_ITERDUP) &&
		    (won == UINT32_MAX || i > won))
			continue;
		if (!run_cur_head(it->rc[i], &h) || h != r)
			continue;
		/* At the bound the cursor stops: its next row, and the page
		 * it may be on, are past what the scan reads. */
		if (r >= it->hi) {
			run_cur_clear(it->rc[i]);
			continue;
		}
		if ((rc = run_cur_step(it->rc[i])) != XTC_OK &&
		    rc != XTC_E_NOTFOUND)
			return XTC_E_IO;
	}
	it->next = r + 1;
	return XTC_OK;
}

/*
 * One merge step: the smallest rowid any cursor holds.  1 with *r and
 * either *run (the newest run holding it, when no delta does) or
 * *run = UINT32_MAX and *frame (the newest delta's frame number for it),
 * 0 if no cursor holds a row.
 */
static int
rl_iter_min(const rl_iter_t *it, int64_t *r, uint32_t *run, uint32_t *frame)
{
	int64_t h, best = 0;
	uint32_t i, who = UINT32_MAX;
	int have = 0, k;

	/* The deltas first, the active one before the frozen one: on a tie
	 * the active delta's version is the newer, then a delta's over a
	 * run's. */
	*frame = 0;
	for (k = 0; k < 2; k++)
		if (it->dhave[k] && (!have || it->dhead[k] < best)) {
			best = it->dhead[k];
			*frame = it->dframe[k];
			have = 1;
		}
	/* Then the runs, newest first: only a strictly smaller rowid
	 * replaces, so a tie goes to the newer source. */
	for (i = 0; i < it->nrc; i++)
		if (run_cur_head(it->rc[i], &h) && h <= it->hi &&
		    (!have || h < best)) {
			best = h;
			who = i;
			have = 1;
		}
	*r = best;
	*run = who;
	return have;
}

int
rl_iter_next(rl_iter_t *it, int64_t from, rl_ver_t *v, void *buf,
    uint32_t cap)
{
	rowlog_t *rl = it->rl;
	run_row_t row;
	uint32_t run, frame;
	int64_t r;
	int rc, hit;

	if (rl_broken(rl))
		return XTC_E_IO;
	if (rl_dropped(rl, it->tid))
		return 0;
	for (;;) {
		/* Masked: a kill while a run page is read inside the RCU
		 * read-side would leave the read-side held for good. */
		(void)xtc_mask_enter();
		xtc_rcu_read_lock();
		rc = XTC_OK;
		if (!it->pos || from != it->next ||
		    kd_view_gen(rl->kd) != it->view.gen)
			rc = rl_iter_seek(it, from);
		if (rc == XTC_OK && !rl_iter_min(it, &r, &run, &frame))
			rc = XTC_E_NOTFOUND;
		/* A run's row (no delta holds it) is the newest run's copy:
		 * a run never changes, so it needs no stripe lock. */
		if (rc == XTC_OK && run != UINT32_MAX &&
		    (rc = run_cur_read(it->rc[run], &row, buf, buf != NULL ?
		    cap : 0)) == XTC_OK) {
			v->rid = r;
			v->ts = row.commit_ts;
			v->flags = row.flags & RUN_F_DELETED ? RL_F_DELETED : 0;
			v->len = row.len;
		}
		if (rc == XTC_OK)
			rc = rl_iter_pass(it, r, run);
		xtc_rcu_read_unlock();
		(void)xtc_mask_leave();
		/* At the end, the next call seeks again: a position that found
		 * nothing must not hide the rows installed after it. */
		if (rc == XTC_E_NOTFOUND) {
			it->pos = 0;
			return 0;
		}
		if (rc != XTC_OK) {
			it->pos = 0;
			return rc == XTC_E_NOMEM ? rc : XTC_E_IO;
		}
		if (run != UINT32_MAX)
			return 1;
		/* A delta holds it: its current version, as rl_next reads
		 * it.  None (GC forgot it meanwhile): the next row. */
		if ((hit = rl_get_delta(rl, it->tid, r, frame, v, buf, cap)) != 0)
			return hit;
		if (it->end)
			return 0;
		from = it->next;
	}
}

static int
rl_dpred(rowlog_t *rl, int frozen, uint32_t tid, int64_t upto, int64_t *rid)
{
	int64_t lo, hi, mid, r;
	int have;

	if (upto == INT64_MAX) {
		xtc_rcu_read_lock();
		have = kd_delta_max(rl->kd, frozen, tid, rid);
		xtc_rcu_read_unlock();
		return have;
	}
	/* The delta has no predecessor query.  P(v) = "some rowid lies in
	 * [v, upto]" holds for every v up to the answer and for none past
	 * it, so binary-search the largest v with P(v): it is the answer. */
	if (!rl_dsucc(rl, frozen, tid, INT64_MIN, &r) || r > upto)
		return 0;
	lo = r;                          /* P(lo) */
	hi = upto;                       /* the answer is in [lo, hi] */
	while (lo < hi) {
		mid = lo + (int64_t)(((uint64_t)hi - (uint64_t)lo + 1u) / 2u);
		if (rl_dsucc(rl, frozen, tid, mid, &r) && r <= upto)
			lo = r;              /* r >= mid > old lo, and P(r) */
		else
			hi = mid - 1;
	}
	*rid = lo;
	return 1;
}

int
rl_prev(rowlog_t *rl, uint32_t tid, int64_t upto, int64_t *rid)
{
	if (rl_broken(rl))
		return XTC_E_IO;
	return rl_seek(rl, tid, upto, -1, rid);
}

/* 1 if some table with an id in [from, below) holds a version in a
 * delta. */
static int
rl_any_tid(rowlog_t *rl, uint32_t from, uint32_t below)
{
	uint32_t t, n;
	int64_t r;
	int hit = 0, k;

	xtc_rcu_read_lock();
	for (k = 0; k < 2 && !hit; k++) {
		t = from;
		r = INT64_MIN;
		hit = kd_delta_next(rl->kd, k, &t, &r, &n) && t < below;
	}
	xtc_rcu_read_unlock();
	return hit;
}

int
rl_max_tid(rowlog_t *rl, uint32_t below, uint32_t *tid)
{
	run_t *const *runs;
	uint32_t lo = 0, hi, mid, nr, i, t, best = 0;
	int have = 0;

	if (rl_broken(rl))
		return XTC_E_IO;
	if (below == 0)
		return 0;
	/* The deltas: the largest t < below with a version.  P(t) = "some
	 * table in [t, below) holds one" is true up to it, false past it. */
	if (rl_any_tid(rl, 0, below)) {
		hi = below - 1u;
		while (lo < hi) {
			mid = lo + (hi - lo + 1u) / 2u;
			if (rl_any_tid(rl, mid, below))
				lo = mid;
			else
				hi = mid - 1u;
		}
		best = lo;
		have = 1;
	}
	/* The runs (a dropped table's rows in a run still count: its id is
	 * handed out, and is never reused). */
	if (rl->mf != NULL) {
		xtc_rcu_read_lock();
		runs = kd_runs_get(rl->kd, &nr);
		for (i = 0; i < nr; i++)
			if (run_max_tid(runs[i], below, &t) && (!have || t > best)) {
				best = t;
				have = 1;
			}
		xtc_rcu_read_unlock();
	}
	if (have)
		*tid = best;
	return have;
}

/* ---- the durable stage: runs through a manifest ---- */

struct keydir *
rl_keydir(rowlog_t *rl)
{
	return rl->kd;
}

int
rl_attach(rowlog_t *rl, manifest_t *mf)
{
	if (rl->mf != NULL || mf == NULL)
		return XTC_E_INVAL;
	rl->mf = mf;
	return XTC_OK;
}

int
rl_attached(const rowlog_t *rl)
{
	return rl->mf != NULL;
}

void
rl_sweep(rowlog_t *rl)
{
	if (rl->mf != NULL)
		mf_sweep(rl->mf);
}

uint64_t
rl_boundary(const rowlog_t *rl)
{
	return rl->mf != NULL ? mf_boundary(rl->mf) : 0;
}

int
rl_manifest_failed(const rowlog_t *rl)
{
	return rl->mf != NULL && mf_failed(rl->mf);
}

uint64_t
rl_nursery_rows(rowlog_t *rl)
{
	return kd_delta_rows(rl->kd);
}

uint64_t
rl_run_of_file(rowlog_t *rl, uint16_t file)
{
	run_t *const *r;
	uint64_t id = 0;
	uint32_t n = 0, i;

	if (rl == NULL || rl->mf == NULL || file == 0)
		return 0;
	xtc_rcu_read_lock();
	r = kd_runs_get(rl->kd, &n);
	for (i = 0; i < n && id == 0; i++)
		if (RUN_FILE(run_id(r[i])) == file)
			id = run_id(r[i]);
	xtc_rcu_read_unlock();
	return id;
}

uint32_t
rl_runs(rowlog_t *rl)
{
	uint32_t n = 0;

	if (rl->mf == NULL)
		return 0;
	xtc_rcu_read_lock();
	(void)kd_runs_get(rl->kd, &n);
	xtc_rcu_read_unlock();
	return n;
}

static int g_flush_failat;   /* test hook: the flush row to fail, 1-based */

int
rl_flush_fail_at(int n)
{
	return xtc_atomic_exchange_i32(&g_flush_failat, n, xtc_mo_relaxed);
}

/* The flush's row source: the frame's version, and its number noted
 * for the free after the install. */
static int
rl_flush_row(void *ctx, uint32_t frame, run_row_t *row)
{
	rowlog_t *rl = ctx;
	rl_frame_t *f = rl_frame(rl, frame);
	uint32_t *nv;

	if (xtc_atomic_load_i32(&g_flush_failat, xtc_mo_relaxed) > 0 &&
	    xtc_atomic_fetch_sub_i32(&g_flush_failat, 1, xtc_mo_relaxed) == 1)
		return XTC_E_IO;
	if (f == NULL || f->tid != row->tableid || f->rid != row->rowid ||
	    f->len > RUN_REC_MAX)
		return XTC_E_INTERNAL;
	if (rl->nfrz == rl->capfrz) {
		uint32_t cap = rl->capfrz ? rl->capfrz * 2u : 1024u;
		if ((nv = xtc_realloc(rl->frz, cap * sizeof *nv)) == NULL)
			return XTC_E_NOMEM;
		rl->frz = nv;
		rl->capfrz = cap;
	}
	rl->frz[rl->nfrz++] = frame;
	row->commit_ts = f->ts;
	row->self_wa = 0;
	row->flags = f->flags & RL_F_DELETED ? RUN_F_DELETED : 0;
	row->len = (uint16_t)f->len;
	row->rec = f->rec;
	return XTC_OK;
}

/* After an installed flush: free the frozen frames.  Each under its
 * RID's stripe: a reader that took the frame from the frozen delta
 * holds that stripe until its copy is done. */
static void
rl_flush_free(rowlog_t *rl)
{
	rl_frame_t *f;
	xtc_amutex_t *m;
	uint32_t i;

	for (i = 0; i < rl->nfrz; i++) {
		if ((f = rl_frame(rl, rl->frz[i])) == NULL)
			continue;
		m = rl_stripe(rl, f->tid, f->rid);
		rl_lock(m);
		rl_unlock(m);
		rl_num_put(rl, rl->frz[i]);
	}
	rl->nfrz = 0;
}

int
rl_flush(rowlog_t *rl, uint64_t (*boundary_fn)(void *ctx), void *bctx)
{
	int rc;

	if (rl->mf == NULL)
		return XTC_E_INVAL;
	rl->nfrz = 0;
	/* A frozen delta a failed flush left: retry it first. */
	if (kd_has_frozen(rl->kd))
		rc = mf_flush_frozen(rl->mf, rl_flush_row, rl);
	else
		rc = mf_flush(rl->mf, rl_flush_row, rl, boundary_fn, bctx);
	/* The run is installed (XTC_OK, or XTC_E_IO past the rename, when
	 * the frozen delta is dropped too): its rows are read from it now.
	 * Otherwise the delta stays frozen and its frames stay theirs. */
	if (!kd_has_frozen(rl->kd))
		rl_flush_free(rl);
	rl->nfrz = 0;
	return rc;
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
