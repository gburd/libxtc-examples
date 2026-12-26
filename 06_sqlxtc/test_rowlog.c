/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_rowlog.c
 *	The row log's current-version store (rowlog.c):
 *	  model    seeded rounds of installs (live rows and tombstones, in
 *	           and out of commit-time order, over a few tables and a
 *	           rowid range that includes INT64_MIN and INT64_MAX)
 *	           checked against a reference array after every round:
 *	           rl_get returns the newest version of each RID, rl_next
 *	           walks each table in rowid order, rl_prev finds the
 *	           largest rowid at or below a bound, and the row and byte
 *	           counts match;
 *	  order    an install older than the version held changes nothing,
 *	           an install that expects a version installs only over it,
 *	           GC's forget takes only the tombstone it names,
 *	           dropping a table forgets its rows alone, rl_max_tid
 *	           finds the largest table below a bound, and a broken
 *	           store fails every read;
 *	  dense    rl_prev at every bound over a seeded subset of 64
 *	           consecutive rowids;
 *	  flush    the model again over a manifest, with nursery flushes to
 *	           runs between rounds: every read is the newest version of
 *	           the active delta, the frozen one and the runs; a
 *	           tombstone over a run's copy is never forgotten; a reopen
 *	           over the manifest finds no version newer than the model's,
 *	           and a dropped table's run rows read as absent;
 *	  threads  four threads install into one table while two read it;
 *	           a reader never sees a version older than one it saw
 *	           before for the same RID, nor a record of another RID;
 *	  iter     the scan iterator (rl_iter_next) in every model check, and
 *	           under two writers and a flusher: each walk
 *	           returns every RID once, in order, with a version between
 *	           the per-row reads (rl_get) taken before and after it.
 *	Off a loop.
 *
 *	usage: test_rowlog [seed]
 */

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bufmgr.h"
#include "btnode.h"
#include "manifest.h"
#include "rowlog.h"
#include "wal.h"
#include "xtc.h"
#include "xtc_atomic.h"
#include "t_tmp.h"

#define NT 3                     /* tables 1, 7 and UINT32_MAX - 1 */
#define NR 200                   /* rowids per table */

static const uint32_t g_tid[NT] = { 1, 7, UINT32_MAX - 1u };

/* The reference: per (table, rowid slot), the newest ts and its bytes. */
static struct ref {
	uint64_t ts;
	uint8_t  flags;
	uint32_t len;
	uint8_t  rec[64];
} g_ref[NT][NR];

/* Rowid slot i of the table: spread, with both extremes present. */
static int64_t
rid_of(int i)
{
	if (i == 0)
		return INT64_MIN;
	if (i == NR - 1)
		return INT64_MAX;
	return (int64_t)(i - NR / 2) * 1000003;
}

static int64_t ts_rid;
static int g_flushing;

/* The scan iterator over table slot t visits exactly the held RIDs, in
 * order, each with the reference's version and bytes; and resumed from
 * any rowid (a fresh seek) it agrees with rl_next. */
static void
check_iter(rowlog_t *rl, int t)
{
	uint8_t buf[64];
	rl_iter_t *it = NULL;
	rl_ver_t v, w;
	int64_t from = INT64_MIN;
	int i, hit;

	CK(rl_iter_open(rl, g_tid[t], &it) == XTC_OK);
	if (it == NULL)
		return;
	for (i = 0; i < NR; i++) {
		struct ref *r = &g_ref[t][i];
		if (r->ts == 0)
			continue;
		CK(rl_iter_next(it, from, &v, buf, sizeof buf) == 1);
		CK(v.rid == rid_of(i) && v.ts == r->ts && v.flags == r->flags &&
		    v.len == r->len && memcmp(buf, r->rec, r->len) == 0);
		if (v.rid == INT64_MAX)
			break;
		from = v.rid + 1;
	}
	if (from != INT64_MAX && i == NR)
		CK(rl_iter_next(it, from, &v, NULL, 0) == 0);
	/* Jumps: every slot's rowid and the one after it. */
	for (i = 0; i < NR; i++) {
		from = rid_of(i) + (i % 2 && rid_of(i) != INT64_MAX);
		hit = rl_next(rl, g_tid[t], from, &w, NULL, 0);
		CK(rl_iter_next(it, from, &v, NULL, 0) == hit);
		if (hit == 1)
			CK(v.rid == w.rid && v.ts == w.ts && v.flags == w.flags);
	}
	rl_iter_close(it);
	/* Bounded walks (rl_iter_bound): from every slot's rowid to the
	 * rowid of a slot at or after it, exactly the held RIDs in between,
	 * and nothing past the bound. */
	for (i = 0; i < NR; i += 7) {
		int j = i + (int)(xtc_rand_u64() % 40), k, got = 0, want = 0;
		int64_t hi;
		if (j >= NR)
			j = NR - 1;
		hi = rid_of(j) - (j > i && j % 3 == 0);  /* sometimes between */
		it = NULL;
		CK(rl_iter_open(rl, g_tid[t], &it) == XTC_OK);
		if (it == NULL)
			return;
		rl_iter_bound(it, hi);
		for (k = i; k <= j; k++)
			want += g_ref[t][k].ts != 0 && rid_of(k) <= hi;
		for (from = rid_of(i);
		    (hit = rl_iter_next(it, from, &v, NULL, 0)) == 1; got++) {
			CK(v.rid >= rid_of(i) && v.rid <= hi);
			if (v.rid == INT64_MAX || v.rid >= hi) {
				got++;
				break;
			}
			from = v.rid + 1;
		}
		if (hit == 1 && (v.rid == INT64_MAX || v.rid >= hi))
			CK(v.rid == INT64_MAX || rl_iter_next(it, v.rid + 1, &v,
			    NULL, 0) == 0);
		CK(hit >= 0 && got == want);
		rl_iter_close(it);
	}
}

/* Check every RID and the per-table walk against the reference. */
static void
check_all(rowlog_t *rl)
{
	uint8_t buf[64];
	uint64_t rows = 0, bytes = 0;
	rl_ver_t v;
	int t, i, k;

	for (t = 0; t < NT; t++) {
		int64_t from = INT64_MIN, p;
		int last = -1;
		for (i = 0; i < NR; i++) {
			struct ref *r = &g_ref[t][i];
			int hit = rl_get(rl, g_tid[t], rid_of(i), &v, buf,
			    sizeof buf);
			CK(hit == (r->ts != 0));
			if (!hit)
				continue;
			rows++;
			bytes += r->len;
			CK(v.ts == r->ts && v.flags == r->flags &&
			    v.len == r->len && v.rid == rid_of(i));
			CK(memcmp(buf, r->rec, r->len) == 0);
		}
		/* The walk visits exactly the held RIDs, in order. */
		for (i = 0; i < NR; i++) {
			if (g_ref[t][i].ts == 0)
				continue;
			CK(rl_next(rl, g_tid[t], from, &v, NULL, 0) == 1);
			CK(v.rid == rid_of(i));
			last = i;
			if (v.rid == INT64_MAX)
				break;
			from = v.rid + 1;
		}
		if (last != NR - 1)
			CK(rl_next(rl, g_tid[t], from, &v, NULL, 0) == 0);
		check_iter(rl, t);
		/* rl_prev at every slot boundary and between slots. */
		for (i = 0; i < NR; i++) {
			for (k = 0; k < 2; k++) {
				int64_t upto = rid_of(i) - k;
				int want = -1, j, hit;
				if (i == 0 && k == 1)
					continue;
				for (j = 0; j < NR; j++)
					if (g_ref[t][j].ts != 0 && rid_of(j) <= upto)
						want = j;
				hit = rl_prev(rl, g_tid[t], upto, &p);
				CK(hit == (want >= 0));
				if (hit && want >= 0)
					CK(p == rid_of(want));
			}
		}
	}
	if (!g_flushing) {
		CK(rl_rows(rl) == rows);
		CK(rl_bytes(rl) == bytes);
	}
}

/* check_all over a store with runs: the frame counts then cover only
 * the nursery. */
static void
check_rows(rowlog_t *rl)
{
	g_flushing = 1;
	check_all(rl);
	g_flushing = 0;
}

static void
t_model(uint64_t seed)
{
	rowlog_t *rl = NULL;
	uint8_t rec[64];
	int round, n, t, i, j;
	uint64_t ts;

	xtc_rand_seed(seed);
	memset(g_ref, 0, sizeof g_ref);
	CK(rl_create(&rl) == XTC_OK);
	if (rl == NULL)
		return;
	check_all(rl);
	for (round = 0; round < 40; round++) {
		for (n = 0; n < 150; n++) {
			struct ref *r;
			uint32_t len;
			uint8_t fl;
			t = (int)(xtc_rand_u64() % NT);
			i = (int)(xtc_rand_u64() % NR);
			r = &g_ref[t][i];
			/* Mostly newer than held; 1 in 4 older (out of order). */
			ts = 1 + (uint64_t)round * 1000 + xtc_rand_u64() % 1000;
			len = (uint32_t)(xtc_rand_u64() % sizeof rec);
			for (j = 0; j < (int)len; j++)
				rec[j] = (uint8_t)xtc_rand_u64();
			fl = xtc_rand_u64() % 5 == 0 ? RL_F_DELETED : 0;
			CK(rl_install(rl, g_tid[t], rid_of(i), ts, fl, rec, len,
			    RL_NEWER) == (ts > r->ts));
			if (ts > r->ts) {
				r->ts = ts;
				r->flags = fl;
				r->len = len;
				memcpy(r->rec, rec, len);
			}
		}
		check_all(rl);
	}
	CK(!rl_broken(rl));
	rl_destroy(rl);
}

static void
t_order(void)
{
	rowlog_t *rl = NULL;
	uint8_t buf[8];
	rl_ver_t v;
	int64_t r;
	uint32_t t;

	CK(rl_create(&rl) == XTC_OK);
	if (rl == NULL)
		return;
	CK(rl_install(rl, 3, 5, 0, 0, "x", 1, RL_NEWER) == XTC_E_INVAL);
	CK(rl_get(rl, 3, 5, &v, NULL, 0) == 0);
	CK(rl_install(rl, 3, 5, 20, 0, "new", 3, RL_NEWER) == 1);
	CK(rl_install(rl, 3, 5, 10, RL_F_DELETED, NULL, 0, RL_NEWER) == 0);
	CK(rl_install(rl, 3, 5, 20, RL_F_DELETED, NULL, 0, RL_NEWER) == 0);
	CK(rl_get(rl, 3, 5, &v, buf, sizeof buf) == 1);
	CK(v.ts == 20 && v.flags == 0 && v.len == 3 && memcmp(buf, "new", 3) == 0);
	/* expect: only over the version named (0: none held). */
	CK(rl_install(rl, 3, 6, 5, 0, "a", 1, 3) == 0);
	CK(rl_install(rl, 3, 6, 5, 0, "a", 1, 0) == 1);
	CK(rl_install(rl, 3, 5, 30, RL_F_DELETED, NULL, 0, 19) == 0);
	CK(rl_install(rl, 3, 5, 8, RL_F_DELETED, NULL, 0, 20) == 1);
	CK(rl_get(rl, 3, 5, &v, buf, sizeof buf) == 1);
	CK(v.ts == 8 && v.flags == RL_F_DELETED && v.len == 0);
	CK(rl_rows(rl) == 2);
	/* Dropping a table forgets its rows and no other table's. */
	CK(rl_install(rl, 4, 1, 9, 0, "b", 1, RL_NEWER) == 1);
	CK(rl_drop_table(rl, 3) == 2);
	CK(rl_get(rl, 3, 5, &v, NULL, 0) == 0 && rl_get(rl, 3, 6, &v, NULL, 0) == 0);
	CK(rl_next(rl, 3, INT64_MIN, &v, NULL, 0) == 0);
	CK(rl_get(rl, 4, 1, &v, NULL, 0) == 1 && rl_rows(rl) == 1);
	CK(rl_drop_table(rl, 3) == 0);
	/* GC forgets a tombstone only while it is the current version. */
	CK(rl_install(rl, 5, 1, 10, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	CK(rl_forget(rl, 5, 1, 9) == 0);
	CK(rl_install(rl, 5, 2, 10, 0, "x", 1, RL_NEWER) == 1);
	CK(rl_forget(rl, 5, 2, 10) == 0);              /* live: kept */
	CK(rl_forget(rl, 5, 1, 10) == 1 && rl_get(rl, 5, 1, &v, NULL, 0) == 0);
	CK(rl_drop_table(rl, 5) == 1);
	/* The table pass: tombstones at or below the horizon and the rowid
	 * bound go, a live row, a newer tombstone and one above the bound
	 * stay. */
	CK(rl_install(rl, 6, 1, 10, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	CK(rl_install(rl, 6, 2, 10, 0, "y", 1, RL_NEWER) == 1);
	CK(rl_install(rl, 6, 3, 30, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	CK(rl_install(rl, 6, 4, 10, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	CK(rl_install(rl, 6, 9, 10, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	CK(rl_forget_table(rl, 6, 20, 8) == 2);
	CK(rl_get(rl, 6, 1, &v, NULL, 0) == 0 && rl_get(rl, 6, 4, &v, NULL, 0) == 0);
	CK(rl_get(rl, 6, 2, &v, NULL, 0) == 1 && rl_get(rl, 6, 3, &v, NULL, 0) == 1);
	CK(rl_get(rl, 6, 9, &v, NULL, 0) == 1);
	CK(rl_drop_table(rl, 6) == 3);
	/* The largest table id below a bound. */
	CK(rl_install(rl, 0, 7, 9, 0, NULL, 0, RL_NEWER) == 1);
	CK(rl_install(rl, 900, 7, 9, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	CK(rl_max_tid(rl, UINT32_MAX, &t) == 1 && t == 900);
	CK(rl_max_tid(rl, 900, &t) == 1 && t == 4);
	CK(rl_max_tid(rl, 4, &t) == 1 && t == 0);
	CK(rl_max_tid(rl, 0, &t) == 0);
	/* A broken store answers nothing. */
	rl_set_broken(rl);
	CK(rl_get(rl, 3, 5, &v, NULL, 0) == XTC_E_IO);
	CK(rl_next(rl, 3, 0, &v, NULL, 0) == XTC_E_IO);
	CK(rl_prev(rl, 3, 10, &r) == XTC_E_IO);
	CK(rl_prev(rl, 3, INT64_MAX, &r) == XTC_E_IO);
	CK(rl_max_tid(rl, UINT32_MAX, &t) == XTC_E_IO);
	rl_destroy(rl);
}

/* rl_prev over dense rowids: every bound in [-2, 66] of a table holding
 * a seeded subset of 0..63 (sparse rowids rarely put the answer just
 * below a probe). */
static void
t_prev_dense(uint64_t seed)
{
	rowlog_t *rl = NULL;
	int have[64], i, round, want;
	int64_t upto, p;

	xtc_rand_seed(seed);
	for (round = 0; round < 50; round++) {
		CK(rl_create(&rl) == XTC_OK);
		if (rl == NULL)
			return;
		for (i = 0; i < 64; i++) {
			have[i] = xtc_rand_u64() % 3 == 0;
			if (have[i])
				CK(rl_install(rl, 9, i, 1, 0, NULL, 0, RL_NEWER) ==
				    1);
		}
		for (upto = -2; upto <= 66; upto++) {
			want = -1;
			for (i = 0; i < 64 && i <= upto; i++)
				if (have[i])
					want = i;
			CK(rl_prev(rl, 9, upto, &p) == (want >= 0));
			if (want >= 0)
				CK(p == want);
		}
		rl_destroy(rl);
	}
}

/* ---- threads ---- */

#define TH_ROWS 64
#define TH_OPS  20000

static rowlog_t *g_rl;
static uint64_t  g_ts;
static int       g_stop;

/* A writer: install ever newer versions whose record names the RID. */
static void *
th_write(void *arg)
{
	uint64_t x = (uint64_t)(uintptr_t)arg * 0x9E3779B97F4A7C15ull + 1;
	int64_t rid;
	uint64_t rec[2];
	int i;

	for (i = 0; i < TH_OPS; i++) {
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		rid = (int64_t)(x % TH_ROWS);
		rec[0] = (uint64_t)rid;
		rec[1] = xtc_atomic_fetch_add_u64(&g_ts, 1, xtc_mo_relaxed) + 1;
		/* 0: another writer installed a newer stamp of the RID first. */
		CK(rl_install(g_rl, 1, rid, rec[1], 0, rec, sizeof rec,
		    RL_NEWER) >= 0);
	}
	return NULL;
}

/* A reader: point reads and walks; versions never go backwards. */
static void *
th_read(void *arg)
{
	uint64_t seen[TH_ROWS] = { 0 }, rec[2];
	rl_ver_t v;
	int64_t r, from;

	(void)arg;
	while (!xtc_atomic_load_i32(&g_stop, xtc_mo_acquire)) {
		for (r = 0; r < TH_ROWS; r++) {
			if (!rl_get(g_rl, 1, r, &v, rec, sizeof rec))
				continue;
			CK(v.len == sizeof rec && rec[0] == (uint64_t)r &&
			    rec[1] == v.ts && v.ts >= seen[r]);
			seen[r] = v.ts;
		}
		for (from = 0; rl_next(g_rl, 1, from, &v, rec, sizeof rec);
		    from = v.rid + 1)
			CK(v.rid >= from && rec[0] == (uint64_t)v.rid &&
			    rec[1] == v.ts);
	}
	return NULL;
}

static void
t_threads(void)
{
	pthread_t w[4], r[2];
	int i;

	CK(rl_create(&g_rl) == XTC_OK);
	if (g_rl == NULL)
		return;
	for (i = 0; i < 2; i++)
		CK(pthread_create(&r[i], NULL, th_read, NULL) == 0);
	for (i = 0; i < 4; i++)
		CK(pthread_create(&w[i], NULL, th_write,
		    (void *)(uintptr_t)(i + 1)) == 0);
	for (i = 0; i < 4; i++)
		pthread_join(w[i], NULL);
	xtc_atomic_store_i32(&g_stop, 1, xtc_mo_release);
	for (i = 0; i < 2; i++)
		pthread_join(r[i], NULL);
	CK(rl_rows(g_rl) == TH_ROWS);
	rl_destroy(g_rl);
}

/* ---- the durable stage: the model again, with flushes ---- */

static char g_mdir[300];
static uint64_t g_fb;

static uint64_t
fl_boundary(void *ctx)
{
	(void)ctx;
	return ++g_fb;
}


static bm_t *
fl_bm(void)
{
	bm_opts_t o = BM_OPTS_DEFAULT;
	char p[400];
	bm_t *bm = NULL;

	snprintf(p, sizeof p, "%s/pages", g_mdir);
	o.path = p;
	o.n_frames = 64;
	o.cksum_off = BTNODE_CKSUM_OFF;
	o.cksum = wal_crc32c;
	CK(bm_create(&o, &bm) == XTC_OK);
	return bm;
}

/* A row log attached to the manifest in g_mdir. */
static rowlog_t *
fl_open(bm_t *bm, manifest_t **mf)
{
	rowlog_t *rl = NULL;

	CK(rl_create(&rl) == XTC_OK);
	if (rl == NULL)
		return NULL;
	CK(mf_open(g_mdir, bm, rl_keydir(rl), mf) == XTC_OK);
	CK(*mf != NULL && rl_attach(rl, *mf) == XTC_OK);
	return rl;
}

/*
 * The model of t_model, with a flush after some rounds: rows then live
 * in the frozen delta, in runs, or in the new delta over older run
 * copies, and every read must still see the newest version.  Then the
 * store is closed with rows still in the nursery and reopened over the
 * same manifest: the runs answer for every flushed row.
 */
static void
t_flush(uint64_t seed)
{
	bm_t *bm;
	manifest_t *mf = NULL;
	rowlog_t *rl;
	uint8_t rec[64], buf[64];
	rl_ver_t v;
	int round, n, t, i, j, flushed = 0;
	uint64_t ts;

	xtc_rand_seed(seed);
	memset(g_ref, 0, sizeof g_ref);
	t_tmpl(g_mdir, sizeof g_mdir, "rlflush");
	CK(mkdtemp(g_mdir) != NULL);
	if ((bm = fl_bm()) == NULL || (rl = fl_open(bm, &mf)) == NULL)
		return;
	for (round = 0; round < 30; round++) {
		for (n = 0; n < 100; n++) {
			struct ref *r;
			uint32_t len;
			uint8_t fl;
			t = (int)(xtc_rand_u64() % NT);
			i = (int)(xtc_rand_u64() % NR);
			r = &g_ref[t][i];
			ts = 1 + (uint64_t)round * 1000 + xtc_rand_u64() % 1000;
			len = (uint32_t)(xtc_rand_u64() % sizeof rec);
			for (j = 0; j < (int)len; j++)
				rec[j] = (uint8_t)xtc_rand_u64();
			fl = xtc_rand_u64() % 5 == 0 ? RL_F_DELETED : 0;
			CK(rl_install(rl, g_tid[t], rid_of(i), ts, fl, rec, len,
			    RL_NEWER) == (ts > r->ts));
			if (ts > r->ts) {
				r->ts = ts;
				r->flags = fl;
				r->len = len;
				memcpy(r->rec, rec, len);
			}
		}
		if (round % 3 == 2) {
			CK(rl_flush(rl, fl_boundary, NULL) == XTC_OK);
			CK(rl_nursery_rows(rl) == 0 && rl_boundary(rl) == g_fb);
			CK(rl_rows(rl) == 0);   /* the flushed frames are freed */
			flushed++;
		}
		check_rows(rl);
	}
	/* Flush, then over every run copy: an older install is refused (the
	 * run's version is newer), and a tombstone is installed, then GC's
	 * forget is asked for it with and without a frozen delta: it must
	 * refuse every time, or the run's copy would come back.  (The last
	 * round flushed: an empty nursery installs nothing.) */
	n = rl_flush(rl, fl_boundary, NULL);
	CK(n == XTC_OK || n == XTC_E_NOTFOUND);
	for (t = 0; t < NT; t++)
		for (i = 0; i < NR; i++) {
			struct ref *r = &g_ref[t][i];
			if (r->ts == 0)
				continue;
			CK(rl_install(rl, g_tid[t], rid_of(i), r->ts - 1, 0, "o",
			    1, RL_NEWER) == 0);
			ts = r->ts + 100000;
			CK(rl_install(rl, g_tid[t], rid_of(i), ts, RL_F_DELETED,
			    NULL, 0, RL_NEWER) == 1);
			r->ts = ts;
			r->flags = RL_F_DELETED;
			r->len = 0;
			CK(rl_forget(rl, g_tid[t], rid_of(i), ts) == 0);
		}
	for (t = 0; t < NT; t++)
		CK(rl_forget_table(rl, g_tid[t], UINT64_MAX, INT64_MAX) == 0);
	check_rows(rl);
	/* The tombstones frozen (a flush that fails at its first row keeps
	 * the delta frozen), and a newer tombstone over each: still kept. */
	/* Fresh live versions of a third of the rows, then a flush that fails
	 * at its first row: those rows are in the frozen delta alone, and
	 * every read must find them there, the walks too. */
	for (t = 0; t < NT; t++)
		for (i = 0; i < NR; i += 3) {
			struct ref *r = &g_ref[t][i];
			ts = r->ts + 7;
			CK(rl_install(rl, g_tid[t], rid_of(i), ts, 0, "live", 4,
			    RL_NEWER) == 1);
			r->ts = ts;
			r->flags = 0;
			r->len = 4;
			memcpy(r->rec, "live", 4);
		}
	/* And rows of a table no run holds, every other one a tombstone. */
	for (i = 0; i < 20; i++)
		CK(rl_install(rl, 50, i * 10, 900000, i % 2 ? RL_F_DELETED : 0,
		    "f", 1, RL_NEWER) == 1);
	rl_flush_fail_at(1);
	CK(rl_flush(rl, fl_boundary, NULL) != XTC_OK);
	check_rows(rl);
	/* Frozen only: found by a get and the walks; a newer tombstone over
	 * one is kept by GC's forget (the frozen copy would come back). */
	for (i = 0, n = 0; rl_next(rl, 50, i * 10, &v, NULL, 0) == 1;
	    i = (int)(v.rid / 10) + 1, n++)
		CK(v.rid % 20 == 0 ? v.flags == 0 : v.flags == RL_F_DELETED);
	CK(n == 20);
	CK(rl_prev(rl, 50, 55, &ts_rid) == 1 && ts_rid == 50);
	CK(rl_prev(rl, 50, INT64_MAX, &ts_rid) == 1 && ts_rid == 190);
	CK(rl_install(rl, 50, 0, 900001, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	CK(rl_forget(rl, 50, 0, 900001) == 0);
	CK(rl_get(rl, 50, 0, &v, NULL, 0) == 1 && v.ts == 900001);
	for (t = 0; t < NT; t++)
		for (i = 0; i < NR; i++) {
			struct ref *r = &g_ref[t][i];
			if (r->ts == 0)
				continue;
			ts = r->ts + 1;
			CK(rl_install(rl, g_tid[t], rid_of(i), ts, RL_F_DELETED,
			    NULL, 0, RL_NEWER) == 1);
			r->ts = ts;
			r->flags = RL_F_DELETED;
			r->len = 0;
			CK(rl_forget(rl, g_tid[t], rid_of(i), ts) == 0);
		}
	for (t = 0; t < NT; t++)
		CK(rl_forget_table(rl, g_tid[t], UINT64_MAX, INT64_MAX) == 0);
	CK(rl_forget_table(rl, 50, UINT64_MAX, INT64_MAX) == 0);
	check_rows(rl);
	CK(rl_flush(rl, fl_boundary, NULL) == XTC_OK);   /* the frozen retry */
	check_rows(rl);
	/* Reopen: the nursery is gone (a crash lost it; the engine replays
	 * it from the WAL), the runs answer the rest, newest run first. */
	rl_destroy(rl);
	if ((rl = fl_open(bm, &mf)) == NULL)
		return;
	for (t = 0; t < NT; t++)
		for (i = 0; i < NR; i++)
			if (rl_get(rl, g_tid[t], rid_of(i), &v, buf, sizeof buf) ==
			    1)
				CK(v.ts <= g_ref[t][i].ts);
	/* A dropped table's rows in runs read as absent. */
	(void)rl_drop_table(rl, g_tid[1]);
	for (i = 0; i < NR; i++)
		CK(rl_get(rl, g_tid[1], rid_of(i), &v, NULL, 0) == 0);
	CK(rl_next(rl, g_tid[1], INT64_MIN, &v, NULL, 0) == 0);
	CK(rl_prev(rl, g_tid[1], INT64_MAX, &ts_rid) == 0);
	CK(!rl_broken(rl));
	rl_destroy(rl);
	bm_destroy(bm);
	CK(t_dir_rm(g_mdir) == 0);
	printf("  flush: %d flushes, every read the newest of delta, frozen "
	    "and runs\n", flushed);
}

/*
 * The window after a run read made with no lock (rl_run_read_hook).  A
 * writer runs inside it once:
 *   install  (1, 5) is in run A at ts 10 and in no delta.  An install
 *            expecting ts 10 (the interim apply's install over the version
 *            it copied) reads A's copy; in the window another writer
 *            installs ts 20 and a flush moves it into run B, so no delta
 *            holds the row when the install takes its stripe again.  The
 *            keydir's generation moved: the install looks again and
 *            refuses (20 is held), so ts 20 stays current.
 *   forget   (1, 9) is a tombstone of the active delta at ts 40, with no
 *            run copy.  In the window the rowid is inserted again (ts 50):
 *            the forget must see that its tombstone is gone and keep the
 *            new row (plant 144, FORGETRACE, deletes it).
 *   moved    the same tombstone, and a flush in the window moves it into
 *            a run: the forget keeps it.
 *   get      a read that finds no delta holding the row returns a version
 *            current when it began: ts 10 or the 20 installed meanwhile.
 * The interleavings are forced (the hook), so a missing recheck fails
 * every time.
 */
static rowlog_t *g_win_rl;
static int g_win_armed;

static void
win_writer(void *ctx)
{
	int what = (int)(uintptr_t)ctx;

	if (!g_win_armed)
		return;
	g_win_armed = 0;                     /* first: the install reads too */
	if (what == 1)                       /* a newer (1, 5), then a flush */
		CK(rl_install(g_win_rl, 1, 5, 20, 0, "new", 3, RL_NEWER) == 1);
	if (what == 2)                       /* (1, 9) inserted again */
		CK(rl_install(g_win_rl, 1, 9, 50, 0, "back", 4, RL_NEWER) == 1);
	if (what != 2)
		CK(rl_flush(g_win_rl, fl_boundary, NULL) == XTC_OK);
}

/* A row log over a fresh manifest with (1, 5) in run A at ts 10. */
static rowlog_t *
win_open(bm_t **bm, manifest_t **mf)
{
	rowlog_t *rl;

	t_tmpl(g_mdir, sizeof g_mdir, "rlwin");
	CK(mkdtemp(g_mdir) != NULL);
	if ((*bm = fl_bm()) == NULL || (rl = fl_open(*bm, mf)) == NULL)
		return NULL;
	CK(rl_install(rl, 1, 5, 10, 0, "old", 3, RL_NEWER) == 1);
	CK(rl_flush(rl, fl_boundary, NULL) == XTC_OK);
	g_win_rl = rl;
	return rl;
}

static void
win_close(rowlog_t *rl, bm_t *bm)
{
	rl_run_read_hook(NULL, NULL);
	CK(!g_win_armed);                    /* the window was reached */
	CK(!rl_broken(rl));
	rl_destroy(rl);
	bm_destroy(bm);
	CK(t_dir_rm(g_mdir) == 0);
}

static void
t_run_window(void)
{
	manifest_t *mf = NULL;
	uint8_t buf[8];
	rl_ver_t v;
	rowlog_t *rl;
	bm_t *bm;

	if ((rl = win_open(&bm, &mf)) == NULL)
		return;
	rl_run_read_hook(win_writer, (void *)(uintptr_t)1);
	g_win_armed = 1;
	CK(rl_install(rl, 1, 5, 30, 0, "late", 4, 10) == 0);
	CK(rl_get(rl, 1, 5, &v, NULL, 0) == 1 && v.ts == 20);
	win_close(rl, bm);

	if ((rl = win_open(&bm, &mf)) == NULL)
		return;
	CK(rl_install(rl, 1, 9, 40, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	rl_run_read_hook(win_writer, (void *)(uintptr_t)2);
	g_win_armed = 1;
	CK(rl_forget(rl, 1, 9, 40) == 0);
	CK(rl_get(rl, 1, 9, &v, buf, sizeof buf) == 1 && v.ts == 50 &&
	    v.flags == 0 && memcmp(buf, "back", 4) == 0);
	win_close(rl, bm);

	if ((rl = win_open(&bm, &mf)) == NULL)
		return;
	CK(rl_install(rl, 1, 9, 40, RL_F_DELETED, NULL, 0, RL_NEWER) == 1);
	rl_run_read_hook(win_writer, (void *)(uintptr_t)3);
	g_win_armed = 1;
	CK(rl_forget(rl, 1, 9, 40) == 0);
	CK(rl_get(rl, 1, 9, &v, NULL, 0) == 1 && v.ts == 40 &&
	    v.flags == RL_F_DELETED);
	win_close(rl, bm);

	if ((rl = win_open(&bm, &mf)) == NULL)
		return;
	rl_run_read_hook(win_writer, (void *)(uintptr_t)1);
	g_win_armed = 1;
	CK(rl_get(rl, 1, 5, &v, buf, sizeof buf) == 1 &&
	    (v.ts == 10 || v.ts == 20));
	CK(rl_get(rl, 1, 5, &v, NULL, 0) == 1 && v.ts == 20);
	win_close(rl, bm);
	printf("  window: an install and a forget see what changed after their "
	    "unlocked run read\n");
}

/*
 * The scan iterator against the per-row lookup, with writers and a
 * flusher running: two threads install ever newer versions (one in five
 * a tombstone) of the rows of table 1 over a manifest, a third flushes
 * the nursery to a run each time it holds IT_FLUSH_ROWS rows, and two
 * scanners walk the table with rl_iter_next.  Around each walk a scanner
 * reads every RID with rl_get, before and after.  The walk must return
 * rowids in strictly rising order (no row twice), every RID the read
 * before held (no row skipped), and for each a version with a record
 * naming its RID and stamp, no older than the read before and no newer
 * than the read after.
 *
 * The flusher waits for IT_FLUSH_ROWS rows so the run count is set by
 * the workload (at most 2 * IT_OPS / IT_FLUSH_ROWS runs), not by how
 * fast an fsync is.  Every run holds a descriptor open and nothing
 * merges runs yet, so flushing back to back made one run per few
 * installs wherever a flush was cheap (tmpfs, or the writers slowed by
 * valgrind) and the flush failed with EMFILE (XTC_E_IO) at about 1020
 * runs under a 1024 descriptor limit.
 */
#define IT_ROWS 3000
#define IT_OPS  30000
#define IT_FLUSH_ROWS 500

static int g_it_stop;

static void *
it_write(void *arg)
{
	uint64_t x = (uint64_t)(uintptr_t)arg * 0x9E3779B97F4A7C15ull + 7, rec[2];
	int64_t rid;
	int i;

	for (i = 0; i < IT_OPS; i++) {
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		rid = (int64_t)(x % IT_ROWS) * 3;    /* holes between rows */
		rec[0] = (uint64_t)rid;
		rec[1] = xtc_atomic_fetch_add_u64(&g_ts, 1, xtc_mo_relaxed) + 1;
		CK(rl_install(g_rl, 1, rid, rec[1], x % 5 == 0 ? RL_F_DELETED : 0,
		    rec, sizeof rec, RL_NEWER) >= 0);
	}
	return NULL;
}

static void *
it_flush(void *arg)
{
	int rc;

	(void)arg;
	while (!xtc_atomic_load_i32(&g_it_stop, xtc_mo_acquire)) {
		if (rl_nursery_rows(g_rl) < IT_FLUSH_ROWS) {
			(void)xtc_thrd_sleep_ns(100 * 1000);
			continue;
		}
		rc = rl_flush(g_rl, fl_boundary, NULL);
		CK(rc == XTC_OK || rc == XTC_E_NOTFOUND);
	}
	return NULL;
}

static void *
it_scan(void *arg)
{
	static uint64_t before[2][IT_ROWS], after[2][IT_ROWS];
	uint64_t *b = before[(uintptr_t)arg], *a = after[(uintptr_t)arg], rec[2];
	rl_iter_t *it = NULL;
	rl_ver_t v;
	int64_t from, last;
	int i, rc, walks = 0;

	CK(rl_iter_open(g_rl, 1, &it) == XTC_OK);
	/* At least one walk, even if the writers are done first. */
	while (it != NULL && (walks == 0 ||
	    !xtc_atomic_load_i32(&g_it_stop, xtc_mo_acquire))) {
		for (i = 0; i < IT_ROWS; i++)
			b[i] = rl_get(g_rl, 1, (int64_t)i * 3, &v, NULL, 0) == 1 ?
			    v.ts : 0;
		for (i = 0; i < IT_ROWS; i++)
			a[i] = 0;
		last = -1;
		for (from = INT64_MIN;
		    (rc = rl_iter_next(it, from, &v, rec, sizeof rec)) == 1;
		    from = v.rid + 1) {
			CK(v.rid > last && v.rid % 3 == 0 && v.rid / 3 < IT_ROWS);
			CK(v.len == sizeof rec && rec[0] == (uint64_t)v.rid &&
			    rec[1] == v.ts);
			if (v.rid <= last || v.rid % 3 != 0 || v.rid / 3 >= IT_ROWS)
				break;
			a[v.rid / 3] = v.ts;
			last = v.rid;
		}
		CK(rc == 0);
		for (i = 0; i < IT_ROWS; i++) {
			rl_ver_t n;
			uint64_t now = rl_get(g_rl, 1, (int64_t)i * 3, &n, NULL, 0) ==
			    1 ? n.ts : 0;
			CK(b[i] == 0 || a[i] != 0);      /* skipped */
			CK(a[i] == 0 || (a[i] >= b[i] && a[i] <= now));
		}
		walks++;
	}
	CK(walks > 0);
	rl_iter_close(it);
	return NULL;
}

static void
t_iter_threads(void)
{
	pthread_t w[2], f, r[2];
	manifest_t *mf = NULL;
	bm_t *bm;
	int i;

	t_tmpl(g_mdir, sizeof g_mdir, "rliter");
	CK(mkdtemp(g_mdir) != NULL);
	if ((bm = fl_bm()) == NULL || (g_rl = fl_open(bm, &mf)) == NULL)
		return;
	g_ts = 0;
	for (i = 0; i < 2; i++)
		CK(pthread_create(&r[i], NULL, it_scan, (void *)(uintptr_t)i) == 0);
	CK(pthread_create(&f, NULL, it_flush, NULL) == 0);
	for (i = 0; i < 2; i++)
		CK(pthread_create(&w[i], NULL, it_write,
		    (void *)(uintptr_t)(i + 1)) == 0);
	for (i = 0; i < 2; i++)
		pthread_join(w[i], NULL);
	xtc_atomic_store_i32(&g_it_stop, 1, xtc_mo_release);
	pthread_join(f, NULL);
	for (i = 0; i < 2; i++)
		pthread_join(r[i], NULL);
	CK(!rl_broken(g_rl));
	rl_destroy(g_rl);
	bm_destroy(bm);
	CK(t_dir_rm(g_mdir) == 0);
	printf("  iter: scans under writers and flushes match the per-row "
	    "lookups\n");
}

int
main(int argc, char **argv)
{
	uint64_t seed = argc > 1 ? strtoull(argv[1], NULL, 0) : 0x5EED;

	t_order();
	t_prev_dense(seed);
	t_model(seed);
	t_model(seed + 1);
	t_flush(seed + 2);
	t_threads();
	t_iter_threads();
	t_run_window();
	if (g_fail) {
		fprintf(stderr, "FAIL: test_rowlog (seed %#llx)\n",
		    (unsigned long long)seed);
		return 1;
	}
	printf("test_rowlog: OK\n");
	return 0;
}
