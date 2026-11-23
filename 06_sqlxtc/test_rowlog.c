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
 *	  threads  four threads install into one table while two read it;
 *	           a reader never sees a version older than one it saw
 *	           before for the same RID, nor a record of another RID.
 *	Off a loop.
 *
 *	usage: test_rowlog [seed]
 */

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "rowlog.h"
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
	CK(rl_rows(rl) == rows);
	CK(rl_bytes(rl) == bytes);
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

int
main(int argc, char **argv)
{
	uint64_t seed = argc > 1 ? strtoull(argv[1], NULL, 0) : 0x5EED;

	t_order();
	t_prev_dense(seed);
	t_model(seed);
	t_model(seed + 1);
	t_threads();
	if (g_fail) {
		fprintf(stderr, "FAIL: test_rowlog (seed %#llx)\n",
		    (unsigned long long)seed);
		return 1;
	}
	printf("test_rowlog: OK\n");
	return 0;
}
