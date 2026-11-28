/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/xstore_legacy.c
 *	LEGACY: the one-file-WAL recovery of sqlxtc 2.2, for tests only
 *	until phase (f) (xstore.h, "LEGACY").  xstore_recover,
 *	xstore_recover_ex and xstore_recover_inplace rebuild (or repair in
 *	place) a bare tree from a one-file write-ahead log and then load
 *	its row log from the replayed tree (xs_rl_load);
 *	xstore_checkpoint_wal and xstore_fuzzy_checkpoint compact such a
 *	log.  All five refuse an engine store (a tree whose row log is
 *	attached to a manifest) before they touch anything.
 *
 *	This file is its own object, xstore_legacy.o, which sqlxtc-server
 *	and the engine object set (ENGINE_NATIVE) do not link: only the
 *	tests of this path link it (LEGACY_OBJ in the Makefile, and
 *	libxtc's test_sim_crash_recover and test_sim_compose_crash).  So no
 *	engine code can reach it, by any means: test/test_legacy_reach.sh
 *	checks the server's link, and a call, a function pointer, a macro
 *	or an inline wrapper would all fail it.  Phase (f) replaces it with
 *	in-place recovery over the segmented WAL (STORAGE_DESIGN 12, row
 *	(f)).
 */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "engine.h"
#include "xstore.h"
#include "xstore_share.h"
#include "bufmgr.h"
#include "btree.h"
#include "rowlog.h"
#include "wal.h"
#include "xlog.h"
#include "xtc.h"
#include "xtc_atomic.h"

/* Count of compensation records (CLRs) written across recovery undo
 * passes -- nonzero proves the undo path ran for real (see
 * xstore_undo_clrs). */
static uint64_t g_undo_clrs = 0;

/* Number of CLRs written during recovery undo so far (for tests/metrics). */
uint64_t
xstore_undo_clrs(void)
{
	return xtc_atomic_load_u64(&g_undo_clrs, xtc_mo_relaxed);
}

/* 1 if bt is an engine store (its row log is attached to a manifest):
 * this path must not touch it. */
static int
xs_legacy_refuses(bt_t *bt)
{
	rowlog_t *rl = bt != NULL ? bt_user(bt) : NULL;

	return rl != NULL && rl_attached(rl);
}

/* Load every row's newest version from `bt` into rl.  XTC_OK or the
 * read's error (counted).  The cursor is parked across each install:
 * an install may park, and no B-tree latch is held across one.
 * LEGACY: only xs_legacy_reload calls it. */
static int
xs_rl_load(bt_t *bt, rowlog_t *rl)
{
	bt_cursor_t *cur = NULL;
	uint8_t startk[XS_VKLEN], vbuf[1 + XS_VMAX];
	uint32_t last_tid = 0;
	int64_t last_rid = 0;
	int have_last = 0, rc;

	enc_vkey(0, INT64_MIN, ~(uint64_t)0, startk);
	if ((rc = bt_cursor_open(bt, startk, XS_VKLEN, &cur)) != XTC_OK)
		return xs_rd_count(rc);
	for (;;) {
		const void *k = NULL, *vv = NULL;
		uint16_t klen = 0, vl = 0;
		const uint8_t *kb;
		uint32_t tid;
		int64_t rid;
		uint64_t ts;
		uint8_t flags;

		if ((rc = bt_cursor_next(cur, &k, &klen, &vv, &vl)) != XTC_OK) {
			if (rc == XTC_E_NOTFOUND)
				rc = XTC_OK;
			break;
		}
		/* Index entries: seek past their whole namespace. */
		if (klen >= 1 && ((const uint8_t *)k)[0] == XS_IDX_LEAD) {
			uint8_t past = XS_IDX_LEAD + 1;
			bt_cursor_close(cur);
			cur = NULL;
			if ((rc = bt_cursor_open(bt, &past, 1, &cur)) != XTC_OK)
				break;
			continue;
		}
		if (klen != XS_VKLEN)
			continue;
		kb = (const uint8_t *)k;
		tid = dec_tableid(kb);
		rid = dec_rowid(kb);
		if (tid == XS_STAGE_TID ||
		    (have_last && tid == last_tid && rid == last_rid))
			continue;            /* staging, or an older version */
		last_tid = tid;
		last_rid = rid;
		have_last = 1;
		ts = dec_ts(kb);
		if (vl > sizeof vbuf)
			vl = (uint16_t)sizeof vbuf;
		if (vl > 0)
			memcpy(vbuf, vv, vl);
		flags = vl >= 1 ? vbuf[0] : 0;
		if ((rc = bt_cursor_park(cur)) != XTC_OK)
			break;
		rc = rl_install(rl, tid, rid, ts, flags & XS_F_DELETED, vbuf + 1,
		    vl > 1 ? (uint32_t)vl - 1u : 0u, RL_NEWER);
		if (rc < 0)
			break;
		if ((rc = bt_cursor_resume(cur)) != XTC_OK)
			break;
	}
	if (cur != NULL)
		bt_cursor_close(cur);
	return xs_rd_count(rc);
}

/*
 * LEGACY recovery's row log (tests only until phase (f)).  Called by
 * xstore_recover and xstore_recover_inplace: refuse an engine store
 * before the replay (`load` 0: XTC_E_INVAL if bt's row log is attached
 * to a manifest, else drop it), and after it give the tree a row log
 * loaded from the replayed tree (`load` 1).
 */
static int
xs_legacy_reload(bt_t *bt, int load)
{
	rowlog_t *rl = bt_user(bt);
	int rc;

	if (!load) {
		if (xs_legacy_refuses(bt))
			return XTC_E_INVAL;   /* an engine store: never this path */
		xs_rl_drop(bt);       /* the replay rewrites the tree under it */
		return XTC_OK;
	}
	if ((rc = rl_create(&rl)) != XTC_OK)
		return rc;
	if ((rc = xs_rl_load(bt, rl)) != XTC_OK) {
		rl_destroy(rl);
		return rc;
	}
	bt_set_close_hook(xstore_cat_forget);
	bt_set_user(bt, rl);
	return XTC_OK;
}

/*
 * Recovery driver.  One forward scan over the log redoes every update
 * (idempotent: version keys (rowid, ~commit_ts) are immutable) and, as
 * it goes, tracks the still-active transactions in a small table.  A
 * transaction is born at its first XL_UPDATE and retired at its
 * XL_COMMIT; whatever is still active when the log ends is a LOSER --
 * its updates reached the tree but it never committed -- and is undone
 * newest-first, a compensation record (XL_CLR) written per reversed
 * update so a crash during recovery resumes without redoing compensated
 * work, then an XL_END.
 *
 * In the NO-STEAL commit path a transaction's whole frame is
 * [XL_UPDATE...][XL_COMMIT], so it is retired in the same frame it is
 * born and the active table is empty between frames -- no losers, the
 * undo pass is skipped.  Losers arise only once uncommitted updates can
 * reach the tree before commit (STEAL); the machinery is exercised by
 * test_recover_undo.  Advances the commit clock past the highest
 * recovered timestamp so new commits do not collide with recovered ones.
 */
struct rec_upd {
	uint64_t lsn;            /* WAL LSN of the frame this update arrived in */
	uint32_t tableid;
	int64_t  rowid;
	uint64_t commit_ts;
};
struct rec_txn {
	uint64_t        txn_id;
	struct rec_upd *upd;
	int             n_upd, cap_upd;
};
struct xs_recover {
	bt_t    *bt;
	bm_t    *bm;             /* non-NULL for in-place mode: apply XL_PAGE */
	int      page_pass;      /* in-place pass 1: apply ONLY XL_PAGE images,
	                          * skip logical redo (see xstore_recover_inplace) */
	uint64_t max_ts;
	uint64_t records;
	uint64_t pages_redone;   /* XL_PAGE images applied (in-place mode) */
	uint64_t redo_start;     /* fuzzy checkpoint horizon: skip logical redo
	                          * of records below this LSN (already durable
	                          * on the trusted base); 0 == replay from front */
	struct rec_txn *txn;     /* ACTIVE (uncommitted) transactions only */
	int      n_txn, cap_txn;
	int rc; /* why the replay stopped (XTC_OK: it did not) */
};

static struct rec_txn *
rec_txn_get(struct xs_recover *r, uint64_t txn_id)
{
	int i;
	struct rec_txn *t;

	for (i = 0; i < r->n_txn; i++)
		if (r->txn[i].txn_id == txn_id)
			return &r->txn[i];
	if (r->n_txn == r->cap_txn) {
		int nc = r->cap_txn ? r->cap_txn * 2 : 8;
		struct rec_txn *nt = realloc(r->txn, (size_t)nc * sizeof *nt);
		if (nt == NULL)
			return NULL;
		r->txn = nt; r->cap_txn = nc;
	}
	t = &r->txn[r->n_txn++];
	t->txn_id = txn_id; t->upd = NULL; t->n_upd = 0; t->cap_upd = 0;
	return t;
}

static int
rec_txn_addupd(struct rec_txn *t, uint64_t lsn, uint32_t tableid, int64_t rowid,
    uint64_t commit_ts)
{
	if (t->n_upd == t->cap_upd) {
		int nc = t->cap_upd ? t->cap_upd * 2 : 8;
		struct rec_upd *nu = realloc(t->upd, (size_t)nc * sizeof *nu);
		if (nu == NULL)
			return XTC_E_NOMEM; /* a loser could not be undone */
		t->upd = nu; t->cap_upd = nc;
	}
	t->upd[t->n_upd].lsn = lsn;
	t->upd[t->n_upd].tableid = tableid;
	t->upd[t->n_upd].rowid = rowid;
	t->upd[t->n_upd].commit_ts = commit_ts;
	t->n_upd++;
	return XTC_OK;
}

/* Retire a committed (winner) transaction: its redo stays, drop it from
 * the active table by swap-remove. */
static void
rec_txn_retire(struct xs_recover *r, struct rec_txn *t)
{
	int idx = (int)(t - r->txn);
	free(t->upd);
	r->txn[idx] = r->txn[--r->n_txn];
}

/* Undo one loser newest-first: delete each version it inserted and write
 * an XL_CLR naming the next LSN still to undo (0 when done), then an
 * XL_END.  A CLR is redo-only and never itself undone.  Returns XTC_OK,
 * or the first failure (the loser is then not fully undone). */
static int
xs_undo_loser(bt_t *bt, wal_t *w, struct rec_txn *t)
{
	uint8_t end[XL_HDR_LEN];
	xl_hdr_t eh;
	uint64_t elsn;
	int i, n, rc;

	for (i = t->n_upd - 1; i >= 0; i--) {
		struct rec_upd *u = &t->upd[i];
		uint8_t key[XS_VKLEN];
		uint8_t clr[64];
		xl_hdr_t h;
		xl_body_t b;
		uint64_t lsn;

		enc_vkey(u->tableid, u->rowid, u->commit_ts, key);
		rc = bt_delete(bt, key, XS_VKLEN); /* reverse the insert */
		if (rc != XTC_OK && rc != XTC_E_NOTFOUND)
			return rc;

		h.type = XL_CLR; h.txn_id = t->txn_id; h.prev_lsn = u->lsn;
		memset(&b, 0, sizeof b);
		b.undo_next_lsn = (i > 0) ? t->upd[i - 1].lsn : 0;
		b.tableid = u->tableid; b.rowid = u->rowid; b.commit_ts = u->commit_ts;
		if ((n = xl_enc_clr(clr, sizeof clr, &h, &b)) <= 0)
			return XTC_E_INTERNAL;
		if ((rc = wal_commit_sync(w, clr, (uint32_t)n, &lsn)) != XTC_OK)
			return rc;
		xtc_atomic_fetch_add_u64(&g_undo_clrs, 1, xtc_mo_relaxed);
	}
	eh.type = XL_END;
	eh.txn_id = t->txn_id;
	eh.prev_lsn = 0;
	if ((n = xl_enc_simple(end, sizeof end, &eh)) <= 0)
		return XTC_E_INTERNAL;
	return wal_commit_sync(w, end, (uint32_t)n, &elsn);
}

static int
xs_recover_cb(uint64_t lsn, const void *rec, uint32_t len, void *user)
{
	struct xs_recover *r = user;
	const uint8_t *base = rec;
	uint32_t off = 0;
	int rc;

	/*
	 * A WAL frame carries one transaction: a run of XL_UPDATE records
	 * then XL_COMMIT, a lone XL_CHECKPOINT, or (under STEAL) part of an
	 * in-flight transaction.  Walk its records.
	 *
	 * In-place recovery runs this in TWO passes (page_pass): pass 1
	 * (page_pass == 1) applies ONLY the XL_PAGE after-images -- so every
	 * torn NON-split leaf is repaired from its image BEFORE pass 2's
	 * logical redo descends it -- and skips the logical work; pass 2
	 * (page_pass == 0) does the logical XL_UPDATE redo / winner retire
	 * over the now-repaired base and skips XL_PAGE (already applied).
	 * Logical rebuild mode (r->bm == NULL) is single-pass with
	 * page_pass == 0 and no XL_PAGE apply.
	 */
	while (off < len) {
		xl_hdr_t h;
		int rl = xl_record_len(base + off, len - off);

		if (rl <= 0)
			break;                    /* malformed: stop on this frame */
		if (xl_parse_hdr(base + off, (uint32_t)rl, &h) != XTC_OK)
			break;
		if (r->page_pass) {
			/*
			 * Pass 1 (in-place only): physiological redo.  Write each
			 * full-page after-image onto its page ONLY if the on-disk
			 * page LSN is older (bm_apply_page_image is page-LSN gated,
			 * hence idempotent), repairing a torn structure or a torn
			 * NON-split leaf on the trusted base in place BEFORE any
			 * logical redo descends it.
			 */
			if (h.type == XL_PAGE && r->bm != NULL) {
				xl_hdr_t ph;
				uint32_t pid = 0;
				const void *image = NULL;
				uint16_t image_len = 0;
				/* Gate on the FRAME's LSN, not the LSN embedded in the
				 * image bytes: each image is its own monotonically-
				 * numbered WAL frame, so gating on the frame LSN makes
				 * the LAST image of a page win even when several images
				 * of one page share an embedded (commit) LSN. */
				if (xl_parse_page(base + off, (uint32_t)rl, &ph, &pid,
				    &image, &image_len) == XTC_OK &&
				    bm_apply_page_image_at(r->bm, pid, image, image_len,
				    lsn) == 1)
					r->pages_redone++;
			}
			off += (uint32_t)rl;
			continue;
		}
		if (h.type == XL_CHECKPOINT) {
			uint64_t clk, start = 0;
			if (xl_parse_checkpoint(base + off, (uint32_t)rl, &clk,
			    &start) == XTC_OK) {
				if (clk > r->max_ts)
					r->max_ts = clk;
				/*
				 * Fuzzy checkpoint (start_lsn != 0): the base is
				 * durable through the recLSN horizon this record
				 * carries, so every change logged BEFORE this
				 * checkpoint is already on the trusted base -- skip
				 * its logical redo.  The checkpoint's own frame LSN
				 * is the boundary in the (possibly re-numbered) log;
				 * records at or after it are redone in place.  A
				 * full-compaction checkpoint carries start_lsn == 0
				 * and imposes no skip (the following dump IS the
				 * whole live set).
				 */
				if (start != 0 && lsn > r->redo_start)
					r->redo_start = lsn;
			}
		} else if (h.type == XL_UPDATE) {
			xl_hdr_t uh;
			xl_body_t b;
			/* Below the fuzzy-checkpoint boundary the change is already
			 * on the trusted base -- skip its logical redo (and its
			 * loser tracking: a pre-checkpoint txn is resolved). */
			if (r->redo_start && lsn < r->redo_start) {
				off += (uint32_t)rl;
				continue;
			}
			if (xl_parse_update(base + off, (uint32_t)rl, &uh, &b) == XTC_OK) {
				uint8_t key[XS_VKLEN];
				uint8_t buf[1 + XS_VMAX];
				uint16_t vl = b.redo_len > XS_VMAX ? XS_VMAX : b.redo_len;
				struct rec_txn *t;
				enc_vkey(b.tableid, b.rowid, b.commit_ts, key);
				buf[0] = b.flags;
				if (vl) memcpy(buf + 1, b.redo, vl);
				/* An update that cannot be applied (a page read
				 * failed, no frame, no memory) stops the
				 * replay: a tree missing a committed row must
				 * be neither served nor compacted over the log
				 * that still holds it. */
				rc = bt_insert(r->bt, key, XS_VKLEN, buf,
				    (uint16_t)(1 + vl));
				if (rc != XTC_OK) {
					r->rc = rc;
					return 1;
				}
				if ((t = rec_txn_get(r, uh.txn_id)) == NULL ||
				    rec_txn_addupd(t, lsn, b.tableid, b.rowid,
				        b.commit_ts) != XTC_OK) {
					r->rc = XTC_E_NOMEM;
					return 1;
				}
				if (b.commit_ts > r->max_ts) r->max_ts = b.commit_ts;
			}
		} else if (h.type == XL_COMMIT) {
			int i;
			for (i = 0; i < r->n_txn; i++)
				if (r->txn[i].txn_id == h.txn_id) {
					rec_txn_retire(r, &r->txn[i]);  /* winner: redo stays */
					break;
				}
		}
		/* XL_BEGIN / XL_ABORT / XL_CLR / XL_END: no redo action.
		 * XL_PAGE was applied in pass 1 (in-place) or is a no-op
		 * (rebuild mode, r->bm == NULL). */
		off += (uint32_t)rl;
	}
	r->records++;
	return 0;
}

int
xstore_recover(bt_t *bt, const char *wal_path)
{
	return xstore_recover_ex(bt, wal_path, NULL);
}

int
xstore_recover_ex(bt_t *bt, const char *wal_path, struct wal_tail *tail)
{
	struct xs_recover r;
	wal_tail_t t;
	int rc, i;

	if ((rc = xs_legacy_reload(bt, 0)) != XTC_OK)
		return rc;
	xs_commit_state_reset();
	memset(&r, 0, sizeof r);
	r.bt = bt;
	rc = wal_scan_ex(wal_path, xs_recover_cb, &r, &t);
	if (rc == XTC_OK)
		rc = r.rc;

	/* Whatever transactions are still active are losers: undo them,
	 * writing CLRs through an append handle on the same log (opened at
	 * the tail the scan found, no second scan).  Skipped entirely in the
	 * NO-STEAL path (no losers), and after a replay that stopped short:
	 * it has not seen every commit, and it writes nothing to the log. */
	if (rc == XTC_OK && r.n_txn > 0) {
		wal_t *w = NULL;
		wal_opts_t wo;
		memset(&wo, 0, sizeof wo);
		wo.path = wal_path; wo.append = 1;
		wo.tail = &t;
		if ((rc = wal_open(&wo, &w)) == XTC_OK) {
			for (i = 0; i < r.n_txn && rc == XTC_OK; i++)
				rc = xs_undo_loser(bt, w, &r.txn[i]);
			if (wal_get_tail(w, &t) != XTC_OK)
				t.valid = 0;           /* the CLRs moved the end */
			wal_close(w);
		}
	}
	if (rc == XTC_OK)
		rc = xs_legacy_reload(bt, 1);
	if (rc != XTC_OK)
		t.valid = 0;
	if (tail != NULL)
		*tail = t;
	for (i = 0; i < r.n_txn; i++)
		free(r.txn[i].upd);
	free(r.txn);

	xstore_set_clock(r.max_ts + 1);   /* clock and read horizon */
	return rc;
}

/*
 * In-place crash recovery (ARIES physiological redo).  Unlike
 * xstore_recover -- which rebuilds the whole tree by replaying the
 * LOGICAL update log onto a FRESH (truncated) page file -- this trusts
 * a possibly-torn base in place.  It runs in two forward passes over the
 * (checksum-verified) log:
 *
 *   Pass 1 (redo images): apply every XL_PAGE full-page after-image the
 *   engine logged -- split/merge pages (SMO) AND plain non-split leaves
 *   (xs_leaf_page) -- page-LSN gated (bm_apply_page_image), so every
 *   torn page (a partly-flushed SMO, or a torn NON-split leaf) is
 *   repaired from its newest image BEFORE any logical redo descends it.
 *   Applying images in LSN order converges to each page's final bytes.
 *
 *   Pass 2 (logical redo + undo): replay the logical XL_UPDATE upserts
 *   over the now-repaired base (idempotent: version keys are immutable),
 *   retiring committed winners, then undo the losers exactly as in
 *   xstore_recover.  Because pass 1 already restored every torn leaf,
 *   the logical redo never has to navigate torn structure -- which is
 *   what made the earlier single-pass logical redo lose a torn
 *   non-split leaf's whole key range (the design notes S3).
 *
 * Requires `bm` to be the same buffer manager `bt` runs on, opened
 * reopen=1 (not truncated) with lsn_off >= 0, AND the engine's
 * physiological logging installed for the build (xstore_register_smo(1),
 * which now also logs non-split leaf images).  `out_pages` (optional)
 * receives the count of page images applied in pass 1 -- nonzero proves
 * the physiological path repaired something rather than rebuilding.
 */
int
xstore_recover_inplace(bt_t *bt, bm_t *bm, const char *wal_path,
    uint64_t *out_pages)
{
	struct xs_recover r;
	int rc, i;

	if ((rc = xs_legacy_reload(bt, 0)) != XTC_OK)
		return rc;
	xs_commit_state_reset();
	memset(&r, 0, sizeof r);
	r.bt = bt;
	r.bm = bm;               /* in-place mode: apply XL_PAGE images */

	/* Pass 1: apply physiological page images (page-LSN gated) so torn
	 * pages are repaired before pass 2's logical redo descends them. */
	r.page_pass = 1;
	rc = wal_scan(wal_path, xs_recover_cb, &r);
	if (rc == XTC_OK)
		rc = r.rc;
	if (out_pages != NULL)
		*out_pages = r.pages_redone;
	if (rc != XTC_OK)
		return rc;

	/* Pass 2: logical redo + winner retire over the repaired base. */
	r.page_pass = 0;
	rc = wal_scan(wal_path, xs_recover_cb, &r);
	if (rc == XTC_OK)
		rc = r.rc;

	if (rc == XTC_OK && r.n_txn > 0) {
		wal_t *w = NULL;
		wal_opts_t wo;
		memset(&wo, 0, sizeof wo);
		wo.path = wal_path; wo.append = 1;
		if ((rc = wal_open(&wo, &w)) == XTC_OK) {
			for (i = 0; i < r.n_txn && rc == XTC_OK; i++)
				rc = xs_undo_loser(bt, w, &r.txn[i]);
			wal_close(w);
		}
	}
	if (rc == XTC_OK)
		rc = xs_legacy_reload(bt, 1);
	for (i = 0; i < r.n_txn; i++)
		free(r.txn[i].upd);
	free(r.txn);

	xstore_set_clock(r.max_ts + 1);   /* clock and read horizon */
	return rc;
}

/* Dump the LIVE database state as WAL records, in the same payload
 * format wal_scan delivers to xs_recover_cb -- the body of an in-WAL
 * checkpoint.  Emits an XL_CHECKPOINT first (carrying the persisted
 * commit clock), then walks the whole B-tree (table-id 0's catalog rows
 * included) and for each (tableid, rowid) emits only the NEWEST version
 * (versions sort newest-first within a key) as a one-version
 * transaction frame [XL_UPDATE][XL_COMMIT], skipping tombstones and all
 * superseded versions, and every row of a dropped table (its catalog
 * row's newest version is a tombstone).  This is the compaction that
 * bounds the log:
 * regardless of how much churn preceded it, the dump -- and the log it
 * replaces -- is proportional to the live row count.  Safe only at a
 * quiesced checkpoint.  Original commit timestamps are preserved. */
struct xs_dump_ctx { bt_t *bt; uint64_t clock; int cancelled; };

static int
xs_dump_tree(wal_emit_fn emit, void *ectx, void *user)
{
	struct xs_dump_ctx *dc = user;
	bt_t *bt = dc->bt;
	bt_cursor_t *cur = NULL;
	uint8_t startk[XS_VKLEN];
	uint8_t ck[XL_HDR_LEN + 16];
	uint32_t last_tid = 0; int64_t last_rid = 0; int have_last = 0;
	int cn;
	struct xs_dropset dropped = { NULL, 0, 0 };
	uint32_t mark[2] = { 0, 0 };   /* high-water rows: table, index catalog */

	if ((cn = xl_enc_checkpoint(ck, sizeof ck, dc->clock, 0)) > 0)
		emit(ectx, ck, (uint32_t)cn);

	enc_vkey(0, INT64_MIN, ~(uint64_t)0, startk);   /* before every key */
	if (bt_cursor_open(bt, startk, XS_VKLEN, &cur) != XTC_OK) {
		dc->cancelled = 1; /* nothing dumped: not swapped in */
		return XTC_E_IO;
	}
	for (;;) {
		const void *k = NULL, *vv = NULL;
		uint16_t klen = 0, vl = 0;
		const uint8_t *kb;
		uint8_t rec[64 + XS_VMAX];
		uint8_t *p = rec;
		xl_hdr_t h;
		xl_body_t b;
		uint64_t ts;
		uint32_t tableid;
		int64_t rowid;
		uint8_t flags;
		uint16_t payl;
		int n;

		if ((n = bt_cursor_next(cur, &k, &klen, &vv, &vl)) != XTC_OK) {
			/* NOTFOUND is the end of the tree; anything else would
			 * leave a truncated image, which neither checkpoint
			 * swaps in (the quiesced one gets XTC_E_IO below). */
			if (n != XTC_E_NOTFOUND) {
				(void)xs_rd_count(n);
				dc->cancelled = 1;
			}
			break;
		}
		/* Secondary-index entries (XS_IDX_LEAD keys, not version keys)
		 * are derived data, not logged; skip them.  They sort between
		 * the user tables and the index catalog (table-id 0xFFFFFFFD), so
		 * stopping here -- as this loop used to -- dropped the index
		 * catalog from every compacted log.  Seek past the whole
		 * namespace rather than read it: after a trusted reopen the
		 * index pages are not in memory, and walking them made a TPC-C
		 * W=10 shutdown read ~1.5 GB of them (close 3.9 s -> 16 s). */
		if (klen >= 1 && ((const uint8_t *)k)[0] == XS_IDX_LEAD) {
			uint8_t past = XS_IDX_LEAD + 1;
			bt_cursor_close(cur);
			cur = NULL;
			if (bt_cursor_open(bt, &past, 1, &cur) != XTC_OK) {
				dc->cancelled = 1;    /* a truncated image: not swapped in */
				free(dropped.id);
				return XTC_E_IO;
			}
			continue;
		}
		if (klen != XS_VKLEN)
			continue;
		kb = (const uint8_t *)k;
		tableid = dec_tableid(kb); rowid = dec_rowid(kb);
		if (tableid == XS_STAGE_TID)
			continue;                  /* STEAL staging: never part of the live state */
		if (have_last && tableid == last_tid && rowid == last_rid)
			continue;                  /* older version of a key already dumped */
		ts = dec_ts(kb);
		last_tid = tableid; last_rid = rowid; have_last = 1;
		flags = (vl >= 1) ? ((const uint8_t *)vv)[0] : 0;
		if ((tableid == XS_CAT_TABLEID || tableid == XS_IDXCAT_TABLEID) &&
		    rowid == 0)
			mark[tableid == XS_IDXCAT_TABLEID] = xs_hw_of(vv, vl);
		/* A dropped table (xs_dropset): its rows leave the log with
		 * its catalog row, so a rebuild does not bring them back.  A
		 * catalog tombstone above its catalog's mark is dumped as is
		 * (xs_hw_of), and so are its table's rows. */
		if ((tableid == XS_CAT_TABLEID || tableid == XS_IDXCAT_TABLEID) &&
		    rowid > 0 && (flags & XS_F_DELETED) &&
		    (uint32_t)rowid > mark[tableid == XS_IDXCAT_TABLEID])
			goto emit;
		if (tableid == XS_CAT_TABLEID && rowid > 0 &&
		    (flags & XS_F_DELETED))
			xs_dropset_add(&dropped, (uint32_t)rowid);
		if (flags & XS_F_DELETED)
			continue;                  /* newest is a tombstone: row is gone */
		if (tableid != XS_CAT_TABLEID && xs_dropset_has(&dropped, tableid))
			continue;
emit:
		payl = (vl >= 1) ? (uint16_t)(vl - 1) : 0;
		if (payl > XS_VMAX) payl = XS_VMAX;
		h.type = XL_UPDATE; h.txn_id = ts; h.prev_lsn = 0;
		memset(&b, 0, sizeof b);
		b.tableid = tableid; b.rowid = rowid; b.commit_ts = ts;
		b.flags = flags;
		b.redo = payl ? (const uint8_t *)vv + 1 : NULL; b.redo_len = payl;
		if ((n = xl_enc_update(p, sizeof rec, &h, &b)) < 0)
			continue;
		p += n;
		h.type = XL_COMMIT;
		if ((n = xl_enc_simple(p, sizeof rec - (size_t)(p - rec), &h)) < 0)
			continue;
		p += n;
		emit(ectx, rec, (uint32_t)(p - rec));
	}
	bt_cursor_close(cur);
	free(dropped.id);
	return dc->cancelled ? XTC_E_IO : XTC_OK;
}

int
xstore_checkpoint_wal(bt_t *bt, struct wal *w, const char *wal_path)
{
	struct xs_dump_ctx dc;

	if (xs_legacy_refuses(bt))
		return XTC_E_INVAL;       /* an engine store: never this path */
	memset(&dc, 0, sizeof dc);
	dc.bt = bt;
	dc.clock = xstore_clock();
	return wal_checkpoint((wal_t *)w, wal_path, xs_dump_tree, &dc);
}

/*
 * Fuzzy-checkpoint dump: emit the CHECKPOINT record carrying the redo
 * horizon as its start-LSN (nonzero => "trust the base in place"),
 * then re-emit every existing WAL frame at or after the horizon.  The
 * pre-horizon records are dropped: their changes are already durable on
 * the flushed base, so recovery-in-place does not need them.  The
 * retained tail is re-numbered by the emit path; recovery replays it in
 * place over the trusted base.  This layer reads the OLD log at
 * fc->path (wal_checkpoint writes the compacted log to path.compact, so
 * the source is intact during the dump).
 */
struct xs_fuzzy_ctx {
	const char *path;
	uint64_t    clock;
	uint64_t    horizon;
	wal_emit_fn emit;
	void       *ectx;
};

static int
xs_fuzzy_tail_cb(uint64_t lsn, const void *rec, uint32_t len, void *user)
{
	struct xs_fuzzy_ctx *fc = user;
	if (lsn >= fc->horizon)
		fc->emit(fc->ectx, rec, len);   /* retain: at/after the horizon */
	return 0;
}

static int
xs_dump_fuzzy(wal_emit_fn emit, void *ectx, void *user)
{
	struct xs_fuzzy_ctx *fc = user;
	uint8_t ck[XL_HDR_LEN + 16];
	int cn;

	fc->emit = emit;
	fc->ectx = ectx;
	/* start_lsn == horizon (nonzero): fuzzy checkpoint, base trusted. */
	if ((cn = xl_enc_checkpoint(ck, sizeof ck, fc->clock, fc->horizon)) > 0)
		emit(ectx, ck, (uint32_t)cn);
	return wal_scan(fc->path, xs_fuzzy_tail_cb, fc); /* NOMEM: cut short */
}

int
xstore_fuzzy_checkpoint(bt_t *bt, bm_t *bm, struct wal *w,
    const char *wal_path, uint64_t *out_horizon)
{
	struct xs_fuzzy_ctx fc;
	uint64_t horizon;
	int rc;

	/* Before bm_checkpoint writes the page file: an engine store is
	 * never this path's. */
	if (xs_legacy_refuses(bt) || bm == NULL || w == NULL ||
	    wal_path == NULL)
		return XTC_E_INVAL;

	/*
	 * recLSN horizon.  bm_min_rec_lsn(bm) is the oldest change not yet on
	 * the base -- the truncation floor a PURE (no-flush) fuzzy checkpoint
	 * would carry, pinned near the front by any long-lived dirty page
	 * (the root/interior nodes stay dirty across a whole build, so it
	 * barely advances on its own).  This checkpoint instead does the
	 * O(dirty) work of FLUSHING the whole dirty set (below), which makes
	 * every change through the current durable LSN redundant with the
	 * base and advances the safe truncation point to the post-flush
	 * durable LSN -- strictly at or above bm_min_rec_lsn, so it is sound
	 * and truncates far more.  That post-flush durable LSN is the horizon
	 * carried in the checkpoint record.
	 */

	/* Flush the dirty set to the base (O(dirty)) and fsync.  After this
	 * every change logged so far is on the base. */
	if ((rc = bm_checkpoint(bm)) != XTC_OK)
		return rc;

	/*
	 * The base is now durable through the current durable LSN, so every
	 * record at or below it is redundant -- truncate below it.  Retain
	 * only records strictly after it (concurrent commits; none at a
	 * quiesced checkpoint, so the retained tail is normally empty and the
	 * log becomes just the checkpoint record).  horizon > 0 marks this a
	 * fuzzy checkpoint so recovery trusts the base in place.
	 */
	horizon = wal_durable_lsn((wal_t *)w) + 1;

	/* Compact the log: keep only the tail at/after the horizon, led by a
	 * fuzzy CHECKPOINT record.  Atomic rename + rebind (wal_checkpoint). */
	fc.path = wal_path;
	fc.clock = xstore_clock();
	fc.horizon = horizon;
	fc.emit = NULL; fc.ectx = NULL;
	if ((rc = wal_checkpoint((wal_t *)w, wal_path, xs_dump_fuzzy, &fc)) != XTC_OK)
		return rc;

	if (out_horizon != NULL)
		*out_horizon = horizon;
	return XTC_OK;
}
