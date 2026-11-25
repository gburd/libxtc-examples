/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/xstore_share.h
 *	What xstore.c shares with xstore_legacy.c, the one-file-WAL
 *	recovery that phase (b) keeps for tests only: the version-key
 *	layout, the reserved table ids, and the few xstore.c helpers the
 *	legacy path calls.  Nothing else includes it.  The engine binary
 *	(sqlxtc-server) and every engine object set but the legacy tests'
 *	link xstore.o without xstore_legacy.o, so the linker proves the
 *	engine cannot reach the legacy path (test/test_legacy_reach.sh).
 */

#ifndef SQLXTC_XSTORE_SHARE_H
#define SQLXTC_XSTORE_SHARE_H

#include <stdint.h>

#include "btree.h"

/* A version key: (tableid:4)(rowid:8)(inverted commit_ts:8), big-endian,
 * so a row's versions sort together, newest first. */
#define XS_VKLEN     20
#define XS_VMAX      4096       /* max row payload bytes (one page-ish) */
/* value[0], the flag byte of every stored version. */
#define XS_F_DELETED 0x01u      /* this version is a tombstone */

/* Reserved table ids.  The table catalog sorts before every table; STEAL
 * spill payloads and the index catalog sort after them.  Index entries
 * are keys led by XS_IDX_LEAD, after every version key. */
#define XS_CAT_TABLEID    0u
#define XS_STAGE_TID      0xFFFFFFFEu   /* STEAL spill payloads */
#define XS_IDXCAT_TABLEID 0xFFFFFFFDu   /* persisted index catalog */
#define XS_IDX_LEAD       0xFEu         /* index-entry key namespace lead byte */

/*
 * The ids of dropped tables, collected by a pass over the tree (version
 * GC, the log dump) from the table catalog, which sorts before every
 * table: an id whose catalog row's newest version (the one the pass
 * keeps) is a tombstone.  The pass then drops that table's rows, which
 * DROP TABLE leaves behind.  Only a tombstoned id counts, never an id
 * with no catalog row: a caller may write rows under an id it never put
 * in the catalog.  If the set cannot grow, the rows stay (a leak, never
 * a loss).
 */
struct xs_dropset {
	uint32_t *id;      /* ascending: the catalog is scanned in order */
	int       n, cap;
};
void xs_dropset_add(struct xs_dropset *d, uint32_t id);
int xs_dropset_has(const struct xs_dropset *d, uint32_t id);
/* The high-water mark a catalog version records, or 0 for a tombstone. */
uint32_t xs_hw_of(const void *vv, uint16_t vl);

/* The version-key codec. */
void enc_vkey(uint32_t tableid, int64_t rowid, uint64_t commit_ts,
    uint8_t out[XS_VKLEN]);
uint32_t dec_tableid(const uint8_t *k);
int64_t dec_rowid(const uint8_t *k);
uint64_t dec_ts(const uint8_t *k);

/* Count a failed tree read (the read-error metric); returns rc. */
int xs_rd_count(int rc);
/* Drop any in-flight commit state an abandoned run left behind. */
void xs_commit_state_reset(void);
/* Forget bt's row log.  NB: nothing may be using it. */
void xs_rl_drop(bt_t *bt);
/* The bt close hook that forgets bt's caches and its row log. */
void xstore_cat_forget(bt_t *bt);

#endif /* SQLXTC_XSTORE_SHARE_H */
