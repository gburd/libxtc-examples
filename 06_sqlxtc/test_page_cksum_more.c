/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_page_cksum_more.c
 *	The page checksum against the damage it exists for, and the
 *	recovery around it.  Each case builds a store of ROWS rows with an
 *	index on v, closes it cleanly (so the next open trusts the page
 *	file and its indexes), and damages the index leaf that holds the
 *	victim row's entry.  A trusted open reads no index leaf, so the
 *	damage is met by an indexed read (SELECT ... WHERE v = ...).  The
 *	torn, misdirect, repair and fence cases run twice:
 *	  at open     the leaf is damaged on disk before the open;
 *	  at read     the open comes up on the good page file, an indexed
 *	              read loads the leaf and serves it right, then the
 *	              leaf is damaged on disk, evicted (an index scan of a
 *	              second table turns the small pool over), and read
 *	              again from the disk.
 *	In both the read must be refused with the checksum named, never
 *	served.  The damage:
 *	  torn        the second half of the leaf is the page's OLD image (a
 *	              torn write);
 *	  misdirect   the leaf holds another leaf's bytes (a misdirected
 *	              write: an intact page at the wrong place);
 *	  repair      a one-bit flip; after the refused read a write is
 *	              refused too, the close does not mark the base clean,
 *	              and the next open rebuilds from the log, every row
 *	              correct again;
 *	  fence       the leaf's right link and upper fence damaged: 1.59
 *	              livelocked in move_right, now the read fails at once.
 *	And once each:
 *	  superblock  page 0 damaged: the open rebuilds from the log;
 *	  oldformat   a store whose superblock says "XBT1" (1.59, no page
 *	              checksums) opens and serves every row (rebuilt from
 *	              the log, which 1.60 reads unchanged);
 *	  root        the root page damaged: the open itself reads it, and
 *	              rebuilds from the log at once (writable, not stopped);
 *	  filenum     the victim's page, intact, copied to the same offset
 *	              of a second file attached to a buffer manager as file
 *	              1 (a row-log run): refused there, while the page file
 *	              still serves it (the seal covers the file number).
 *	The run is bounded by alarm(120): a hang is a failure, not a wait.
 *	A refused read must be an error naming the checksum, never data.
 */

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "engine.h"
#include "btnode.h"
#include "bufmgr.h"
#include "wal.h"
#include "xstore.h"
#include "t_tmp.h"

#define ROWS   400
#define VICTIM 123
#define PS     4096
#define FILLER 3000   /* rows of table f, whose index outgrows the pool */
#define POOL   64     /* frames: the at-read cases evict through it */

static char g_path[256], g_wal[300];

static void
fill(void)
{
	sx_db *h = NULL;
	char sql[300];
	int i;

	CK(sx_storage_open(g_path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)",
	    NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX t_v ON t(v)", NULL) == SX_OK);
	for (i = 0; i < ROWS; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, "
		    "'ROW%05d-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA')", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	/* Table f: about 190 index leaves, so a scan of its index turns a
	 * POOL-frame pool over. */
	CK(sx_exec(h, "CREATE TABLE f(k INTEGER PRIMARY KEY, v TEXT)",
	    NULL) == SX_OK);
	CK(sx_exec(h, "CREATE INDEX f_v ON f(v)", NULL) == SX_OK);
	/* Transactions of 500 rows, below the write buffer's spill mark. */
	for (i = 0; i < FILLER; i++) {
		if (i % 500 == 0)
			CK(sx_exec(h, "BEGIN", NULL) == SX_OK);
		snprintf(sql, sizeof sql, "INSERT INTO f VALUES(%d, "
		    "'F%06d-%0190d')", i, i, 0);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		if (i % 500 == 499)
			CK(sx_exec(h, "COMMIT", NULL) == SX_OK);
	}
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
}

/* The page holding the victim row's value in the page file (-1 if none). */
static off_t
victim_page(const char *tagfmt, int k)
{
	char tag[32], *buf;
	struct stat sb;
	off_t o, at = -1;
	int fd;

	snprintf(tag, sizeof tag, tagfmt, k);
	if ((fd = open(g_path, O_RDONLY)) < 0)
		return -1;
	if (fstat(fd, &sb) != 0 || (buf = malloc((size_t)sb.st_size)) == NULL) {
		close(fd);
		return -1;
	}
	if (pread(fd, buf, (size_t)sb.st_size, 0) == sb.st_size)
		for (o = 0; o + (off_t)strlen(tag) < sb.st_size; o++)
			if (memcmp(buf + o, tag, strlen(tag)) == 0) {
				at = o / PS;
				break;
			}
	free(buf);
	close(fd);
	return at;
}

static int
rw_page(off_t pg, void *buf, int wr)
{
	int fd = open(g_path, O_RDWR), ok;

	if (fd < 0)
		return -1;
	ok = wr ? pwrite(fd, buf, PS, pg * PS) == PS :
	    pread(fd, buf, PS, pg * PS) == PS;
	if (wr)
		(void)fsync(fd);
	close(fd);
	return ok ? 0 : -1;
}

/* SELECT v of row k: 1 = the right value, 0 = refused with an error that
 * names the checksum, -1 = anything else (wrong data, other error). */
static int
read_row(sx_db *h, int k)
{
	char sql[80], want[64];
	const char *v, *e;
	sx_stmt *st = NULL;
	int rc, r = -1;

	snprintf(sql, sizeof sql, "SELECT v FROM t WHERE k = %d", k);
	snprintf(want, sizeof want,
	    "ROW%05d-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", k);
	if (sx_prepare(h, sql, -1, &st, NULL) != SX_OK)
		return -1;
	rc = sx_step(st);
	if (rc == SX_ROW) {
		v = sx_column_text(st, 0);
		if (v != NULL && strcmp(v, want) == 0)
			r = 1;
		else
			fprintf(stderr, "  row %d read back as %s\n", k,
			    v ? v : "(null)");
	} else if (rc == SX_ERROR) {
		e = sx_errmsg(h);
		if (strstr(e, "checksum") != NULL)
			r = 0;
		else
			fprintf(stderr, "  row %d: error %s\n", k, e);
	}
	sx_finalize(st);
	return r;
}

static int
all_rows_ok(void)
{
	sx_db *h = NULL;
	int i, bad = 0;

	if (sx_open(":memory:", &h) != SX_OK)
		return 0;
	for (i = 0; i < ROWS; i++)
		if (read_row(h, i) != 1)
			bad++;
	sx_close(h);
	return bad == 0;
}

static void
setup(const char *name)
{
	int fd;

	t_tmpl(g_path, sizeof g_path, name);
	if ((fd = mkstemp(g_path)) >= 0)
		close(fd);
	snprintf(g_wal, sizeof g_wal, "%s-wal", g_path);
	fill();
}

static void
teardown(void)
{
	(void)sx_storage_close();
	unlink(g_path);
	unlink(g_wal);
}

/* The index leaf of t_v that holds row k's entry (-1 if none).  Leaves
 * store key suffixes under a shared prefix, so each slot's whole key is
 * rebuilt (btnode_full_key) and searched for the row's value. */
static off_t
idx_leaf(int k)
{
	static unsigned char p[PS];
	uint8_t key[1100];
	char tag[32];
	const struct btnode_hdr *hd = (const struct btnode_hdr *)p;
	struct stat sb;
	off_t pg, n;
	uint16_t kl;
	int i;

	snprintf(tag, sizeof tag, "ROW%05d-", k);
	if (stat(g_path, &sb) != 0)
		return -1;
	n = sb.st_size / PS;
	for (pg = 1; pg < n; pg++) {
		if (rw_page(pg, p, 0) != 0 || hd->page_size != PS ||
		    hd->is_leaf != 1)
			continue;
		for (i = 0; i < hd->count; i++)
			if (btnode_full_key(p, i, key, sizeof key, &kl) == 0 &&
			    kl > 5 + strlen(tag) && key[0] == 0xFE &&
			    memmem(key, kl, tag, strlen(tag)) != NULL)
				return pg;
	}
	return -1;
}

/* SELECT v FROM t WHERE v = <row k's value>, through t_v: as read_row. */
static int
read_idx(sx_db *h, int k)
{
	char sql[120];
	sx_stmt *st = NULL;
	const char *v, *e;
	uint64_t seeks = xstore_index_seek_count();
	int rc, r = -1;

	snprintf(sql, sizeof sql, "SELECT v FROM t WHERE v = "
	    "'ROW%05d-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'", k);
	if (sx_prepare(h, sql, -1, &st, NULL) != SX_OK)
		return -1;
	rc = sx_step(st);
	if (rc == SX_ROW) {
		v = sx_column_text(st, 0);
		r = v != NULL && strncmp(v, "ROW", 3) == 0 &&
		    atoi(v + 3) == k ? 1 : -1;
		if (r != 1)
			fprintf(stderr, "  row %d read back as %s\n", k,
			    v ? v : "(null)");
	} else if (rc == SX_ERROR) {
		e = sx_errmsg(h);
		if (strstr(e, "checksum") != NULL)
			r = 0;
		else
			fprintf(stderr, "  row %d: error %s\n", k, e);
	}
	sx_finalize(st);
	CK(xstore_index_seek_count() > seeks);     /* the index served it */
	return r;
}

/* Turn the POOL-frame pool over: one indexed read of each of table f's
 * index leaves (every 10th key; a leaf holds about 16). */
static void
evict_all(sx_db *h)
{
	char sql[300];
	int i;

	for (i = 0; i < FILLER; i += 10) {
		snprintf(sql, sizeof sql, "SELECT k FROM f WHERE v = "
		    "'F%06d-%0190d'", i, 0);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
}

enum dmg { D_TORN, D_MISDIRECT, D_FLIP, D_FENCE };
static const char *const dmg_name[] = { "torn write", "misdirected write",
	"repair", "fence + right link" };

/* The damaged image of leaf pg into img.  Torn: pg's image before and
 * after inserts that land beside the victim's entry, cut at a 512-byte
 * sector boundary where the two differ.  Misdirect: the leaf of row 10.
 * Flip: one bit.  Fence: the right link and the upper fence's length.
 * Torn's inserts change the store, so this runs before any open. */
static int
damage_image(enum dmg d, off_t pg, unsigned char *img)
{
	static unsigned char old[PS];
	sx_db *h = NULL;
	char sql[160];
	uint32_t rs;
	uint16_t hl;
	off_t pa;
	int i, at;

	if (rw_page(pg, img, 0) != 0)
		return -1;
	switch (d) {
	case D_TORN:
		memcpy(old, img, PS);
		CK(sx_storage_open(g_path, POOL) == SX_OK);
		CK(sx_open(":memory:", &h) == SX_OK);
		for (i = 0; h != NULL && i < 4; i++) {
			snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, "
			    "'ROW%05d-B%d')", ROWS + i, VICTIM, i);
			CK(sx_exec(h, sql, NULL) == SX_OK);
		}
		sx_close(h);
		CK(sx_storage_close() == SX_OK);
		if (rw_page(pg, img, 0) != 0)
			return -1;
		for (at = PS - 1; at >= 0 && old[at] == img[at]; at--)
			;
		if (at < 0)
			return -1;
		if (at >= 512)
			memcpy(img + (at & ~511), old + (at & ~511),
			    PS - (size_t)(at & ~511));
		else
			memcpy(img, old, 512);   /* the first sector did not land */
		return 0;
	case D_MISDIRECT:
		if ((pa = idx_leaf(10)) <= 0 || pa == pg)
			return -1;
		return rw_page(pa, img, 0);
	case D_FLIP:
		img[PS - 100] ^= 0x40;
		return 0;
	case D_FENCE:
		memcpy(&rs, img + 12, 4);     /* btnode_hdr.right_sibling */
		rs = rs == 0 ? (uint32_t)pg : 0; /* point it at itself, or cut it */
		memcpy(img + 12, &rs, 4);
		memcpy(&hl, img + 32, 2);     /* btnode_hdr.hi_fence_len */
		hl ^= 0x0101;
		memcpy(img + 32, &hl, 2);
		return 0;
	}
	return -1;
}

/* After a refused read: a write is refused too, naming the checksum; the
 * close does not mark the base clean; the restart rebuilds from the log,
 * with every row right and writes accepted again. */
static void
check_repair(sx_db *h)
{
	struct bm_stats bs;

	CK(sx_exec(h, "INSERT INTO t VALUES(100000, 'x')", NULL) != SX_OK);
	CK(strstr(sx_errmsg(h), "checksum") != NULL);
	sx_close(h);
	(void)sx_storage_close();     /* an error is expected */
	CK(sx_storage_open(g_path, POOL) == SX_OK);
	sx_storage_bm_stats(&bs);
	CK(bs.cksum_failures == 0);
	CK(all_rows_ok());
	h = NULL;
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h != NULL) {
		CK(read_idx(h, VICTIM) == 1);
		CK(sx_exec(h, "INSERT INTO t VALUES(100000, 'x')", NULL) ==
		    SX_OK);
		sx_close(h);
	}
	CK(sx_storage_close() == SX_OK);
}

/* One damage, met at the open (at_read 0) or after the leaf was read
 * good and evicted (at_read 1).  The indexed read must be refused. */
static void
t_damage(enum dmg d, int at_read)
{
	static unsigned char img[PS];
	struct bm_stats bs;
	sx_db *h = NULL;
	off_t pg;
	int r;

	setup("ckdmg");
	CK((pg = idx_leaf(VICTIM)) > 0);
	if (pg <= 0 || damage_image(d, pg, img) != 0) {
		CK(0);
		teardown();
		return;
	}
	if (!at_read)
		CK(rw_page(pg, img, 1) == 0);
	CK(sx_storage_open(g_path, POOL) == SX_OK);
	CK(sx_storage_cksum_rebuilds() == 0);   /* the open read no leaf */
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL) {
		teardown();
		return;
	}
	if (at_read) {
		CK(read_idx(h, VICTIM) == 1);  /* the good leaf, served */
		CK(rw_page(pg, img, 1) == 0);
		evict_all(h);
		/* Nothing failed yet: the next failure is the reload of pg
		 * (only a load from the disk checks a page). */
		sx_storage_bm_stats(&bs);
		CK(bs.cksum_failures == 0);
	}
	r = read_idx(h, VICTIM);
	sx_storage_bm_stats(&bs);
	CK(r == 0);
	CK(bs.cksum_failures >= 1);
	printf("  %s, %s: refused (%llu checksum failures)\n", dmg_name[d],
	    at_read ? "at read" : "at open",
	    (unsigned long long)bs.cksum_failures);
	if (d == D_FLIP) {
		check_repair(h);
		printf("  repair: write refused after the damage; restart "
		    "rebuilt all %d rows\n", ROWS);
	} else
		sx_close(h);
	teardown();
}

static void
t_superblock(void)
{
	static unsigned char p[PS];

	setup("cksuper");
	CK(rw_page(0, p, 0) == 0);
	p[20] ^= 0x01;                    /* the height word of the superblock */
	CK(rw_page(0, p, 1) == 0);
	CK(sx_storage_open(g_path, 256) == SX_OK);
	CK(all_rows_ok());
	CK(sx_storage_close() == SX_OK);
	printf("  superblock: damaged page 0 -> rebuilt from the log\n");
	teardown();
}

static void
t_oldformat(void)
{
	static unsigned char p[PS];
	struct stat sb;
	off_t n, i;

	setup("ckold");
	/* A 1.59 store: superblock "XBT1" with no checksum slot, 40-byte
	 * node headers.  This build never reads its data pages (they are
	 * zeroed here to prove it): it rebuilds the page file from the log,
	 * whose format is unchanged. */
	CK(stat(g_path, &sb) == 0);
	n = sb.st_size / PS;
	CK(rw_page(0, p, 0) == 0);
	memcpy(p, "1TBX", 4);             /* 0x58425431, little-endian */
	memset(p + PS - 40, 0, 8);        /* no checksum slot in 1.59 */
	CK(rw_page(0, p, 1) == 0);
	memset(p, 0, PS);
	for (i = 1; i < n; i++)
		CK(rw_page(i, p, 1) == 0);
	CK(sx_storage_open(g_path, 256) == SX_OK);
	CK(all_rows_ok());
	CK(sx_storage_close() == SX_OK);
	/* The rebuilt store is a trusted 1.60 one from then on: with the
	 * log gone, the rows come from the page file alone. */
	unlink(g_wal);
	CK(sx_storage_open(g_path, 256) == SX_OK);
	CK(all_rows_ok());
	CK(sx_storage_close() == SX_OK);
	printf("  oldformat: a 1.59 store opens (rebuilt from the log), and "
	    "is trusted after its first clean close\n");
	teardown();
}

/* The root page damaged.  The open reads it itself (the index catalog
 * load descends from the root), so the open must notice and rebuild from
 * the log at once -- coming up fail-stopped, refusing every write until
 * another restart, would be the wrong answer. */
static void
t_root(void)
{
	static unsigned char p[PS];
	struct bm_stats bs;
	sx_db *h = NULL;
	uint64_t root = 0;

	setup("ckroot");
	CK(rw_page(0, p, 0) == 0);
	memcpy(&root, p + 8, 8);          /* bt_super.root_pid */
	CK(root > 0);
	if (root == 0) { teardown(); return; }
	CK(rw_page((off_t)root, p, 0) == 0);
	p[100] ^= 0x10;
	CK(rw_page((off_t)root, p, 1) == 0);
	CK(sx_storage_open(g_path, 256) == SX_OK);
	sx_storage_bm_stats(&bs);
	/* The trusted open saw the failure (2, the catalog load and its
	 * retry, checked with a probe in sx_storage_open) and reopened on a
	 * fresh page file: its counters start at zero. */
	CK(bs.cksum_failures == 0);
	CK(all_rows_ok());
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h != NULL) {
		CK(sx_exec(h, "INSERT INTO t VALUES(100000, 'x')", NULL) ==
		    SX_OK);           /* not fail-stopped */
		sx_close(h);
	}
	CK(sx_storage_close() == SX_OK);
	printf("  root: damaged root page -> the open rebuilt from the log, "
	    "writable\n");
	teardown();
}

/* A page the engine wrote, read through a buffer manager as page `pg`
 * of file 0 (accepted) and of file 1, a copy of the page file at the
 * same offsets (refused): the file number is in the seal. */
static void
t_filenum(void)
{
	char cpy[320];
	static unsigned char p[PS];
	bm_opts_t o = BM_OPTS_DEFAULT;
	bm_frame_t *f;
	bm_t *bm = NULL;
	off_t pg;
	int fd;

	setup("ckfile");
	CK((pg = victim_page("ROW%05d-", VICTIM)) > 0);
	if (pg <= 0) { teardown(); return; }
	CK(rw_page(pg, p, 0) == 0);
	snprintf(cpy, sizeof cpy, "%s.run", g_path);
	CK((fd = open(cpy, O_RDWR | O_CREAT | O_TRUNC, 0600)) >= 0);
	if (fd >= 0) {
		CK(pwrite(fd, p, PS, pg * PS) == PS);
		close(fd);
	}
	o.path = g_path;
	o.page_size = PS;
	o.n_frames = 16;
	o.reopen = 1;
	o.lsn_off = 0;
	o.cksum_off = BTNODE_CKSUM_OFF;
	o.cksum = wal_crc32c;
	CK(bm_create(&o, &bm) == XTC_OK);
	if (bm != NULL) {
		CK(bm_file_attach(bm, 1, cpy) == XTC_OK);
		CK(bm_fix_pid(bm, BM_PID_MAKE(0, pg), &f) == XTC_OK);
		if (!g_fail)
			bm_unfix(bm, f, 0);
		CK(bm_fix_pid(bm, BM_PID_MAKE(1, pg), &f) == XTC_E_IO);
		CK(bm_cksum_failures(bm, NULL) == 1);
		bm_destroy(bm);
	}
	unlink(cpy);
	printf("  filenum: a page-file page at the same offset of file 1 is "
	    "refused\n");
	teardown();
}

int
main(void)
{
	int d;

	/* A damaged page must fail a read, not hang it: bound the whole run
	 * (all six cases take well under a second here). */
	alarm(120);
	CK(sx_init() == SX_OK);
	for (d = D_TORN; d <= D_FENCE; d++) {
		t_damage((enum dmg)d, 0);
		t_damage((enum dmg)d, 1);
	}
	t_superblock();
	t_oldformat();
	t_root();
	t_filenum();
	if (!g_fail)
		printf("ok test_page_cksum_more\n");
	return g_fail;
}
