/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_page_checksum.c
 *	A corrupted data page must not be returned as committed data.
 *
 *	A clean close marks the page file trusted, and the next open reads
 *	it without replaying the log.  Data pages carry an LSN but no
 *	checksum, so a single bad byte in the page file -- a latent sector
 *	error, a misdirected or torn write that landed after the clean
 *	close -- is read back as if it were committed.  This test:
 *	  1. writes ROWS rows with a known value, indexed, closes cleanly
 *	     (the rows are in the row log; each value's one copy in the page
 *	     file is its entry in an index leaf);
 *	  2. flips one byte inside one entry's value in the page file;
 *	  3. reopens and reads that row through the index, which loads the
 *	     damaged leaf.
 *	PASS: the read reports an error, or the value is intact (the
 *	engine detected the damage and repaired it from the log).
 *	FAIL: the corrupted bytes come back as the row's value, or the
 *	read answers without the row (the damaged entry no longer matches).
 *
 *	Also: the victim's page on disk carries the file-0 seal, the CRC32C
 *	of the page with its CRC word as zero and the page number in the
 *	pid word -- the page file's format is unchanged by multi-file page
 *	ids (the file number seeds the sum only for files other than 0).
 */

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "btnode.h"
#include "engine.h"
#include "wal.h"
#include "t_tmp.h"

#define ROWS   200
#define VICTIM 123

/* 1 if the 4 KiB page image `p` read at page `pg` of the page file has
 * the file-0 seal: [crc32c of the page, CRC word zero][pg] at
 * BTNODE_CKSUM_OFF, little-endian. */
static int
seal_is_file0(const char *p, off_t pg)
{
	static const uint8_t z[4];
	const uint8_t *u = (const uint8_t *)p + BTNODE_CKSUM_OFF;
	uint32_t c, crc, pid;

	c = wal_crc32c(0, p, BTNODE_CKSUM_OFF);
	c = wal_crc32c(c, z, 4);
	c = wal_crc32c(c, p + BTNODE_CKSUM_OFF + 4,
	    4096 - BTNODE_CKSUM_OFF - 4);
	crc = (uint32_t)u[0] | (uint32_t)u[1] << 8 | (uint32_t)u[2] << 16 |
	    (uint32_t)u[3] << 24;
	pid = (uint32_t)u[4] | (uint32_t)u[5] << 8 | (uint32_t)u[6] << 16 |
	    (uint32_t)u[7] << 24;
	return crc == c && pid == (uint32_t)pg;
}

int
main(void)
{
	char path[256], wal[300], sql[160], tag[32], *buf = NULL;
	const char *v;
	sx_db *h = NULL;
	sx_stmt *st = NULL;
	struct stat sb;
	off_t o, at = -1;
	int i, fd, rc, copies = 0;

	t_tmpl(path, sizeof path, "pagecksum");
	if ((fd = mkstemp(path)) >= 0)
		close(fd);
	snprintf(wal, sizeof wal, "%s-wal", path);

	CK(sx_init() == SX_OK);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)",
	    NULL) == SX_OK);
	/* The rows live in the row log; the index puts each value in an
	 * index leaf of the page file, the one copy there. */
	CK(sx_exec(h, "CREATE INDEX t_v ON t(v)", NULL) == SX_OK);
	for (i = 0; i < ROWS; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, "
		    "'ROW%05d-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA')", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	sx_close(h);
	h = NULL;
	CK(sx_storage_close() == SX_OK);
	if (g_fail)
		goto out;

	/* One bad byte in the victim row's value, on disk. */
	snprintf(tag, sizeof tag, "ROW%05d-", VICTIM);
	CK((fd = open(path, O_RDWR)) >= 0);
	CK(fstat(fd, &sb) == 0);
	CK((buf = malloc((size_t)sb.st_size)) != NULL);
	if (g_fail)
		goto out;
	CK(pread(fd, buf, (size_t)sb.st_size, 0) == sb.st_size);
	/* The victim's index entry: leaf keys are prefix-compressed, so
	 * find it by its full key, and damage a byte of its stored suffix
	 * (the value's tail, past any shared prefix). */
	for (o = 4096; o + 4096 <= sb.st_size; o += 4096) {
		const struct btnode_hdr *hd = (const void *)(buf + o);
		uint8_t key[1100];
		const void *sk, *sv;
		uint16_t kl, skl, svl;

		if (hd->page_size != 4096 || hd->is_leaf != 1)
			continue;
		for (i = 0; i < hd->count; i++)
			if (btnode_full_key(buf + o, i, key, sizeof key, &kl) == 0 &&
			    key[0] == 0xFE && memmem(key, kl, tag,
			    strlen(tag)) != NULL &&
			    btnode_get(buf + o, i, &sk, &skl, &sv, &svl) == 0 &&
			    skl > 20) {
				/* 12 bytes before the suffix's end: inside the
				 * value, ahead of the 8-byte rowid. */
				at = (off_t)((const char *)sk - buf) + skl - 12;
				copies++;
			}
	}
	CK(copies == 1);
	if (at >= 0)
		CK(seal_is_file0(buf + (at / 4096) * 4096, at / 4096));
	if (at >= 0)
		CK(pwrite(fd, "B", 1, at) == 1);
	(void)fsync(fd);
	close(fd);
	if (g_fail)
		goto out;

	/* Trusted reopen, read the victim. */
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_prepare(h, "SELECT v FROM t WHERE v >= 'ROW00123-' AND "
	    "v < 'ROW00124-'", -1, &st, NULL) == SX_OK);
	if (g_fail)
		goto out;
	rc = sx_step(st);
	if (rc == SX_ROW) {
		v = sx_column_text(st, 0);
		if (v != NULL && strchr(v, 'B') != NULL) {
			fprintf(stderr, "FAIL test_page_checksum: one corrupted "
			    "byte in the page file was returned as committed "
			    "data: %s\n", v);
			g_fail = 1;
		} else
			printf("value intact after corruption: %s\n",
			    v ? v : "(null)");
	} else if (rc == SX_DONE) {
		/* The value comes from the row log, so damage in the index
		 * shows as a row the index no longer finds: a wrong answer. */
		fprintf(stderr, "FAIL test_page_checksum: a corrupted index "
		    "page answered without the row\n");
		g_fail = 1;
	} else
		printf("corrupted page refused (rc %d)\n", rc);
	sx_finalize(st);
	st = NULL;
out:
	if (st != NULL)
		sx_finalize(st);
	if (h != NULL)
		sx_close(h);
	(void)sx_storage_close();
	free(buf);
	t_store_rm(path);
	unlink(wal);
	if (!g_fail)
		printf("ok test_page_checksum\n");
	return g_fail;
}
