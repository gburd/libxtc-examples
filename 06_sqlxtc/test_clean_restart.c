/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_clean_restart.c
 *	The two halves of a store and what each one restarts from.  The rows
 *	live in the row log (the run files and the WAL in <path>-wal); the
 *	page file holds the indexes and the superseded row versions.  We
 *	populate a store and shut it down cleanly (which flushes the page
 *	file and marks its superblock clean), flush part of the rows into a
 *	run first, then:
 *	  - DELETE the page file and reopen: every row is still there (the
 *	    row log holds them, in its run and its WAL), the crash open
 *	    starting a fresh page file and rebuilding the indexes;
 *	  - commit more and reopen normally: the trusted page file and the
 *	    row log serve all of them;
 *	  - DELETE the row log's directory and reopen over the trusted page
 *	    file: refused, since that page file is not the data, and refused
 *	    again by a second open, with the page file unchanged (size and
 *	    mtime) both times; the same after a crash (an untrusted page
 *	    file), and for a 2.2 page file whose one-file log was deleted;
 *	  - lose the newest WAL segment (64 KiB segments): after a clean
 *	    close the open finds the log ending short of where the close
 *	    left it, and after a crash whose flush boundary is in that
 *	    segment the replay finds the boundary past the newest segment
 *	    left; both are refused, twice, never opened short, and
 *	    neither refusal deletes a stray run file from the directory;
 *	  - flip one byte in the MIDDLE of the newest segment's frames: the
 *	    frame it lands in stops checking, but whole frames follow it, so
 *	    this is damage at rest and not the torn tail a crash leaves; it
 *	    is refused, twice, with the segment unchanged, rather than the
 *	    log being cut there and the commits after it dropped;
 *	  - the legacy one-file-WAL recovery (xstore_recover, _inplace,
 *	    xstore_checkpoint_wal, xstore_fuzzy_checkpoint) refuses the
 *	    engine's store without writing the page file, and the store
 *	    still serves;
 *	  - a store from before the row log (a one-file log at <path>-wal,
 *	    sqlxtc as shipped in v2026.11.23, 2.1.x, and earlier): refused
 *	    with an error naming that format and the upgrade steps, and
 *	    nothing in the store changed; that format's page file beside a
 *	    row-log directory is named as such, not as missing segments;
 *	  - a run file the MANIFEST names missing: refused, naming it.
 *	Plain asserts; off-loop (synchronous bufmgr I/O).
 */

#include <dirent.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "engine.h"
#include "btree.h"        /* bt_bm */
#include "wal.h"          /* WAL_SEG_HDR */
#include "xstore.h"
#include "xtc.h"
#include "t_tmp.h"


/* Open a fresh handle, count rows in t (creating the vtab binding). -1 on err. */
static int
count_rows(void)
{
	sx_db *h = NULL;
	sx_stmt *st = NULL;
	int n = -1;
	if (sx_open(":memory:", &h) != SX_OK)
		return -1;
	(void)sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v)", NULL);
	if (sx_prepare(h, "SELECT count(*) FROM t", -1, &st, NULL) == SX_OK) {
		if (sx_step(st) == SX_ROW) n = (int)sx_column_int64(st, 0);
		sx_finalize(st);
	}
	sx_close(h);
	return n;
}

/* A store from before the row log: a page file and a one-file log at
 * <path>-wal.  The open must refuse it, say on stderr that it is the
 * one-file-log format of the releases that shipped it, point at the
 * upgrade steps, and leave both files as they were. */
static void
old_format(const char *path)
{
	char wal[300], err[300], msg[1024];
	struct stat a, b;
	int fd, saved;
	ssize_t n;

	t_store_rm(path);
	snprintf(wal, sizeof wal, "%s-wal", path);
	snprintf(err, sizeof err, "%s.err", path);
	CK((fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600)) >= 0);
	if (fd >= 0) {
		CK(write(fd, "XBT2page", 8) == 8);
		close(fd);
	}
	CK((fd = open(wal, O_WRONLY | O_CREAT | O_TRUNC, 0600)) >= 0);
	if (fd >= 0) {
		CK(write(fd, "oldlog", 6) == 6);
		close(fd);
	}
	CK(stat(path, &a) == 0);
	fflush(stderr);
	saved = dup(2);
	fd = open(err, O_WRONLY | O_CREAT | O_TRUNC, 0600);
	if (fd >= 0) { dup2(fd, 2); close(fd); }
	CK(sx_storage_open(path, 64) != SX_OK);
	fflush(stderr);
	dup2(saved, 2);
	close(saved);
	memset(msg, 0, sizeof msg);
	if ((fd = open(err, O_RDONLY)) >= 0) {
		n = read(fd, msg, sizeof msg - 1);
		(void)n;
		close(fd);
	}
	CK(strstr(msg, "one-file write-ahead log") != NULL &&
	    strstr(msg, "v2026.11.23, 2.1.x, and earlier") != NULL &&
	    strstr(msg, "Upgrading from an older store") != NULL);
	CK(stat(path, &b) == 0 && b.st_size == a.st_size);
	CK(stat(wal, &b) == 0 && S_ISREG(b.st_mode) && b.st_size == 6);
	unlink(err);
	unlink(wal);
	printf("  old format: refused: %s", msg);
}

/* Open `path` with stderr captured into msg (cap bytes): the open's rc. */
static int
open_msg(const char *path, char *msg, size_t cap)
{
	char err[300];
	int fd, saved, rc;
	ssize_t n;

	snprintf(err, sizeof err, "%s.err", path);
	fflush(stderr);
	saved = dup(2);
	fd = open(err, O_WRONLY | O_CREAT | O_TRUNC, 0600);
	if (fd >= 0) { dup2(fd, 2); close(fd); }
	rc = sx_storage_open(path, 64);
	fflush(stderr);
	dup2(saved, 2);
	close(saved);
	memset(msg, 0, cap);
	if ((fd = open(err, O_RDONLY)) >= 0) {
		n = read(fd, msg, cap - 1);
		(void)n;
		close(fd);
	}
	unlink(err);
	return rc;
}

/* A clean-closed store in runs, one run file moved away (REVIEW-phaseb
 * S8): the open must refuse, twice, and say which file and why; with
 * the file back every row is there. */
static void
run_missing(const char *path)
{
	char wal[300], from[700], to[700], sql[96], msg[1024];
	sx_db *h = NULL;
	int i;

	t_store_rm(path);
	snprintf(wal, sizeof wal, "%s-wal", path);
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v)", NULL) ==
	    SX_OK);
	for (i = 0; i < 90; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, %d)", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		if (i % 30 == 29)
			CK(sx_storage_checkpoint() == SX_OK);
	}
	sx_close(h);
	CK(sx_storage_close() == SX_OK);
	snprintf(from, sizeof from, "%s/rl-2.run", wal);
	snprintf(to, sizeof to, "%s.rl-2.keep", path);
	CK(rename(from, to) == 0);
	for (i = 0; i < 2; i++) {
		CK(open_msg(path, msg, sizeof msg) != SX_OK);
		CK(strstr(msg, "rl-2.run, named by the MANIFEST, cannot be "
		    "opened") != NULL && strstr(msg, "No such file") != NULL);
	}
	printf("  run file missing: refused twice: %s", msg);
	CK(rename(to, from) == 0);
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 90);
	sx_storage_close();
	t_store_rm(path);
}

/* A clean-closed page file of the one-file-log format beside a row-log
 * directory (REVIEW-phaseb N5): refused, named as an older build's page
 * file, not blamed on missing WAL segments.  That format's clean close
 * set superblock word 4 (its "tail recorded"; the reviewer's v2026.11.23
 * store has it), which this format never writes; the test sets it on a
 * row-log store before its clean close, the one difference the open can
 * see. */
static void
old_page_file(const char *path)
{
	char msg[1024];
	sx_db *h = NULL;
	struct stat a, b;
	int k;

	t_store_rm(path);
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY)", NULL) == SX_OK);
	sx_close(h);
	bt_set_ext(sx_storage_bt(), 4, 1);
	CK(sx_storage_close() == SX_OK);
	CK(stat(path, &a) == 0);
	for (k = 0; k < 2; k++) {
		CK(open_msg(path, msg, sizeof msg) != SX_OK);
		CK(strstr(msg, "was written by an older sqlxtc") != NULL &&
		    strstr(msg, "WAL segments are missing") == NULL);
		CK(stat(path, &b) == 0 && b.st_size == a.st_size &&
		    b.st_mtim.tv_nsec == a.st_mtim.tv_nsec);
	}
	printf("  older page file beside a row log: refused twice: %s", msg);
	t_store_rm(path);
}

/* The newest segment's live frames: the offset just past them.  Walking
 * is the only way to find a frame start, so this is the same walk the
 * log's own scan makes, with no checksum check. */
static off_t
live_end(int fd)
{
	off_t at = WAL_SEG_HDR;
	uint8_t hdr[12];
	uint32_t len;

	for (;;) {
		if (pread(fd, hdr, sizeof hdr, at) != (ssize_t)sizeof hdr)
			return at;
		memcpy(&len, hdr + 8, 4);
		if (len == 0 || len > (1u << 24))
			return at;              /* the preallocated zeros */
		at += 12 + (off_t)len + 8;
	}
}

/*
 * A byte flipped in the MIDDLE of the newest segment's frames
 * (REVIEW-phaseb S6).  The frame it falls in stops checking, and the
 * rule "the first frame that does not check ends the newest segment"
 * would end the log there and drop every acknowledged commit after it:
 * at 1/4, 1/2 and 3/4 of the live frames, 1500 of 2000 rows, 1000, and
 * 500.  That rule is for a TORN TAIL, which a crash or a kill leaves and
 * which nothing follows.  Here whole frames follow, so the open must
 * refuse, say the damage is inside the log, and change nothing (a second
 * open refuses the same way), after a crash and after a clean close
 * alike.
 */
static void
mid_flip(const char *path, int pct)
{
	char wal[300], seg[700], sql[300], msg[1024];
	struct stat a, b;
	sx_db *h = NULL;
	off_t live, at;
	uint8_t byte;
	int i, fd, k;

	t_store_rm(path);
	snprintf(wal, sizeof wal, "%s-wal", path);
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	if (h == NULL)
		return;
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	for (i = 0; i < 2000; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, '%0100d')",
		    i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	sx_close(h);
	/* A crash, so the whole log is the nursery the open replays: every
	 * one of the 2000 rows is a frame the flip can orphan. */
	sx_storage_abandon();

	snprintf(seg, sizeof seg, "%s/wal-%08u.log", wal, 1u);
	CK((fd = open(seg, O_RDWR)) >= 0);
	if (fd < 0)
		return;
	live = live_end(fd);
	at = WAL_SEG_HDR + (live - WAL_SEG_HDR) * pct / 100;
	CK(pread(fd, &byte, 1, at) == 1);
	byte ^= 0x40;
	CK(pwrite(fd, &byte, 1, at) == 1);
	close(fd);

	CK(stat(seg, &a) == 0);
	for (k = 0; k < 2; k++) {
		int rc = open_msg(path, msg, sizeof msg);
		CK(rc != SX_OK);
		if (rc == SX_OK) {
			/* The loss this guards against: the log was cut at the
			 * damaged frame and the commits after it are gone. */
			printf("  a byte flipped %d%% in: OPENED, serving %d of "
			    "2000 acknowledged rows\n", pct, count_rows());
			(void)sx_storage_close();
			break;
		}
		CK(strstr(msg, "the damage is inside the log, not a torn "
		    "tail") != NULL);
		CK(stat(seg, &b) == 0 && b.st_size == a.st_size &&
		    b.st_mtim.tv_sec == a.st_mtim.tv_sec &&
		    b.st_mtim.tv_nsec == a.st_mtim.tv_nsec);
		if (k == 1)
			printf("  a byte flipped %d%% into the newest segment's "
			    "frames: refused twice, the segment unchanged\n",
			    pct);
	}
	t_store_rm(path);
}

/* Open `path` twice with its row log gone: both opens must refuse, and
 * neither may change the page file (size, mtime) or create the WAL
 * directory.  `what` names the case. */
static void
refused_twice(const char *path, const char *what)
{
	char wal[300];
	struct stat a, b;
	int k;

	snprintf(wal, sizeof wal, "%s-wal", path);
	CK(stat(path, &a) == 0 && a.st_size > 0);
	for (k = 0; k < 2; k++) {
		CK(sx_storage_open(path, 64) != SX_OK);
		CK(stat(path, &b) == 0);
		CK(b.st_size == a.st_size);
		CK(b.st_mtim.tv_sec == a.st_mtim.tv_sec &&
		    b.st_mtim.tv_nsec == a.st_mtim.tv_nsec);
		CK(access(wal, F_OK) != 0);
	}
	printf("  %s: refused twice, page file unchanged\n", what);
}

/* Delete the highest-numbered WAL segment of `wal`. */
static void
rm_newest_segment(const char *wal)
{
	char p[700], best[300] = "";
	DIR *dh;
	struct dirent *e;

	if ((dh = opendir(wal)) == NULL)
		return;
	while ((e = readdir(dh)) != NULL)
		if (strncmp(e->d_name, "wal-", 4) == 0 &&
		    strcmp(e->d_name, best) > 0)
			snprintf(best, sizeof best, "%s", e->d_name);
	closedir(dh);
	snprintf(p, sizeof p, "%s/%s", wal, best);
	CK(best[0] != '\0' && unlink(p) == 0);
}

/* A store in 64 KiB segments: 1400 rows of 200 bytes, a flush after
 * the first 200, and, when `flush_last`, another flush after the last
 * (so the boundary is in the newest segment).  Then a clean close
 * (`crash` 0) or a crash, the newest segment deleted, and two opens:
 * both must refuse. */
static void
lost_tail(const char *path, int crash, int flush_last, const char *what)
{
	char wal[300], sql[300], stray[400];
	sx_db *h = NULL;
	int i, k;

	t_store_rm(path);
	snprintf(wal, sizeof wal, "%s-wal", path);
	sx_storage_set_segment(64u << 10);
	CK(sx_storage_open(path, 256) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", NULL) ==
	    SX_OK);
	for (i = 0; i < 1400; i++) {
		snprintf(sql, sizeof sql, "INSERT INTO t VALUES(%d, '%0200d')",
		    i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		if (i == 199)
			CK(sx_storage_checkpoint() == SX_OK);
	}
	if (flush_last)
		CK(sx_storage_checkpoint() == SX_OK);
	sx_close(h);
	if (crash)
		sx_storage_abandon();
	else
		CK(sx_storage_close() == SX_OK);
	rm_newest_segment(wal);
	/* A stray run file, as a flush that died before its MANIFEST rename
	 * leaves: a refused open must not delete it (the sweep runs only
	 * once a store opens). */
	snprintf(stray, sizeof stray, "%s/rl-999.run", wal);
	CK((i = open(stray, O_WRONLY | O_CREAT | O_EXCL, 0600)) >= 0);
	if (i >= 0)
		close(i);
	for (k = 0; k < 2; k++) {
		int rc = sx_storage_open(path, 256);
		CK(rc != SX_OK);
		if (rc == SX_OK)
			(void)sx_storage_close();
	}
	CK(access(stray, F_OK) == 0);
	sx_storage_set_segment(0);
	t_store_rm(path);
	printf("  %s: refused twice\n", what);
}

int
main(void)
{
	char path[256], wal[300];
	sx_db *h = NULL;
	int i;

	t_tmpl(path, sizeof path, "cleanrestart");
	{ int fd = mkstemp(path); if (fd >= 0) close(fd); }
	snprintf(wal, sizeof wal, "%s-wal", path);

	CK(sx_init() == SX_OK);

	/* ---- populate, then shut down cleanly ---- */
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(sx_open(":memory:", &h) == SX_OK);
	CK(sx_exec(h, "CREATE TABLE t(k INTEGER PRIMARY KEY, v)", NULL) == SX_OK);
	for (i = 0; i < 50; i++) {
		char sql[64];
		snprintf(sql, sizeof sql, "INSERT INTO t(k,v) VALUES(%d,'row%d');", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
	}
	sx_close(h);
	sx_storage_close();                       /* flushes base + marks clean */

	/* ---- delete the page file: the row log alone rebuilds it ---- */
	CK(unlink(path) == 0);
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 50);

	/* new commits after the rebuild are durable too, half of them in a
	 * run (the flush), half in the WAL */
	CK(sx_open(":memory:", &h) == SX_OK);
	for (i = 50; i < 60; i++) {
		char sql[64];
		snprintf(sql, sizeof sql, "INSERT INTO t(k,v) VALUES(%d,'row%d');", i, i);
		CK(sx_exec(h, sql, NULL) == SX_OK);
		if (i == 54)
			CK(sx_storage_checkpoint() == SX_OK);
	}
	sx_close(h);
	sx_storage_close();

	/* ---- ordinary clean reopen serves all 60 ---- */
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 60);
	/* ---- the legacy one-file-WAL recovery refuses an engine store,
	 * before it changes anything (xstore.h LEGACY) ---- */
	CK(xstore_recover(sx_storage_bt(), wal) == XTC_E_INVAL);
	CK(xstore_recover_inplace(sx_storage_bt(), NULL, wal, NULL) ==
	    XTC_E_INVAL);
	/* The two checkpoints too, before bm_checkpoint writes the page
	 * file: with a page dirty (an UPDATE's superseded version), its
	 * size and mtime do not move. */
	{
		struct stat a, b;
		uint64_t hz = 0;
		sx_db *u = NULL;

		CK(sx_open(":memory:", &u) == SX_OK);
		CK(sx_exec(u, "UPDATE t SET v = 'upd' WHERE k = 1", NULL) ==
		    SX_OK);
		sx_close(u);
		CK(stat(path, &a) == 0);
		CK(xstore_checkpoint_wal(sx_storage_bt(), sx_storage_wal(),
		    wal) == XTC_E_INVAL);
		CK(xstore_fuzzy_checkpoint(sx_storage_bt(),
		    bt_bm(sx_storage_bt()), sx_storage_wal(), wal, &hz) ==
		    XTC_E_INVAL);
		CK(stat(path, &b) == 0 && b.st_size == a.st_size &&
		    b.st_mtim.tv_sec == a.st_mtim.tv_sec &&
		    b.st_mtim.tv_nsec == a.st_mtim.tv_nsec && hz == 0);
	}
	CK(count_rows() == 60);
	sx_storage_close();
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 60);
	sx_storage_close();

	/* ---- the row log gone: the trusted page file is refused ---- */
	{
		char d[300];
		snprintf(d, sizeof d, "%s.keep", path);
		CK(rename(wal, d) == 0);
		refused_twice(path, "clean close, row log gone");
		CK(rename(d, wal) == 0);
	}
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 60);
	/* ---- a crash, then the row log gone: refused the same way ---- */
	{
		char d[300];
		sx_storage_abandon();
		snprintf(d, sizeof d, "%s.keep", path);
		CK(rename(wal, d) == 0);
		refused_twice(path, "crash, row log gone");
		CK(rename(d, wal) == 0);
	}
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 60);
	sx_storage_close();
	/* ---- the MANIFEST kept, every WAL segment gone ---- */
	{
		char d[300], from[700], to[700];
		DIR *dh;
		struct dirent *e;
		struct stat a, b;
		snprintf(d, sizeof d, "%s.segs", path);
		CK(mkdir(d, 0700) == 0);
		if ((dh = opendir(wal)) != NULL) {
			while ((e = readdir(dh)) != NULL) {
				if (strncmp(e->d_name, "wal-", 4) != 0)
					continue;
				snprintf(from, sizeof from, "%s/%s", wal, e->d_name);
				snprintf(to, sizeof to, "%s/%s", d, e->d_name);
				CK(rename(from, to) == 0);
			}
			closedir(dh);
		}
		CK(stat(path, &a) == 0);
		CK(sx_storage_open(path, 64) != SX_OK);
		CK(sx_storage_open(path, 64) != SX_OK);
		CK(stat(path, &b) == 0 && b.st_size == a.st_size &&
		    b.st_mtim.tv_nsec == a.st_mtim.tv_nsec);
		printf("  MANIFEST kept, segments gone: refused twice\n");
		if ((dh = opendir(d)) != NULL) {
			while ((e = readdir(dh)) != NULL) {
				if (e->d_name[0] == '.')
					continue;
				snprintf(from, sizeof from, "%s/%s", d, e->d_name);
				snprintf(to, sizeof to, "%s/%s", wal, e->d_name);
				CK(rename(from, to) == 0);
			}
			closedir(dh);
		}
		(void)rmdir(d);
	}
	CK(sx_storage_open(path, 64) == SX_OK);
	CK(count_rows() == 60);
	sx_storage_close();
	/* ---- a 2.2 page file whose one-file log was deleted ---- */
	{
		int fd;
		t_store_rm(path);
		CK((fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600)) >= 0);
		if (fd >= 0) {
			CK(write(fd, "XBT2page", 8) == 8);
			close(fd);
		}
		refused_twice(path, "2.2 page file, its log deleted");
	}

	lost_tail(path, 0, 0, "clean close, newest segment lost");
	lost_tail(path, 1, 1, "crash, the segment of the boundary lost");
	mid_flip(path, 25);
	mid_flip(path, 50);
	mid_flip(path, 75);
	old_format(path);
	run_missing(path);
	old_page_file(path);
	(void)sx_shutdown();

	t_store_rm(path);

	if (g_fail) { fprintf(stderr, "test_clean_restart: FAILED\n"); return 1; }
	printf("test_clean_restart: the row log rebuilds a lost page file; a lost "
	    "row log is refused\n");
	return 0;
}
