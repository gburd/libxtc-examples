/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_wal_seg.c
 *	The segmented WAL (wal_opts_t.segment_bytes, STORAGE_DESIGN 6.2):
 *	  group      committers on one loop and on a 4-loop executor fill
 *	             many small segments; every commit's WAL address names
 *	             its own body (read back from the segment file), LSNs
 *	             are 1..N, and a scan of the segments sees exactly the
 *	             committed records in LSN order with those addresses;
 *	  frames     no frame spans two segments, and a frame larger than
 *	             a segment (direct path) gets one of its own;
 *	  release    wal_set_release lets a roll unlink only whole segments
 *	             below the boundary, oldest first; a scan from a deleted
 *	             segment is XTC_E_NOTFOUND, from the boundary it works;
 *	  reopen     append resumes LSNs and positions past the last
 *	             complete frame, a torn tail of the newest segment is
 *	             dropped, and a newest segment with no header (a roll
 *	             that crashed after its create) is removed;
 *	  pre        the next segment is made ahead of its roll: a commit
 *	             that fills a segment rolls into it, the roll leaves
 *	             the unlinks the release allows to the step after it,
 *	             and a crash while it is unused (with a torn frame at
 *	             the end of the segment before it) reopens past the
 *	             last complete frame, removing it;
 *	  lsn        the LSN never restarts: not after a release at the log
 *	             end plus a roll, a reopen and another roll (no segment
 *	             holds a frame), and not after a crash between a roll's
 *	             unlink and the new segment's first frame;
 *	  chain      a damaged frame in an older segment, or a missing
 *	             middle segment, refuses both the append open and the
 *	             scan (XTC_E_IO): no commit is acknowledged past a point
 *	             recovery cannot read; a segment below the open's
 *	             check_from is not read;
 *	  refuse     wal_checkpoint and wal_truncate
 *	             refuse a segmented log; a one-file log reports wa 0;
 *	  old        a segment of header version 1 (unstamped frames, as
 *	             libxtc-examples 8484024 and earlier wrote them, built
 *	             here byte by byte) is read, frame for frame; the append
 *	             open leaves it as it is and puts the next commit in a new
 *	             segment of version 3, whose frames carry a stamp at every
 *	             512th byte and end in the checksum tag's high byte; the
 *	             chain of both reads back whole, and reopens;
 *	  tail       the newest segment's stop, on segments built byte by
 *	             byte (versions 2 and 3): a flipped bit in the newest
 *	             frame, in two adjacent frames, or in the length field
 *	             where it shortens the frame refuses the log; a 4 KiB
 *	             block zeroed in the middle refuses it when a marked frame
 *	             (a flush boundary, version 3) follows, and reads as a
 *	             tear in version 2; a torn last write (a zero sector in
 *	             it, nothing marked after), a length field a tear split,
 *	             and a length flip that lengthens the newest frame end
 *	             the log there; the marked stamp does not check in a
 *	             version 2 segment or as an inner stamp; a version 2
 *	             newest segment rolls to version 3, whose first flush is
 *	             marked.
 *
 *	Under valgrind it needs --fair-sched=yes, as test/test_valgrind.sh
 *	runs it (with XTC_UNDER_VALGRIND=1).  While a roll writes the new
 *	segment on a blocking-pool thread, every committer on the loop naps
 *	in 20 us steps (wal_nap), so the loop thread never blocks in a
 *	system call; valgrind's default scheduler lock is not fair and the
 *	loop thread keeps taking it, so the pool thread whose pwrite has
 *	returned never runs again and the test hangs.  The kernel's
 *	scheduler has no such starvation (400 native runs pass).  So a
 *	valgrind run without the harness's marker is refused with that
 *	reason, rather than left to hang.
 */

#include <assert.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "wal.h"
#include "xtc.h"
#include "xtc_exec.h"
#include "xtc_loop.h"
#include "xtc_proc.h"
#include "t_tmp.h"

#define SEG_BYTES     (64u * 1024u)
#define N_COMMITTERS  8
#define PER_COMMITTER 200
#define N_COMMITS     (N_COMMITTERS * PER_COMMITTER)
#define FIRST_OFF     (WAL_SEG_HDR + WAL_SEG_BODY_AT)  /* the first body */

static char g_dir[256];
static wal_t *g_wal;
static int g_left;
static uint64_t g_wa[N_COMMITS + 1];     /* by LSN */
static uint32_t g_len[N_COMMITS + 1];
static int g_fail_commit;

/* Record bytes: the committer, the index, and filler so commits differ
 * in size (some near a quarter of a segment). */
static uint32_t
make_rec(char *buf, size_t cap, long id, int i)
{
	int n = snprintf(buf, cap, "rec-%02ld-%04d:", id, i);
	uint32_t fill = (uint32_t)((id * 131 + i * 17) % 3000);

	if ((size_t)n + fill > cap)
		fill = (uint32_t)(cap - (size_t)n);
	memset(buf + n, 'a' + (int)(id % 26), fill);
	return (uint32_t)n + fill;
}

static void
committer_proc(void *arg)
{
	long id = (long)arg;
	char rec[4096];
	int i;

	for (i = 0; i < PER_COMMITTER; i++) {
		uint64_t lsn = 0, wa = 0;
		uint32_t n = make_rec(rec, sizeof rec, id, i);
		if (wal_commit_wa(g_wal, rec, n, &lsn, &wa) != XTC_OK ||
		    lsn == 0 || lsn > N_COMMITS) {
			xtc_atomic_store_i32(&g_fail_commit, 1, xtc_mo_relaxed);
			continue;
		}
		g_wa[lsn] = wa;
		g_len[lsn] = n;
	}
	if (xtc_atomic_fetch_sub_i32(&g_left, 1, xtc_mo_seq_cst) == 1)
		(void)wal_writer_stop(g_wal);
}

static void
seg_path(uint32_t seg, char *out, size_t cap)
{
	snprintf(out, cap, "%s/wal-%08u.log", g_dir, seg);
}

/* Read the `len` body bytes at WAL address wa straight from the
 * segment, leaving out the stamp byte at every 512th byte of the frame
 * (wal.h).  Also 0 if a stamp is zero or the frame's length is not len. */
static int
read_wa(uint64_t wa, void *buf, uint32_t len)
{
	static uint8_t f[8192];
	uint64_t fl = wal_seg_frame_bytes(len), q, i;
	uint8_t *out = buf;
	uint32_t flen;
	char p[300];
	int fd, ok;

	seg_path(WAL_WA_SEG(wa), p, sizeof p);
	if (fl > sizeof f || (fd = open(p, O_RDONLY)) < 0)
		return 0;
	ok = pread(fd, f, fl, (off_t)WAL_WA_OFF(wa) - WAL_SEG_BODY_AT) ==
	    (ssize_t)fl;
	close(fd);
	memcpy(&flen, f + WAL_SEG_LEN_AT, 4);
	if (!ok || flen != len)
		return 0;
	for (i = 0, q = 0; i < fl; i++) {
		if (i % 512 == 0) {
			if (f[i] == 0)
				return 0;
			continue;
		}
		if (q >= 12 && q < 12u + len)
			out[q - 12] = f[i];
		q++;
	}
	return 1;
}

struct scan_acc {
	uint64_t expect, last_wa;
	int count, bad;
};

static int
scan_cb(uint64_t lsn, uint64_t wa, const void *rec, uint32_t len, void *u)
{
	struct scan_acc *a = u;

	if ((a->expect != 0 && lsn != a->expect) || wa <= a->last_wa ||
	    (lsn <= N_COMMITS && g_wa[lsn] != 0 &&
	    (wa != g_wa[lsn] || len != g_len[lsn])))
		a->bad = 1;
	(void)rec;
	a->expect = lsn + 1;
	a->last_wa = wa;
	a->count++;
	return 0;
}

static wal_t *
open_log(int append)
{
	wal_opts_t wo = { 0 };
	wal_t *w = NULL;

	wo.path = g_dir;
	wo.append = append;
	wo.segment_bytes = SEG_BYTES;
	CK(wal_open(&wo, &w) == XTC_OK);
	return w;
}

static void
run_group(int n_loops, const char *tag)
{
	struct scan_acc a = { 0, 0, 0, 0 };
	char rec[4096], got[4096];
	uint32_t lo = 0, cur = 0;
	long c;
	int k, bad = 0;

	memset(g_wa, 0, sizeof g_wa);
	g_wal = open_log(0);
	if (g_wal == NULL)
		return;
	xtc_atomic_store_i32(&g_left, N_COMMITTERS, xtc_mo_seq_cst);
	if (n_loops <= 1) {
		xtc_loop_t *loop = NULL;
		assert(xtc_loop_create(&loop) == XTC_OK);
		assert(wal_writer_spawn(g_wal, loop, NULL) == XTC_OK);
		for (c = 0; c < N_COMMITTERS; c++) {
			xtc_proc_opts_t po = { .size = sizeof(xtc_proc_opts_t),
			    .name = "cmt" };
			xtc_pid_t pid;
			assert(xtc_proc_spawn(loop, committer_proc, (void *)c,
			    &po, &pid) == XTC_OK);
		}
		assert(xtc_loop_run(loop) == XTC_OK);
		xtc_loop_destroy(loop);
	} else {
		xtc_exec_t *exec = NULL;
		assert(xtc_exec_create(&(xtc_exec_opts_t){
		    .size = sizeof(xtc_exec_opts_t), .n_loops = n_loops },
		    &exec) == XTC_OK);
		assert(wal_writer_spawn(g_wal, xtc_exec_loop(exec, 0), NULL) ==
		    XTC_OK);
		for (c = 0; c < N_COMMITTERS; c++) {
			xtc_proc_opts_t po = { .size = sizeof(xtc_proc_opts_t),
			    .name = "cmt" };
			xtc_pid_t pid;
			assert(xtc_proc_spawn(xtc_exec_loop(exec,
			    (int)(c % n_loops)), committer_proc, (void *)c, &po,
			    &pid) == XTC_OK);
		}
		assert(xtc_exec_run(exec) == XTC_OK);
		xtc_exec_destroy(exec);
	}
	CK(!xtc_atomic_load_i32(&g_fail_commit, xtc_mo_relaxed));
	wal_seg_range(g_wal, &lo, &cur);
	CK(lo == 1 && cur > 8);        /* ~4.6 MB in 64 KiB segments */
	/* Every address names its own body, inside one segment. */
	for (k = 1; k <= N_COMMITS; k++) {
		const char *p;
		long id;
		int i;
		if (g_wa[k] == 0 || !read_wa(g_wa[k], got, g_len[k])) {
			bad++;
			continue;
		}
		got[g_len[k] < sizeof got ? g_len[k] : sizeof got - 1] = 0;
		p = got;
		if (sscanf(p, "rec-%2ld-%4d:", &id, &i) != 2 ||
		    make_rec(rec, sizeof rec, id, i) != g_len[k] ||
		    memcmp(rec, got, g_len[k]) != 0 ||
		    WAL_WA_OFF(g_wa[k]) - WAL_SEG_BODY_AT +
		    wal_seg_frame_bytes(g_len[k]) > SEG_BYTES)
			bad++;
	}
	CK(bad == 0);
	wal_close(g_wal);
	CK(wal_scan_segs(g_dir, 0, scan_cb, &a) == XTC_OK);
	CK(a.count == N_COMMITS && !a.bad);
	printf("  group [%s]: %d commits in %u segments, every wa names its "
	    "body, scan in LSN order\n", tag, N_COMMITS, cur);
}

static void
t_big_and_release(void)
{
	struct scan_acc a = { 0, 0, 0, 0 };
	static char big[3u * 1024u * 1024u];
	uint64_t lsn, wa, was[40];
	uint32_t lo, cur, lo2, cur2, k;
	char p[300];
	struct stat sb;
	wal_t *w;
	int i;

	memset(g_wa, 0, sizeof g_wa);
	w = open_log(0);
	if (w == NULL)
		return;
	/* 40 records of 6 KB: about 10 per segment. */
	memset(big, 'z', sizeof big);
	for (i = 0; i < 40; i++)
		CK(wal_commit_wa(w, big, 6000, &lsn, &was[i]) == XTC_OK);
	/* A record larger than a segment, and one larger than a quarter of
	 * the ring (the direct path): each in a segment of its own. */
	CK(wal_commit_wa(w, big, 100000, &lsn, &wa) == XTC_OK);
	CK(WAL_WA_OFF(wa) == FIRST_OFF);
	seg_path(WAL_WA_SEG(wa), p, sizeof p);
	CK(stat(p, &sb) == 0);
	CK(wal_commit_wa(w, big, sizeof big, &lsn, &wa) == XTC_OK);
	CK(WAL_WA_OFF(wa) == FIRST_OFF);
	CK(wal_commit_wa(w, "after", 5, &lsn, &wa) == XTC_OK);
	CK(WAL_WA_OFF(wa) == FIRST_OFF);  /* the big one filled its segment */
	wal_seg_range(w, &lo, &cur);
	CK(lo == 1);
	/* Release below record 20's segment: the next roll unlinks only the
	 * segments before it, and the current one survives a too-high
	 * boundary. */
	wal_set_release(w, was[20]);
	wal_set_release(w, was[3]);    /* lower: ignored */
	CK(wal_roll(w) == XTC_OK);
	wal_seg_range(w, &lo2, &cur2);
	CK(lo2 == WAL_WA_SEG(was[20]) && cur2 == cur + 1);
	for (k = 1; k < lo2; k++) {
		seg_path(k, p, sizeof p);
		CK(stat(p, &sb) != 0);
	}
	seg_path(lo2, p, sizeof p);
	CK(stat(p, &sb) == 0);
	CK(wal_scan_segs(g_dir, was[0], scan_cb, &a) == XTC_E_NOTFOUND);
	CK(wal_scan_segs(g_dir, was[20], scan_cb, &a) == XTC_OK);
	CK(a.count == 40 - 20 + 3 && !a.bad);
	wal_set_release(w, WAL_WA(cur2 + 5, 0));
	CK(wal_roll(w) == XTC_OK);
	wal_seg_range(w, &lo2, &cur2);
	CK(lo2 == cur2);               /* never the current segment */
	wal_close(w);
	printf("  frames/release: a big frame gets its own segment; release "
	    "unlinks whole segments below it, oldest first\n");
}

static void
t_reopen(void)
{
	struct scan_acc a = { 0, 0, 0, 0 };
	uint64_t lsn = 0, wa = 0, wa1 = 0;
	uint32_t lo, cur;
	char p[300];
	wal_t *w;
	int fd, i;

	memset(g_wa, 0, sizeof g_wa);
	w = open_log(0);
	if (w == NULL)
		return;
	for (i = 0; i < 30; i++)
		CK(wal_commit_wa(w, "0123456789abcdef0123456789abcdef", 32,
		    &lsn, &wa) == XTC_OK);
	CK(wal_roll(w) == XTC_OK);
	for (i = 0; i < 5; i++)
		CK(wal_commit_wa(w, "second", 6, &lsn, &wa) == XTC_OK);
	wal_seg_range(w, &lo, &cur);
	wal_close(w);
	/* A torn last frame: a header that promises more than is there. */
	seg_path(cur, p, sizeof p);
	CK((fd = open(p, O_RDWR)) >= 0);
	CK(pwrite(fd, "\xA5\x24\0\0\0\0\0\0\0\x40\0\0\0junk", 17,
	    (off_t)WAL_WA_OFF(wa) + 6 + 8) == 17);
	close(fd);
	w = open_log(1);
	if (w == NULL)
		return;
	CK(wal_commit_wa(w, "third", 5, &lsn, &wa1) == XTC_OK);
	CK(lsn == 36);
	CK(WAL_WA_SEG(wa1) == cur && wa1 == wa + 6 + 8 + WAL_SEG_BODY_AT);
	wal_close(w);
	CK(wal_scan_segs(g_dir, 0, scan_cb, &a) == XTC_OK);
	CK(a.count == 36 && !a.bad);
	/* A newest segment with no header (a roll's create, then a crash):
	 * it never took a frame, so the open removes it. */
	seg_path(cur + 1, p, sizeof p);
	CK((fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0600)) >= 0);
	close(fd);
	w = open_log(1);
	if (w == NULL)
		return;
	CK(wal_commit_wa(w, "fourth", 6, &lsn, &wa) == XTC_OK);
	CK(lsn == 37 && WAL_WA_SEG(wa) == cur &&
	    wa == wa1 + 5 + 8 + WAL_SEG_BODY_AT);
	wal_close(w);
	printf("  reopen: append resumes after a torn tail and after a "
	    "headerless newest segment\n");
}

/*
 * The LSN outlives every segment that held a frame (review B1): with
 * the release at the log end, a roll deletes every segment with a
 * frame.  Both the clean path (roll, reopen, roll again, reopen) and a
 * crash right after the roll's unlink (nothing written after it) must
 * resume past the last LSN issued.
 */
static void
t_lsn(void)
{
	uint64_t lsn = 0, wa = 0;
	uint32_t lo, cur;
	wal_t *w;
	int i;

	w = open_log(0);
	if (w == NULL)
		return;
	for (i = 0; i < 10; i++)
		CK(wal_commit_wa(w, "abcdefgh", 8, &lsn, &wa) == XTC_OK);
	CK(lsn == 10);
	wal_set_release(w, wa + 20);
	CK(wal_roll(w) == XTC_OK);
	wal_seg_range(w, &lo, &cur);
	CK(lo == 1 && cur == 2);
	wal_close(w);
	w = open_log(1);
	if (w == NULL)
		return;
	/* Release the start of segment 2: the roll deletes segment 1, the
	 * only one with a frame.  wal_close writes nothing, so this is also
	 * a crash after the unlink and before segment 3's first frame. */
	wal_seg_range(w, &lo, &cur);
	wal_set_release(w, WAL_WA(cur, 0));
	CK(wal_roll(w) == XTC_OK);
	wal_seg_range(w, &lo, &cur);
	CK(lo == 2 && cur == 3);
	wal_close(w);
	w = open_log(1);
	if (w == NULL)
		return;
	CK(wal_commit_wa(w, "x", 1, &lsn, &wa) == XTC_OK);
	CK(lsn == 11 && WAL_WA_SEG(wa) == 3 && WAL_WA_OFF(wa) == FIRST_OFF);
	wal_close(w);
	printf("  lsn: no restart after every frame-holding segment is "
	    "released\n");
}

/* Commit 3000-byte records until one lands in segment `seg`; the last
 * LSN and address in *lsn, *wa. */
static void
fill_to(wal_t *w, uint32_t seg, uint64_t *lsn, uint64_t *wa)
{
	static char rec[3000];
	int i;

	memset(rec, 'p', sizeof rec);
	for (i = 0; i < 1000 && WAL_WA_SEG(*wa) < seg; i++)
		CK(wal_commit_wa(w, rec, sizeof rec, lsn, wa) == XTC_OK);
}

/* The size of segment seg's file, or -1 if it is not there. */
static long
seg_size(uint32_t seg)
{
	char p[300];
	struct stat sb;

	seg_path(seg, p, sizeof p);
	return stat(p, &sb) == 0 ? (long)sb.st_size : -1;
}

static void
t_pre(void)
{
	struct scan_acc a = { 0, 0, 0, 0 };
	static char blank[2 * WAL_SEG_HDR];
	uint8_t torn[16];
	uint64_t lsn = 0, wa = 0, lsn1 = 0, wa1 = 0, next;
	uint32_t lo, cur;
	char p[300];
	wal_t *w;
	int fd;

	memset(g_wa, 0, sizeof g_wa);
	w = open_log(0);
	if (w == NULL)
		return;
	/* A roll on the commit path makes the next segment after it: no
	 * header yet, zeros through the first frame's block. */
	fill_to(w, 2, &lsn, &wa);
	CK(WAL_WA_SEG(wa) == 2 && seg_size(3) == (long)sizeof blank);
	/* That roll is a switch to it; the unlinks the release allows run
	 * in the step after the roll, not in it. */
	wal_set_release(w, WAL_WA(2, 0));
	fill_to(w, 3, &lsn, &wa);
	wal_seg_range(w, &lo, &cur);
	CK(cur == 3 && lo == 2 && seg_size(1) < 0 && seg_size(4) > 0);
	/* A crash now: the made segment 4 is unused, and segment 3 ends in
	 * a frame whose write was cut short.  wal_close removes segment 4,
	 * so it is put back as the crash leaves it. */
	CK(wal_commit_wa(w, "last", 4, &lsn, &wa) == XTC_OK);
	wal_close(w);
	CK(seg_size(4) < 0);
	seg_path(4, p, sizeof p);
	CK((fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0600)) >= 0 &&
	    write(fd, blank, sizeof blank) == (ssize_t)sizeof blank);
	close(fd);
	seg_path(3, p, sizeof p);
	next = lsn + 1;
	/* A version 2 frame: the stamp, then the lsn and a length that
	 * promises more than is there (wal.h, WAL_SEG_LEN_AT). */
	torn[0] = 0xA5;
	memcpy(torn + 1, &next, 8);
	memcpy(torn + 9, "\x40\0\0\0jun", 7);
	CK((fd = open(p, O_RDWR)) >= 0 &&
	    pwrite(fd, torn, sizeof torn, (off_t)WAL_WA_OFF(wa) + 4 + 8) ==
	    (ssize_t)sizeof torn);
	close(fd);
	/* Recovery and the append open both read segment 3 as the end. */
	CK(wal_scan_segs(g_dir, 0, scan_cb, &a) == XTC_OK && !a.bad);
	CK(a.expect == lsn + 1);
	w = open_log(1);
	if (w == NULL)
		return;
	CK(seg_size(4) < 0);
	CK(wal_commit_wa(w, "after", 5, &lsn1, &wa1) == XTC_OK);
	CK(lsn1 == lsn + 1 && wa1 == wa + 4 + 8 + WAL_SEG_BODY_AT);
	wal_close(w);
	printf("  pre: a roll switches to a segment made ahead of it, unlinks "
	    "follow it; an unused one is removed at reopen\n");
}

static int
count_cb(uint64_t lsn, uint64_t wa, const void *rec, uint32_t len, void *u)
{
	(void)lsn;
	(void)wa;
	(void)rec;
	(void)len;
	(*(int *)u)++;
	return 0;
}

/* The path of segment seg and the file offset of its last frame (each
 * frame of three_segs is FRAME3 bytes): 0, or -1. */
#define FRAME3 ((off_t)wal_seg_frame_bytes(8))
static int
wal_commit_wa_last(uint32_t seg, char *p, size_t cap, off_t *off)
{
	struct stat sb;

	seg_path(seg, p, cap);
	if (stat(p, &sb) != 0)
		return -1;
	/* three_segs puts 10 frames in segment 2, from the header block. */
	*off = (off_t)WAL_SEG_HDR + 9 * FRAME3;
	return 0;
}

/* 30 commits over three segments (10 in 1, 10 in 2, 10 in 3); *mid is
 * the WAL address of a record in segment 2. */
static void
three_segs(uint64_t *mid)
{
	uint64_t lsn = 0, wa = 0;
	wal_t *w;
	int i;

	w = open_log(0);
	if (w == NULL)
		return;
	for (i = 0; i < 30; i++) {
		CK(wal_commit_wa(w, "abcdefgh", 8, &lsn, &wa) == XTC_OK);
		if (i == 15)
			*mid = wa;
		if (i == 9 || i == 19)
			CK(wal_roll(w) == XTC_OK);
	}
	wal_close(w);
}

/*
 * The append open agrees with recovery (review B2): a frame of an older
 * segment damaged (probe p_gap's byte flip), or a middle segment gone,
 * refuses both, so no commit can be acknowledged past the point a scan
 * stops at.  The intact chain still opens and scans all 30.
 */
static void
t_chain(void)
{
	wal_opts_t wo = { 0 };
	uint64_t mid = 0;
	char p[300], q[310];
	uint8_t junk[64];
	off_t off = 0;
	wal_t *w = NULL;
	int fd, n = 0;

	three_segs(&mid);
	CK(WAL_WA_SEG(mid) == 2);
	CK(wal_scan_segs(g_dir, 0, count_cb, &n) == XTC_OK && n == 30);
	seg_path(2, p, sizeof p);
	CK((fd = open(p, O_RDWR)) >= 0);
	CK(pwrite(fd, "X", 1, (off_t)WAL_WA_OFF(mid)) == 1);
	close(fd);
	wo.path = g_dir;
	wo.append = 1;
	wo.segment_bytes = SEG_BYTES;
	CK(wal_open(&wo, &w) == XTC_E_IO);
	n = 0;
	CK(wal_scan_segs(g_dir, 0, count_cb, &n) == XTC_E_IO);
	/* A missing middle segment. */
	three_segs(&mid);
	seg_path(2, p, sizeof p);
	snprintf(q, sizeof q, "%s.away", p);
	CK(rename(p, q) == 0);
	CK(wal_open(&wo, &w) == XTC_E_IO);
	CK(wal_scan_segs(g_dir, 0, count_cb, &n) == XTC_E_IO);
	CK(rename(q, p) == 0);
	n = 0;
	CK(wal_scan_segs(g_dir, 0, count_cb, &n) == XTC_OK && n == 30);
	CK(wal_open(&wo, &w) == XTC_OK);
	wal_close(w);
	/* Segment 2's last frame zeroed: what follows its frames is clean,
	 * so only the LSN step to segment 3's header shows the loss. */
	three_segs(&mid);
	CK(wal_commit_wa_last(2, p, sizeof p, &off) == 0);
	CK((fd = open(p, O_RDWR)) >= 0);
	memset(junk, 0, sizeof junk);
	CK(pwrite(fd, junk, FRAME3, off) == FRAME3);
	close(fd);
	CK(wal_open(&wo, &w) == XTC_E_IO);
	CK(wal_scan_segs(g_dir, 0, count_cb, &n) == XTC_E_IO);
	/* Every frame of segment 2 intact, junk after them: only the
	 * clean-to-the-end check shows it. */
	three_segs(&mid);
	CK(wal_commit_wa_last(2, p, sizeof p, &off) == 0);
	CK((fd = open(p, O_RDWR)) >= 0);
	memset(junk, 0x5A, sizeof junk);
	CK(pwrite(fd, junk, sizeof junk, off + FRAME3) ==
	    (ssize_t)sizeof junk);
	close(fd);
	CK(wal_open(&wo, &w) == XTC_E_IO);
	CK(wal_scan_segs(g_dir, 0, count_cb, &n) == XTC_E_IO);
	/* check_from in segment 3: the damage in segment 2 is below what
	 * a replay from there reads, so the open does not read it either;
	 * damage at or past check_from still refuses it. */
	wo.check_from = WAL_WA(3, 0);
	w = NULL;
	CK(wal_open(&wo, &w) == XTC_OK);
	if (w != NULL)
		wal_close(w);
	wo.check_from = mid;                 /* in segment 2 */
	CK(wal_open(&wo, &w) == XTC_E_IO);
	wo.check_from = 0;
	printf("  chain: a damaged, short or dirty older segment, or a missing "
	    "middle one, refuses the open and the scan; one below check_from "
	    "is not read\n");
}

static int
dump_one(wal_emit_fn emit, void *ctx, void *user)
{
	(void)user;
	emit(ctx, "x", 1);
	return XTC_OK;
}

static void
t_refuse(void)
{
	char one[300];
	wal_opts_t wo = { 0 };
	uint64_t lsn, wa = 99;
	wal_t *w;
	int fd;

	w = open_log(0);
	if (w == NULL)
		return;
	CK(wal_checkpoint(w, g_dir, dump_one, NULL) == XTC_E_INVAL);
	CK(wal_truncate(w) == XTC_E_INVAL);
	wal_close(w);
	t_tmpl(one, sizeof one, "walseg-one");
	CK((fd = mkstemp(one)) >= 0);
	close(fd);
	wo.path = one;
	CK(wal_open(&wo, &w) == XTC_OK);
	CK(wal_commit_wa(w, "a", 1, &lsn, &wa) == XTC_OK && wa == 0);
	CK(wal_roll(w) == XTC_E_INVAL);
	wal_close(w);
	unlink(one);
	printf("  refuse: no compaction or truncate of a segmented log; a "
	    "one-file log has no addresses\n");
}

static void
cleanup(void)
{
	char p[300];
	uint32_t k;

	for (k = 1; k < 4096; k++) {
		seg_path(k, p, sizeof p);
		(void)unlink(p);
	}
	(void)rmdir(g_dir);
}

/* CRC32C, bit by bit (the log's own is wal.c's, static). */
static uint32_t
crc32c(uint32_t c, const uint8_t *p, size_t n)
{
	int k;

	c = ~c;
	while (n-- > 0) {
		c ^= *p++;
		for (k = 0; k < 8; k++)
			c = c & 1 ? (c >> 1) ^ 0x82F63B78u : c >> 1;
	}
	return ~c;
}

#define OLD_N 12

/* Body i of the old segment: zeros for even i (2048 bytes, the payload
 * that holds all-zero sectors), text for odd i. */
static uint32_t
old_body(int i, uint8_t *b)
{
	uint32_t n = i % 2 == 0 ? 2048u : 40u + (uint32_t)i;

	memset(b, i % 2 == 0 ? 0 : 'a' + i, n);
	return n;
}

/* Segment 1 of header version 1 with OLD_N frames (LSNs 1..OLD_N) and
 * the zero fill an old writer left past them. */
static void
old_seg_write(void)
{
	static uint8_t f[4096], zeros[8192];
	uint8_t h[36];
	uint32_t v = 1, seg = 1, len, c;
	uint64_t first = 1, base = 0, lsn, trl;
	off_t at = WAL_SEG_HDR;
	char p[300];
	int fd, i;

	seg_path(1, p, sizeof p);
	CK((fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0600)) >= 0);
	if (fd < 0)
		return;
	memset(h, 0, sizeof h);
	memcpy(h, "SXWALSEG", 8);
	memcpy(h + 8, &v, 4);
	memcpy(h + 12, &seg, 4);
	memcpy(h + 16, &first, 8);
	memcpy(h + 24, &base, 8);
	c = crc32c(0, h, 32);
	memcpy(h + 32, &c, 4);
	CK(pwrite(fd, zeros, WAL_SEG_HDR, 0) == WAL_SEG_HDR);
	CK(pwrite(fd, h, sizeof h, 0) == (ssize_t)sizeof h);
	for (i = 1; i <= OLD_N; i++) {
		lsn = (uint64_t)i;
		len = old_body(i, f + 12);
		memcpy(f, &lsn, 8);
		memcpy(f + 8, &len, 4);
		trl = (uint64_t)0x43524332u << 32 | crc32c(0, f, 12u + len);
		memcpy(f + 12 + len, &trl, 8);
		CK(pwrite(fd, f, 20u + len, at) == (ssize_t)(20u + len));
		at += 20 + (off_t)len;
	}
	CK(pwrite(fd, zeros, sizeof zeros, at) == (ssize_t)sizeof zeros);
	close(fd);
}

struct old_acc {
	uint64_t expect;
	int      count, bad;
};

static int
old_cb(uint64_t lsn, uint64_t wa, const void *rec, uint32_t len, void *u)
{
	static uint8_t b[4096];
	struct old_acc *a = u;
	uint32_t n;

	if (lsn <= OLD_N) {
		n = old_body((int)lsn, b);
	} else if (lsn <= OLD_N + 3) {
		n = 7;
		memcpy(b, "new-rec", 7);
	} else {
		n = 2048;
		memset(b, 0, n);
	}
	if (lsn != a->expect || len != n || memcmp(rec, b, n) != 0 ||
	    (lsn <= OLD_N) != (WAL_WA_SEG(wa) == 1))
		a->bad = 1;
	a->expect = lsn + 1;
	a->count++;
	return 0;
}

/* The version of segment seg (bytes 8..11 of its header), or 0. */
static uint32_t
seg_ver(uint32_t seg)
{
	uint32_t v = 0;
	char p[300];
	int fd;

	seg_path(seg, p, sizeof p);
	if ((fd = open(p, O_RDONLY)) < 0)
		return 0;
	if (pread(fd, &v, 4, 8) != 4)
		v = 0;
	close(fd);
	return v;
}

static void
t_old(void)
{
	struct old_acc a = { 1, 0, 0 };
	uint8_t f[2600];
	uint64_t lsn = 0, wa = 0, fl;
	uint32_t lo, cur, i;
	char p[300];
	wal_opts_t wo;
	wal_t *w;
	int fd, k;

	cleanup();
	CK(mkdir(g_dir, 0700) == 0);
	old_seg_write();
	CK(wal_scan_segs(g_dir, 0, old_cb, &a) == XTC_OK);
	CK(a.count == OLD_N && !a.bad);
	/* An open that defers the upgrade writes nothing: the old segment
	 * stays the newest, until wal_upgrade moves past it. */
	memset(&wo, 0, sizeof wo);
	wo.path = g_dir;
	wo.append = 1;
	wo.segment_bytes = SEG_BYTES;
	wo.defer_upgrade = 1;
	CK(wal_open(&wo, &w) == XTC_OK);
	if (w == NULL)
		return;
	wal_seg_range(w, &lo, &cur);
	CK(lo == 1 && cur == 1);
	seg_path(2, p, sizeof p);
	CK(access(p, F_OK) != 0);
	CK(wal_upgrade(w) == XTC_OK);
	wal_seg_range(w, &lo, &cur);
	CK(lo == 1 && cur == 2);
	CK(seg_ver(1) == 1 && seg_ver(2) == 3);
	CK(wal_upgrade(w) == XTC_OK);           /* a version 3 log: nothing */
	wal_seg_range(w, &lo, &cur);
	CK(cur == 2);
	wal_close(w);
	cleanup();
	CK(mkdir(g_dir, 0700) == 0);
	old_seg_write();
	/* The append open moves past the old segment before any commit. */
	w = open_log(1);
	if (w == NULL)
		return;
	wal_seg_range(w, &lo, &cur);
	CK(lo == 1 && cur == 2);
	CK(seg_ver(1) == 1 && seg_ver(2) == 3);
	for (k = 0; k < 3; k++)
		CK(wal_commit_wa(w, "new-rec", 7, &lsn, &wa) == XTC_OK);
	CK(lsn == OLD_N + 3 && WAL_WA_SEG(wa) == 2);
	/* A long stamped frame: a stamp at every 512th byte, and its last
	 * byte the high byte of the checksum tag (0x43). */
	memset(f, 0, sizeof f);
	CK(wal_commit_wa(w, f, 2048, &lsn, &wa) == XTC_OK);
	wal_close(w);
	fl = wal_seg_frame_bytes(2048);
	seg_path(2, p, sizeof p);
	CK(fl <= sizeof f);
	CK((fd = open(p, O_RDONLY)) >= 0);
	if (fd >= 0) {
		CK(pread(fd, f, fl, (off_t)WAL_WA_OFF(wa) - WAL_SEG_BODY_AT) ==
		    (ssize_t)fl);
		close(fd);
	}
	for (i = 0; i < fl; i += 512)
		CK(f[i] != 0);
	CK(f[fl - 1] == 0x43);
	/* Both segments read back whole, each in its own format. */
	a.expect = 1;
	a.count = a.bad = 0;
	CK(wal_scan_segs(g_dir, 0, old_cb, &a) == XTC_OK);
	CK(a.count == OLD_N + 4 && !a.bad);
	/* A reopen: no second roll, the next LSN follows. */
	w = open_log(1);
	if (w == NULL)
		return;
	wal_seg_range(w, &lo, &cur);
	CK(lo == 1 && cur == 2);
	CK(wal_commit_wa(w, "new-rec", 7, &lsn, &wa) == XTC_OK);
	CK(lsn == OLD_N + 5 && WAL_WA_SEG(wa) == 2);
	wal_close(w);
	printf("  old: a version 1 segment reads frame for frame; the append "
	    "open writes on in a version 3 segment, stamped; a deferred "
	    "upgrade writes nothing until wal_upgrade\n");
}

/*
 * The newest segment's stop (t_tail), on segment 1 built byte by byte:
 * header version `ver`, n frames with text bodies of lens[i] bytes, LSNs
 * 1..n, then zeros.  The frames form flushes of TFLUSH, and in version 3
 * the first frame of each is marked (first stamp 0x5A, wal.c
 * WAL_STAMP_SYNC), as the writer marks a flush that starts once
 * everything before it is durable.  tail_off[i] is frame i + 1's offset.
 */
#define TN     40
#define TBODY  300
#define TFLUSH 5
static off_t tail_off[TN + 1];

/* The stamped image of frame (lsn, body of len) into f, its first stamp
 * `first`: its size (wal_seg_frame_bytes). */
static size_t
tail_frame(uint8_t *f, uint64_t lsn, const uint8_t *body, uint32_t len,
    uint8_t first)
{
	static uint8_t st[20 + 4096];
	uint64_t trl;
	size_t i, n = 0;

	memcpy(st, &lsn, 8);
	memcpy(st + 8, &len, 4);
	memcpy(st + 12, body, len);
	trl = (uint64_t)0x43524332u << 32 | crc32c(0, st, 12u + len);
	for (i = 0; i < 8; i++)
		st[12 + len + i] = (uint8_t)(trl >> (8 * i));
	for (i = 0; i < 20u + len; i++) {
		if (n % 512 == 0) {
			f[n] = n == 0 ? first : 0xA5;
			n++;
		}
		f[n++] = st[i];
	}
	return n;
}

static void
tail_build(uint32_t ver, const uint32_t *lens, int n)
{
	static uint8_t f[8192], body[4096], zeros[8192];
	uint8_t h[36];
	uint32_t seg = 1, c;
	uint64_t first = 1, base = 0;
	off_t at = WAL_SEG_HDR;
	size_t fl;
	char p[300];
	int fd, i;

	cleanup();
	CK(mkdir(g_dir, 0700) == 0);
	seg_path(1, p, sizeof p);
	CK((fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0600)) >= 0);
	if (fd < 0)
		return;
	memset(h, 0, sizeof h);
	memcpy(h, "SXWALSEG", 8);
	memcpy(h + 8, &ver, 4);
	memcpy(h + 12, &seg, 4);
	memcpy(h + 16, &first, 8);
	memcpy(h + 24, &base, 8);
	c = crc32c(0, h, 32);
	memcpy(h + 32, &c, 4);
	CK(pwrite(fd, zeros, WAL_SEG_HDR, 0) == WAL_SEG_HDR);
	CK(pwrite(fd, h, sizeof h, 0) == (ssize_t)sizeof h);
	for (i = 0; i < n; i++) {
		memset(body, 'a' + i % 26, lens[i]);
		fl = tail_frame(f, (uint64_t)i + 1, body, lens[i],
		    ver >= 3 && i % TFLUSH == 0 ? 0x5A : 0xA5);
		CK(fl == wal_seg_frame_bytes(lens[i]));
		CK(pwrite(fd, f, fl, at) == (ssize_t)fl);
		tail_off[i] = at;
		at += (off_t)fl;
	}
	tail_off[n] = at;
	CK(pwrite(fd, zeros, sizeof zeros, at) == (ssize_t)sizeof zeros);
	close(fd);
}

/* XOR the byte at `at` of segment 1 with x. */
static void
tail_flip(off_t at, uint8_t x)
{
	uint8_t b;
	char p[300];
	int fd;

	seg_path(1, p, sizeof p);
	CK((fd = open(p, O_RDWR)) >= 0);
	CK(pread(fd, &b, 1, at) == 1);
	b ^= x;
	CK(pwrite(fd, &b, 1, at) == 1);
	close(fd);
}

/* Zero bytes [a, b) of segment 1. */
static void
tail_zero(off_t a, off_t b)
{
	static const uint8_t zeros[4096];
	char p[300];
	int fd;

	seg_path(1, p, sizeof p);
	CK(b - a <= (off_t)sizeof zeros);
	CK((fd = open(p, O_RDWR)) >= 0);
	CK(pwrite(fd, zeros, (size_t)(b - a), a) == b - a);
	close(fd);
}

/* The scan's rc; *n the frames it read. */
static int
tail_scan(int *n)
{
	*n = 0;
	return wal_scan_segs(g_dir, 0, count_cb, n);
}

/* The log ends after frame `keep`: the scan reads exactly those, and
 * the append open goes on from there. */
static void
tail_cut(int keep)
{
	uint64_t lsn = 0, wa = 0;
	wal_t *w;
	int n;

	CK(tail_scan(&n) == XTC_OK && n == keep);
	w = open_log(1);
	if (w == NULL)
		return;
	CK(wal_commit_wa(w, "after", 5, &lsn, &wa) == XTC_OK &&
	    lsn == (uint64_t)keep + 1);
	wal_close(w);
}

static void
t_tail(void)
{
	uint32_t lens[TN], ver, lo, cur;
	uint64_t lsn = 0, wa = 0;
	off_t s;
	uint8_t b = 0;
	char p[300];
	wal_t *w;
	int i, n, fd;

	for (i = 0; i < TN; i++)
		lens[i] = TBODY;
	for (ver = 2; ver <= 3; ver++) {
		tail_build(ver, lens, TN);
		CK(tail_scan(&n) == XTC_OK && n == TN);
		/* A flipped bit in the newest frame: it is whole, so it was
		 * written in full and changed since. */
		tail_build(ver, lens, TN);
		tail_flip(tail_off[TN - 1] + 100, 0x01);
		CK(tail_scan(&n) == XTC_E_IO && n == TN - 1);
		/* Two adjacent frames, so the frame after the first failing
		 * one fails too. */
		tail_build(ver, lens, TN);
		tail_flip(tail_off[19] + 100, 0x01);
		tail_flip(tail_off[20] + 100, 0x01);
		CK(tail_scan(&n) == XTC_E_IO && n == 19);
		/* The newest frame's length 300 (0x12c) flipped to 44: the
		 * shorter frame it claims ends on a body byte, non-zero, so it
		 * reads as whole and damaged. */
		tail_build(ver, lens, TN);
		tail_flip(tail_off[TN - 1] + WAL_SEG_LEN_AT + 1, 0x01);
		CK(tail_scan(&n) == XTC_E_IO && n == TN - 1);
		/* ... flipped to 556: the frame it claims reaches the zeros
		 * past the log, so it reads as torn (the stated residual). */
		tail_build(ver, lens, TN);
		tail_flip(tail_off[TN - 1] + WAL_SEG_LEN_AT + 1, 0x02);
		tail_cut(TN - 1);
		/* A torn last write: a zero sector in frames 37 to 39 of the
		 * last flush (36 to 40), whole frame 40 after it. */
		tail_build(ver, lens, TN);
		s = (tail_off[36] + 511) & ~(off_t)511;
		CK(s + 512 <= tail_off[39]);
		tail_zero(s, s + 512);
		tail_cut(36);
		/* The 4 KiB block [8192, 12288) zeroed at rest: frames 13 to
		 * 26 fail, 27 to 40 are whole, and frame 31 starts a flush. */
		tail_build(ver, lens, TN);
		CK(tail_off[12] < 8192 && tail_off[26] >= 12288);
		tail_zero(8192, 12288);
		if (ver >= 3)
			CK(tail_scan(&n) == XTC_E_IO && n == 12);
		else
			tail_cut(12);      /* version 2: no mark to tell */
		/* A tear split the newest frame's length field: the frame
		 * starts 502 bytes into a sector (after a frame of 481), and
		 * the sector from its byte 10 on was not written, so its
		 * length reads 0x2c and the frame it claims ends there. */
		lens[0] = 481;
		tail_build(ver, lens, 2);
		lens[0] = TBODY;
		CK(tail_off[1] % 512 == 502);
		tail_zero(tail_off[1] + 10, tail_off[2]);
		tail_cut(1);
	}
	/* The marked stamp: a frame's first stamp in a version 2 segment,
	 * and an inner stamp (frame byte 512) in a version 3 one, does not
	 * check. */
	tail_build(2, lens, TN);
	tail_flip(tail_off[19], 0xA5 ^ 0x5A);
	CK(tail_scan(&n) == XTC_E_IO && n == 19);
	lens[19] = 1200;
	tail_build(3, lens, TN);
	lens[19] = TBODY;
	tail_flip(tail_off[19] + 512, 0xA5 ^ 0x5A);
	CK(tail_scan(&n) == XTC_E_IO && n == 19);
	/* A version 2 newest segment reads, and the append open rolls to a
	 * version 3 one whose first flush is marked. */
	tail_build(2, lens, TN);
	w = open_log(1);
	if (w == NULL)
		return;
	wal_seg_range(w, &lo, &cur);
	CK(lo == 1 && cur == 2 && seg_ver(2) == 3);
	CK(wal_commit_wa(w, "new-rec", 7, &lsn, &wa) == XTC_OK);
	CK(lsn == TN + 1 && WAL_WA_SEG(wa) == 2);
	wal_close(w);
	seg_path(2, p, sizeof p);
	CK((fd = open(p, O_RDONLY)) >= 0 &&
	    pread(fd, &b, 1, (off_t)WAL_SEG_HDR) == 1);
	close(fd);
	CK(b == 0x5A);
	CK(tail_scan(&n) == XTC_OK && n == TN + 1);
	printf("  tail: a whole damaged newest frame, two adjacent ones, and "
	    "a zeroed block before a flush mark refuse the log; a torn last "
	    "write ends it; a version 2 segment rolls to version 3\n");
}

/* 1 when valgrind runs this process: it preloads its vgpreload_*.so. */
static int
under_valgrind(void)
{
	const char *p = getenv("LD_PRELOAD");

	return p != NULL && strstr(p, "vgpreload") != NULL;
}

int
main(void)
{
	if (under_valgrind() && getenv("XTC_UNDER_VALGRIND") == NULL) {
		fprintf(stderr, "test_wal_seg: under valgrind this test needs "
		    "--fair-sched=yes (the default scheduler starves the "
		    "blocking-pool thread writing a new segment while the "
		    "committers nap on the loop); run it as test/test_valgrind.sh "
		    "does: XTC_UNDER_VALGRIND=1 valgrind --fair-sched=yes "
		    "./test_wal_seg\n");
		return 2;
	}
	t_tmpl(g_dir, sizeof g_dir, "walseg");
	if (mkdtemp(g_dir) == NULL) {
		perror("mkdtemp");
		return 1;
	}
	run_group(1, "single-loop");
	run_group(4, "4-loop executor");
	t_big_and_release();
	t_reopen();
	t_pre();
	t_lsn();
	t_chain();
	t_refuse();
	t_old();
	t_tail();
	cleanup();
	if (!g_fail)
		printf("ok test_wal_seg\n");
	return g_fail;
}
