/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/wal.c
 *	Write-ahead log: a log buffer with parallel insert and group commit
 *	for committers on fibers and plain threads alike.  See the comment
 *	above struct wal for the algorithm and where each part comes from
 *	(Berkeley DB, JE, InnoDB, the PostgreSQL async WAL series).  Writes
 *	go through libxtc async file I/O (xtc_aio): native io_uring
 *	completion where the leader runs on a capable loop, a blocking-pool
 *	offload elsewhere, inline off a loop.  The log fd is O_DSYNC, so a
 *	flush is one write (wal_open_fd); the simulator keeps
 *	write + fdatasync for its crash model.
 */

#include "wal.h"

#include "xtc_aio.h"
#include "xtc_async.h"    /* xtc_yield */
#include "xtc_blocking.h" /* xtc_blocking_run: a segment roll's open/unlink */
#include "xtc_proc.h"
#include "xtc_sync.h"     /* xtc_notify: waiters park (fiber) or block (thread) */
#include "xtc_sim.h"      /* XTC_SIM_BUGGIFY -- DST pessimal batching (no-op in prod) */
#include "sx_dst.h"       /* DST planted bugs (no-op in prod) */
#include "xtc_io.h"       /* xtc_io_backend_name */
#include "xtc_log.h"      /* XTC_LOG_WARN_F: the open names a discarded tail */
#include "xtc_fs.h"       /* xtc_fs_dio_align */

#include <dirent.h>     /* wal_seg_list */
#include <errno.h>
#include <fcntl.h>
#include <sys/file.h>   /* flock: wal_hold_writes */
#include <sys/stat.h>   /* mkdir */
#include <pthread.h>
#include "xtc_atomic.h"
#include "xtc_runtime.h"
#include <stdint.h>
#include <stdio.h>      /* snprintf, rename */
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>    /* struct iovec: xtc_aio_pwritev */
#include <time.h>
#include <unistd.h>
#if defined(__GNUC__) && defined(__x86_64__)
#include <nmmintrin.h>      /* _mm_crc32_* (SSE4.2, per-function target) */
#elif defined(__GNUC__) && defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>       /* __crc32c* */
#endif

/* The message that stops the writer proc. */
#define WAL_KIND_STOP    'S'
/* The message that asks the writer proc to run wal_bg_job. */
#define WAL_KIND_PRE     'P'

#define WAL_REC_HDR      12u     /* on-disk per-record header: u64 lsn + u32 len */
#define WAL_REC_CRC      8u      /* on-disk per-record trailer: u64 checksum */

/*
 * The stamped frame of a version 2 or 3 segment.  A frame's bytes are cut
 * into 512-byte blocks counted from the frame's first byte; byte 0 of
 * every block is WAL_STAMP (in version 3 the first block's may be
 * WAL_STAMP_SYNC instead, a flush boundary: see wal_tail_is_torn), and
 * the other 511 carry the frame as below (lsn, len, body, trailer) in
 * order.  The blocks count from the frame and not
 * from the file, so a frame's size depends only on its body, and the
 * reservation (which sizes a frame before its offset is known) is the
 * same as for a plain frame.  The trailer goes out little-endian, so
 * the frame's last byte is the high byte of WAL_SUM_TAG.  So every
 * 512-byte FILE sector that a written frame reaches holds a non-zero byte
 * of it, whatever the payload: the sector's share of the frame is its
 * start (a stamp), its end (the tag byte), or 512 bytes of its middle,
 * which hold exactly one block start (a stamp).  That is what lets the
 * open read an all-zero share as a sector the write never reached
 * (wal_tail_is_torn).  The checksum is over the unstamped bytes, and the
 * reader checks every stamp besides.  It must: a frame of a zero BLOB
 * whose middle sector a torn write never reached reads back with the
 * right data and only its stamp missing, and accepted, it would sit in
 * the log with an all-zero share, where a later flipped bit in it would
 * read as a tear.  One flipped bit cannot zero a share (each stamp value
 * has four bits set, the tag byte three).
 * One-file logs (segment_bytes 0) have no header to carry a version and
 * keep the plain frame.
 */
#define WAL_STAMP        0xA5u
#define WAL_STAMP_RUN    511u    /* frame bytes a block carries */
/* The first stamp of a frame that a flush wrote once everything before it
 * was durable (version 3: wal_flush_locked); eight bits from WAL_STAMP. */
#define WAL_STAMP_SYNC   0x5Au
_Static_assert((WAL_STAMP ^ WAL_STAMP_SYNC) == 0xFFu,
    "one flipped bit cannot turn one stamp into the other");

/* The bytes a frame with a body of len takes in the file. */
static inline uint64_t
wal_flen(int stamped, uint32_t len)
{
	return stamped ? wal_seg_frame_bytes(len) :
	    WAL_REC_HDR + (uint64_t)len + WAL_REC_CRC;
}
_Static_assert(WAL_SEG_BODY_AT == 1u + WAL_REC_HDR &&
    WAL_SEG_LEN_AT == 1u + 8u && WAL_STAMP_RUN == 511u,
    "wal.h's description of the stamped frame");

/* The offset of a frame's body from the frame's start. */
static inline uint32_t
wal_boff(int stamped)
{
	return stamped ? WAL_SEG_BODY_AT : WAL_REC_HDR;
}

static void
wal_le64_put(uint8_t *b, uint64_t v)
{
	int i;

	for (i = 0; i < 8; i++)
		b[i] = (uint8_t)(v >> (8 * i));
}

static uint64_t
wal_le64_get(const uint8_t *b)
{
	uint64_t v = 0;
	int i;

	for (i = 7; i >= 0; i--)
		v = (v << 8) | b[i];
	return v;
}

/* The trailer bytes of a frame: little-endian in a stamped frame, host
 * order in a plain one (as every build before the stamp wrote it). */
static void
wal_trl_put(uint8_t *trl, uint64_t crc, int stamped)
{
	if (stamped)
		wal_le64_put(trl, crc);
	else
		memcpy(trl, &crc, WAL_REC_CRC);
}

/* A sink for a frame's bytes, in order: 1, or 0 to stop (a failed write). */
typedef int (*wal_put_fn)(void *ctx, const void *src, size_t n);

/* Emit the stamped image of the frame (hdr, body, trl) through put, with
 * `stamp` as the stamp byte: 1, or 0 if put stopped. */
static int
wal_stamp_emit(const uint8_t *hdr, const void *body, uint32_t len,
    const uint8_t *trl, uint8_t stamp, wal_put_fn put, void *ctx)
{
	const uint8_t *src[3] = { hdr, body, trl }, *p;
	size_t n[3] = { WAL_REC_HDR, len, WAL_REC_CRC }, room = 0, k;
	int i;

	for (i = 0; i < 3; i++) {
		for (p = src[i]; n[i] > 0; p += k, n[i] -= k, room -= k) {
			if (room == 0) {
				if (!put(ctx, &stamp, 1))
					return 0;
				room = WAL_STAMP_RUN;
			}
			k = n[i] < room ? n[i] : room;
			if (!put(ctx, p, k))
				return 0;
		}
	}
	return 1;
}

/*
 * Per-record on-disk layout is now [u64 lsn][u32 len][body:len][u64 crc].
 * The trailer is a checksum over the header bytes (lsn+len) and the body
 * (a tagged CRC32C, or the 64-bit FNV-1a of logs written before it: see
 * wal_sum_ok).  It makes every record self-checking: recovery can
 * tell a COMPLETE record from a torn one instead of decoding garbage.
 *
 * Torn-tail detection (Increment 1, the root fix): a crash mid-append
 * leaves a partial trailing record whose 4-byte length may read as a
 * plausible-but-wrong value < WAL_MAX_REC.  Without a checksum the scan
 * trusted that length and handed the garbage body to the decoder, whose
 * length/id fields then drove unbounded allocations (multi-GB balloon /
 * OOM on a genuinely torn STEAL base).  With
 * the trailer, wal_scan / wal_scan_tail recompute the checksum and
 * treat a MISMATCH exactly as end-of-log: the scan stops at the torn
 * tail and no torn record ever reaches xl_parse_*.  Both xstore_recover
 * and xstore_recover_inplace run through this verified scan, so neither
 * can decode a torn record.  This is the standard ARIES/Stasis
 * technique (a log record is self-checking).
 *
 * Group commit: the checksum is over each LOGICAL record, not the
 * fsync'd batch -- batch_add stamps a trailer per record before they
 * share one pwrite+fdatasync, so a batch that is torn mid-write fails
 * the checksum of exactly the first incomplete record and the scan
 * stops there, keeping every complete record ahead of it.
 *
 * This is an example engine with no external on-disk-format compat
 * requirement, so the format bump needs no version negotiation.
 */

/* 64-bit FNV-1a, continued from h over n bytes.  Byte-at-a-time FNV is
 * a serial multiply chain (~1 byte per 4 cycles), and the reopen scan ran
 * it over every byte of the log: unrolling 8 bytes per iteration lets the
 * compiler schedule the loads and xors ahead of the multiplies.  Same
 * byte order, same result: the on-disk checksum is unchanged. */
#define WAL_FNV_PRIME 1099511628211ull
static uint64_t
wal_fnv(uint64_t h, const uint8_t *p, size_t n)
{
	while (n >= 8) {
		h = (h ^ p[0]) * WAL_FNV_PRIME;
		h = (h ^ p[1]) * WAL_FNV_PRIME;
		h = (h ^ p[2]) * WAL_FNV_PRIME;
		h = (h ^ p[3]) * WAL_FNV_PRIME;
		h = (h ^ p[4]) * WAL_FNV_PRIME;
		h = (h ^ p[5]) * WAL_FNV_PRIME;
		h = (h ^ p[6]) * WAL_FNV_PRIME;
		h = (h ^ p[7]) * WAL_FNV_PRIME;
		p += 8;
		n -= 8;
	}
	while (n-- > 0)
		h = (h ^ *p++) * WAL_FNV_PRIME;
	return h;
}
#define WAL_FNV_BASIS 1469598103934665603ull

/*
 * CRC32C (Castagnoli), the checksum of every frame written since the
 * byte-serial FNV-1a: the TPC-C W=10 replay spent 89% of its time in
 * wal_fnv (1.1 GB/s).  x86-64 SSE4.2 and ARMv8 have a CRC32C instruction
 * (8 bytes per op); elsewhere slice-by-8 tables.  Same value either way
 * (test_wal_crc), so the log bytes never depend on the host.
 *
 * The trailer of a CRC32C frame is (WAL_SUM_TAG << 32) | crc32c(header
 * and body); an FNV frame's trailer is its 64-bit FNV-1a.  The header is
 * unchanged, so the frame length, and every parser of it, is too.  A
 * reader accepts a frame if the tagged CRC32C or the FNV-1a matches
 * (wal_sum_ok): old logs, and logs that a newer build appended to, read
 * frame by frame, and an FNV frame whose hash happens to carry the tag is
 * still accepted.  A torn frame passes only if both 32-bit halves match
 * by chance.  The preallocated zeros still end the log: their trailer is
 * untagged and a zero-length frame's FNV-1a is never 0.  A build older
 * than this one reads the first CRC32C frame as the end of the log.
 */
#define WAL_SUM_TAG 0x43524332u           /* "2CRC" */
/* The last byte of a stamped frame (the trailer's, little-endian). */
_Static_assert((WAL_SUM_TAG >> 24) != 0,
    "a stamped frame's last byte, the high byte of WAL_SUM_TAG, is non-zero");
#if defined(WAL_C32C_HW)
/* set by the build: test_wal_crc_sw builds with -DWAL_C32C_HW=0 */
#elif defined(__GNUC__) && defined(__BYTE_ORDER__) && \
    __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__ && \
    (defined(__x86_64__) || \
    (defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)))
#define WAL_C32C_HW 1           /* a CRC32C instruction (x86: if SSE4.2) */
#else
#define WAL_C32C_HW 0
#endif
static uint32_t        wal_c32c_tab[8][256];
static pthread_once_t  wal_c32c_once = PTHREAD_ONCE_INIT;
static int             wal_c32c_hw;          /* set once by wal_c32c_init */

static void
wal_c32c_init(void)
{
	uint32_t c;
	int i, k;
	for (i = 0; i < 256; i++) {
		for (c = (uint32_t)i, k = 0; k < 8; k++)
			c = (c >> 1) ^ (c & 1 ? 0x82f63b78u : 0);
		wal_c32c_tab[0][i] = c;
	}
	for (i = 0; i < 256; i++)
		for (k = 1; k < 8; k++)
			wal_c32c_tab[k][i] = (wal_c32c_tab[k - 1][i] >> 8) ^
			    wal_c32c_tab[0][wal_c32c_tab[k - 1][i] & 0xff];
#if WAL_C32C_HW && defined(__x86_64__)
	wal_c32c_hw = __builtin_cpu_supports("sse4.2") ? 1 : 0;
#else
	wal_c32c_hw = WAL_C32C_HW;
#endif
}

/* The CRC register c continued over n bytes (no pre/post inversion). */
static uint32_t
wal_c32c_sw(uint32_t c, const uint8_t *p, size_t n)
{
	uint64_t v;
	while (n >= 8) {
		/* bytes in stream order, whatever the host's byte order */
		v = (uint64_t)p[0] | (uint64_t)p[1] << 8 | (uint64_t)p[2] << 16 |
		    (uint64_t)p[3] << 24 | (uint64_t)p[4] << 32 |
		    (uint64_t)p[5] << 40 | (uint64_t)p[6] << 48 |
		    (uint64_t)p[7] << 56;
		v ^= c;
		c = wal_c32c_tab[7][v & 0xff] ^ wal_c32c_tab[6][(v >> 8) & 0xff] ^
		    wal_c32c_tab[5][(v >> 16) & 0xff] ^ wal_c32c_tab[4][(v >> 24) & 0xff] ^
		    wal_c32c_tab[3][(v >> 32) & 0xff] ^ wal_c32c_tab[2][(v >> 40) & 0xff] ^
		    wal_c32c_tab[1][(v >> 48) & 0xff] ^ wal_c32c_tab[0][v >> 56];
		p += 8;
		n -= 8;
	}
	while (n-- > 0)
		c = (c >> 8) ^ wal_c32c_tab[0][(c ^ *p++) & 0xff];
	return c;
}

#if WAL_C32C_HW && defined(__x86_64__)
__attribute__((target("sse4.2"))) static uint32_t
wal_c32c_hwfn(uint32_t c, const uint8_t *p, size_t n)
{
	uint64_t v, c64 = c;
	while (n >= 8) {
		memcpy(&v, p, 8);
		c64 = _mm_crc32_u64(c64, v);
		p += 8;
		n -= 8;
	}
	c = (uint32_t)c64;
	while (n-- > 0)
		c = _mm_crc32_u8(c, *p++);
	return c;
}
#elif WAL_C32C_HW
static uint32_t
wal_c32c_hwfn(uint32_t c, const uint8_t *p, size_t n)
{
	uint64_t v;
	while (n >= 8) {
		memcpy(&v, p, 8);
		c = __crc32cd(c, v);
		p += 8;
		n -= 8;
	}
	while (n-- > 0)
		c = __crc32cb(c, *p++);
	return c;
}
#else
#define wal_c32c_hwfn wal_c32c_sw
#endif

#ifndef WAL_C32C_INIT_HOOK
#define WAL_C32C_INIT_HOOK()    ((void)0)   /* test_wal_crc_once */
#endif

static void
wal_c32c_init_crit(void)
{
	WAL_C32C_INIT_HOOK();
	wal_c32c_init();
}

/*
 * The table is built once, by whichever fiber checksums first.  Under
 * involuntary preemption a fiber preempted inside the init would leave
 * every other fiber of its loop blocking that loop's OS thread in
 * pthread_once, so the init can never finish: the whole loop wedges.  A
 * proc critical section defers the preemption tick for the call (as
 * wal_lock does); off a proc it is a no-op.
 */
static uint32_t
wal_c32c(uint32_t c, const uint8_t *p, size_t n)
{
	xtc_proc_critical_enter();
	(void)pthread_once(&wal_c32c_once, wal_c32c_init_crit);
	xtc_proc_critical_leave();
	return wal_c32c_hw > 0 ? wal_c32c_hwfn(c, p, n) : wal_c32c_sw(c, p, n);
}

/* CRC32C for other layers (the page checksum, bufmgr), so the engine has
 * one implementation: crc 0 starts a sum, a returned value continues one. */
uint32_t
wal_crc32c(uint32_t crc, const void *p, size_t n)
{
	return ~wal_c32c(~crc, p, n);
}

/* The trailer of a CRC32C frame from the CRC register over the frame. */
#define WAL_SUM_TRL(c) (((uint64_t)WAL_SUM_TAG << 32) | (uint32_t)~(c))

/* 1 if trl checks the frame f[0, WAL_REC_HDR + len) (header + body). */
static int
wal_sum_ok(uint64_t trl, const uint8_t *f, uint32_t len)
{
	if ((uint32_t)(trl >> 32) == WAL_SUM_TAG &&
	    trl == WAL_SUM_TRL(wal_c32c(~0u, f, WAL_REC_HDR + (size_t)len)))
		return 1;
	return wal_fnv(WAL_FNV_BASIS, f, WAL_REC_HDR + (size_t)len) == trl;
}

/* The trailer of a new frame: CRC32C over the header (lsn+len) and the
 * body.  Not cryptographic -- it only needs to catch a torn/partial tail
 * record, where the trailing 8 bytes are either missing (short read) or
 * do not match a body the writer never finished. */
static uint64_t
wal_rec_crc(uint64_t lsn, uint32_t len, const void *body)
{
	uint8_t hdr[WAL_REC_HDR];

	memcpy(hdr, &lsn, 8);
	memcpy(hdr + 8, &len, 4);
	return WAL_SUM_TRL(wal_c32c(wal_c32c(~0u, hdr, WAL_REC_HDR), body, len));
}

static off_t
wal_fsize(int fd)
{
	off_t e = lseek(fd, 0, SEEK_END);
	return e < 0 ? 0 : e;
}

/*
 * A buffered frame reader for the sequential scans.  The scans used to
 * issue three preads per frame (header, trailer, body in 64 KiB chunks)
 * and a fourth to hand the body to the callback; this keeps a window of
 * the file (WAL_RD_ONE bytes) and serves every frame that fits in it
 * from memory, refilling with one pread when the next frame runs past
 * the window.  A frame larger than the window is verified in chunks
 * straight from the file, so a torn tail whose length field is garbage
 * never drives an allocation.  buf == NULL (no memory) degrades to the
 * chunked path for every frame.
 */
#define WAL_RD_ONE (1u << 20)
struct wal_rd {
	int      fd;
	off_t    fsize;
	int      stamped;             /* frames of a version 2 or 3 segment */
	int      synced;              /* version 3: WAL_STAMP_SYNC is legal */
	uint8_t *buf;                 /* WAL_RD_ONE bytes, or NULL */
	uint8_t *dec;                 /* stamped: WAL_RD_ONE bytes, or NULL */
	off_t    woff;                /* file offset of buf[0] */
	size_t   wlen;                /* valid bytes in buf */
};

/* The scans read the log front to back: POSIX_FADV_SEQUENTIAL doubles
 * the kernel's read-ahead window for the fd, so the next reads are under
 * way while the scan checksums and replays the window it has (TPC-C
 * W=10 replay, cold: 0.762 s -> 0.677 s; a plain read of the file takes
 * 0.62 s).  Advice only: no byte a read returns changes. */
static void
wal_rd_seq(int fd)
{
	(void)xtc_fs_fadvise(fd, 0, 0, XTC_FS_ADVICE_SEQUENTIAL);
}

static void
wal_rd_init(struct wal_rd *r, int fd, int buffered)
{
	r->fd = fd;
	r->fsize = wal_fsize(fd);
	r->stamped = 0;
	r->synced = 0;
	if (buffered)
		wal_rd_seq(fd);
	r->buf = buffered ? malloc(WAL_RD_ONE) : NULL;
	r->dec = NULL;
	r->woff = 0;
	r->wlen = 0;
}

/* A pointer to file bytes [off, off + n) if they are (or, after one
 * refill, become) inside the window; NULL otherwise. */
static const uint8_t *
wal_rd_at(struct wal_rd *r, off_t off, size_t n)
{
	ssize_t got;
	if (r->buf == NULL || n > WAL_RD_ONE)
		return NULL;
	if (off >= r->woff && (uint64_t)(off - r->woff) + n <= r->wlen)
		return r->buf + (off - r->woff);
	do {
		got = pread(r->fd, r->buf, WAL_RD_ONE, off);
	} while (got < 0 && errno == EINTR);
	r->woff = off;
	r->wlen = got > 0 ? (size_t)got : 0;
	return n <= r->wlen ? r->buf : NULL;
}

/*
 * Verify the frame at `off` of the file without trusting its length
 * field: returns 1 with *lsn / *len when a COMPLETE frame with a
 * matching checksum is there, 0 at the end of the log (EOF, a torn
 * header, body or trailer, or a checksum mismatch).  *body points at the
 * body inside the reader's window when the whole frame is there, else it
 * is NULL (the caller preads the body).  A record body larger than
 * WAL_MAX_REC (a big transaction) is checksummed in chunks -- the scans
 * used to stop at any record over 16 MiB, which LOST an acknowledged big
 * transaction and every commit after it in recovery (test_wal_bigtxn).
 * The length must also fit in the file.
 */
static int wal_rd_frame_st(struct wal_rd *r, off_t off, uint64_t *lsn,
    uint32_t *len, const uint8_t **body);
static int wal_rd_frame_v1(struct wal_rd *r, off_t off, uint64_t *lsn,
    uint32_t *len, const uint8_t **body);

static int
wal_rd_frame(struct wal_rd *r, off_t off, uint64_t *lsn, uint32_t *len,
    const uint8_t **body)
{
	*body = NULL;
	if (off < 0 || off + (off_t)wal_boff(r->stamped) > r->fsize)
		return 0;
	if (r->stamped)
		return wal_rd_frame_st(r, off, lsn, len, body);
	return wal_rd_frame_v1(r, off, lsn, len, body);
}

/* wal_rd_frame for a plain frame (a one-file log, a version 1 segment). */
static int
wal_rd_frame_v1(struct wal_rd *r, off_t off, uint64_t *lsn, uint32_t *len,
    const uint8_t **body)
{
	uint8_t hdr[WAL_REC_HDR], trl[WAL_REC_CRC], chunk[64 * 1024];
	const uint8_t *p;
	uint64_t crc, h, fl;
	uint32_t done, c, k;
	int tagged, pass;

	if ((p = wal_rd_at(r, off, WAL_REC_HDR)) != NULL)
		memcpy(hdr, p, WAL_REC_HDR);
	else if (pread(r->fd, hdr, WAL_REC_HDR, off) != (ssize_t)WAL_REC_HDR)
		return 0;
	memcpy(lsn, hdr, 8);
	memcpy(len, hdr + 8, 4);
	fl = (uint64_t)WAL_REC_HDR + *len + WAL_REC_CRC;
	if ((uint64_t)off + fl > (uint64_t)r->fsize)
		return 0;                    /* runs past the end: torn */
	if ((p = wal_rd_at(r, off, (size_t)fl)) != NULL) {
		memcpy(&crc, p + WAL_REC_HDR + *len, WAL_REC_CRC);
		if (!wal_sum_ok(crc, p, *len))
			return 0;
		*body = p + WAL_REC_HDR;
		return 1;
	}
	if (pread(r->fd, trl, WAL_REC_CRC, off + (off_t)WAL_REC_HDR + (off_t)*len)
	    != (ssize_t)WAL_REC_CRC)
		return 0;
	memcpy(&crc, trl, WAL_REC_CRC);
	/* The tag says which sum to compute; FNV-1a only if CRC32C fails (an
	 * old frame whose hash carries the tag, or a torn one: once a log). */
	tagged = (uint32_t)(crc >> 32) == WAL_SUM_TAG;
	for (pass = tagged ? 0 : 1; pass < 2; pass++) {
		h = wal_fnv(WAL_FNV_BASIS, hdr, WAL_REC_HDR);
		c = wal_c32c(~0u, hdr, WAL_REC_HDR);
		for (done = 0; done < *len; done += k) {
			k = *len - done < sizeof chunk ? *len - done :
			    (uint32_t)sizeof chunk;
			if (pread(r->fd, chunk, k, off + (off_t)WAL_REC_HDR +
			    (off_t)done) != (ssize_t)k)
				return 0;
			if (pass == 0)
				c = wal_c32c(c, chunk, k);
			else
				h = wal_fnv(h, chunk, k);
		}
		if (pass == 0 ? crc == WAL_SUM_TRL(c) : h == crc)
			return 1;
	}
	return 0;
}

/*
 * One pass over a stamped frame's bytes, block by block: the CRC32C
 * register over its header and body, its trailer, whether every stamp is
 * WAL_STAMP, and, when out is not NULL, a copy of its body.
 */
struct wal_st {
	uint64_t q;                   /* frame bytes seen, stamps not counted */
	uint64_t clen;                /* bytes the checksum covers: hdr + body */
	uint32_t c;                   /* the CRC32C register */
	int      badstamp;
	int      synced;              /* the first stamp may be WAL_STAMP_SYNC */
	uint8_t  trl[WAL_REC_CRC];
	uint8_t *out;                 /* the body, or NULL */
};

static void
wal_st_init(struct wal_st *s, uint32_t len, uint8_t *out, int synced)
{
	s->q = 0;
	s->clen = WAL_REC_HDR + (uint64_t)len;
	s->c = ~0u;
	s->badstamp = 0;
	s->synced = synced;
	s->out = out;
}

/* Feed n frame bytes p (stamps already removed). */
static void
wal_st_bytes(struct wal_st *s, const uint8_t *p, size_t n)
{
	uint64_t a;
	size_t m;

	for (; n > 0; p += m, n -= m, s->q += m) {
		if (s->q >= s->clen) {      /* the trailer */
			m = n;
			if (s->q - s->clen < WAL_REC_CRC)
				memcpy(s->trl + (s->q - s->clen), p,
				    n < WAL_REC_CRC - (s->q - s->clen) ? n :
				    (size_t)(WAL_REC_CRC - (s->q - s->clen)));
			continue;
		}
		m = s->clen - s->q < n ? (size_t)(s->clen - s->q) : n;
		s->c = wal_c32c(s->c, p, m);
		if (s->out != NULL && s->q + m > WAL_REC_HDR) {
			a = s->q > WAL_REC_HDR ? s->q : WAL_REC_HDR;
			memcpy(s->out + (a - WAL_REC_HDR), p + (a - s->q),
			    (size_t)(s->q + m - a));
		}
	}
}

/* Feed n file bytes f of the frame, starting at a block start. */
static void
wal_st_blocks(struct wal_st *s, const uint8_t *f, size_t n)
{
	size_t i, k;

	for (i = 0; i < n; i += WAL_STAMP_RUN + 1u) {
		k = n - i < WAL_STAMP_RUN + 1u ? n - i : WAL_STAMP_RUN + 1u;
#if !XTC_DST_BUG(XTC_DST_BUG_STAMPSKIP)  /* planted bug: stamps unchecked */
		/* s->q is 0 only at the frame's first stamp. */
		s->badstamp |= f[i] != WAL_STAMP && !(s->synced && s->q == 0 &&
		    f[i] == WAL_STAMP_SYNC);
#endif
		if (k > 1)
			wal_st_bytes(s, f + i + 1, k - 1);
	}
}

/* wal_st over the stamped frame at off with a body of len, read from the
 * file in chunks: 1, or 0 on a short read. */
static int
wal_st_file(int fd, off_t off, uint32_t len, struct wal_st *s)
{
	uint8_t chunk[64 * 1024];   /* a multiple of the block */
	uint64_t fl = wal_flen(1, len), done;
	size_t n;

	for (done = 0; done < fl; done += n) {
		n = fl - done < sizeof chunk ? (size_t)(fl - done) : sizeof chunk;
		if (pread(fd, chunk, n, off + (off_t)done) != (ssize_t)n)
			return 0;
		wal_st_blocks(s, chunk, n);
	}
	return 1;
}

/* 1 if the pass s checked: every stamp is there and the trailer is the
 * tagged CRC32C of the rest. */
static int
wal_st_ok(const struct wal_st *s)
{
	return !s->badstamp && wal_le64_get(s->trl) == WAL_SUM_TRL(s->c);
}

/*
 * wal_rd_frame for a stamped frame.  A frame of one block (a body of up
 * to 499 bytes) is contiguous in the file, and *body points into the
 * window; a longer one in the window is checked and copied into r->dec
 * in the same pass, and *body points there.  A frame past the window is
 * checked from the file in chunks and *body is NULL (wal_rd_body).
 */
static int
wal_rd_frame_st(struct wal_rd *r, off_t off, uint64_t *lsn, uint32_t *len,
    const uint8_t **body)
{
	uint8_t hdr[1 + WAL_REC_HDR];
	const uint8_t *p;
	struct wal_st s;
	uint64_t fl;
	int multi;

	if ((p = wal_rd_at(r, off, sizeof hdr)) != NULL)
		memcpy(hdr, p, sizeof hdr);
	else if (pread(r->fd, hdr, sizeof hdr, off) != (ssize_t)sizeof hdr)
		return 0;
	memcpy(lsn, hdr + 1, 8);
	memcpy(len, hdr + 9, 4);
	fl = wal_flen(1, *len);
	if ((uint64_t)off + fl > (uint64_t)r->fsize)
		return 0;                    /* runs past the end: torn */
	p = wal_rd_at(r, off, (size_t)fl);
	multi = fl > WAL_STAMP_RUN + 1u;
	if (p != NULL && multi && r->dec == NULL)
		r->dec = malloc(WAL_RD_ONE);
	if (p == NULL || (multi && r->dec == NULL)) {
		wal_st_init(&s, *len, NULL, r->synced);
		return wal_st_file(r->fd, off, *len, &s) && wal_st_ok(&s);
	}
	wal_st_init(&s, *len, multi ? r->dec : NULL, r->synced);
	wal_st_blocks(&s, p, (size_t)fl);
	if (!wal_st_ok(&s))
		return 0;
	*body = multi ? r->dec : p + wal_boff(1);
	return 1;
}

/* The body of the checked frame at off (len bytes) into out, for a frame
 * wal_rd_frame gave no body pointer: 1, or 0 on a short read. */
static int
wal_rd_body(struct wal_rd *r, off_t off, uint32_t len, uint8_t *out)
{
	struct wal_st s;

	if (!r->stamped)
		return len == 0 || pread(r->fd, out, len,
		    off + (off_t)WAL_REC_HDR) == (ssize_t)len;
	wal_st_init(&s, len, out, r->synced);
	return wal_st_file(r->fd, off, len, &s);
}

/* Verify one frame with no window (the tail-hint check, the torn-tail
 * search).  ver: the segment's header version (0 for a one-file log). */
static int
wal_frame_ok(int fd, off_t off, off_t fsize, uint32_t ver, uint64_t *lsn,
    uint32_t *len)
{
	struct wal_rd r;
	const uint8_t *body;
	r.fd = fd;
	r.fsize = fsize;
	r.stamped = ver >= 2;
	r.synced = ver >= 3;
	r.buf = NULL;
	r.dec = NULL;
	r.woff = 0;
	r.wlen = 0;
	return wal_rd_frame(&r, off, lsn, len, &body);
}

/*
 * Upper bound on a single on-disk record body.  A legitimate record is
 * assembled in the 64 KiB batch buffer (bcap), so anything far above
 * that is a torn or corrupt record whose length field is garbage.
 * Recovery must NOT realloc(garbage_len) -- a torn STEAL base can carry
 * a partially written tail record whose 4-byte length reads as up to
 * ~4 GiB, and blindly allocating it OOMs the process (found by the
 * STEAL crash-recovery probe).  A record whose length exceeds this
 * bound (or the bytes remaining in the file) is treated as a torn
 * tail: the scan stops there, exactly as it does for a short read. */
#define WAL_MAX_REC      (16u * 1024u * 1024u)

/*
 * ---- the log buffer: parallel insert + group commit ----
 *
 * One path for every committer, fiber or thread (the writer proc and the
 * off-loop mutex path it replaces each copied a record twice and moved it
 * by message or under one lock).  The design follows the engines that got
 * this right:
 *
 *   reserve   under res_mu, a few instructions: the next LSN and the
 *             record's byte range [start, end) in a ring buffer (Berkeley
 *             DB __log_put_next's LSN/offset assignment; JE allocates log
 *             buffer space under the LWL the same way).  If the ring has
 *             no room the committer flushes (or waits for the flush) and
 *             retries.
 *   copy      OUTSIDE any lock: header, body and checksum straight into
 *             the ring (JE: "the client computes the checksum and copies
 *             the data into the log buffer, not holding the LWL").  Then
 *             publish completion in the LSN's slot of a completion ring
 *             (InnoDB's recent_written link buffer, keyed by LSN).
 *   flush     a leader (the first committer to find no flush running --
 *             BDB's in_flush / JE's FSyncManager leader) advances the
 *             contiguous-completed watermark over the completion slots,
 *             pwrites [written, copied) and fdatasyncs it, then publishes
 *             durable (CAS-max, as noxu) and wakes exactly the waiters it
 *             covered plus ONE uncovered waiter as the next leader (BDB
 *             __log_flush_int's commit queue + DB_COMMIT_FLUSH baton), so
 *             there is no thundering herd.  Records that arrive during a
 *             flush form the next batch: the batch self-tunes to the fsync
 *             time, a lone committer pays exactly one fsync.
 *   wait      on an xtc_notify (a fiber parks, a thread blocks), and every
 *             woken waiter re-verifies the durable watermark rather than
 *             trusting the wakeup (BDB's rule).
 *
 * A leader on a fiber writes with xtc_aio (the fiber parks, its loop runs
 * on); off a loop xtc_aio runs inline.  The fail-stop latch is unchanged.
 * The on-disk record format is unchanged.  Ring positions are file
 * offsets, so durable_off is just the durable position.
 */
#define WAL_RING     (8u << 20)     /* log buffer bytes (power of 2) */
#define WAL_BLK      4096u          /* direct-I/O block (see wal_dio_setup) */
#define WAL_STAGE    (1u << 20)     /* dio staging buffer (multiple of it) */
#define WAL_SLOTS    (1u << 16)     /* completion slots (power of 2) */

struct wal_slot {                   /* completion of one LSN */
	uint64_t lsn;               /* == the record's LSN once copied */
	uint64_t         end;           /* position just past the record */
};

struct wal_waiter {
	uint64_t           need;        /* position that must be durable */
	int                baton;       /* handed the leadership */
	int                fiber;       /* waits on a proc */
	xtc_notify_t      *n;
	struct wal_waiter *next;
};

struct wal {
	int        fd;
	/* Segments (wal_opts_t.segment_bytes != 0; all zero for one file).
	 * The current segment is seg; its file offset 0 is log position
	 * seg_base, a multiple of WAL_BLK, so positions keep rising across a
	 * roll and a waiter's target never goes backwards.  seg_lo is the
	 * oldest segment still on disk, release the retention boundary (a
	 * wa: segments below WAL_WA_SEG(release) may go).  All of these
	 * change only at open and in wal_roll, which holds the leadership
	 * and the direct flag, so a writer sees them stable; seg_lo also
	 * rises in wal_bg_job (under res_mu), which a roll never overlaps. */
	uint64_t   seg_bytes;
	uint32_t   seg;
	uint32_t   seg_lo;
	uint64_t   seg_base;
	uint64_t   release;
	char      *dir;
	int        dsync;            /* fd is O_DSYNC: see wal_open_fd */
	int        stamped;          /* frames are stamped (WAL_STAMP):
	                              * every segment the log writes */
	int        synced;           /* ... in a version 3 segment, which
	                              * takes WAL_STAMP_SYNC (fl_mu) */
	int        dio;              /* ... and O_DIRECT: see wal_dio_setup */
	uint8_t   *stage;            /* dio: WAL_STAGE aligned bytes, leader
	                              * only: a flush's partial last block, a
	                              * big record on its way to the file */
	/* The append offset (== res_pos), for wal_size: stored under res_mu,
	 * read with no lock (the checkpoint proc polls it), so atomic. */
	uint64_t off;
	int64_t    window_ns;
	uint32_t   max_batch;
	xtc_pid_t  writer_pid;
	int writer_alive; /* writer proc live; cleared on its exit */

	/* Reservation (res_mu): the next LSN and byte position. */
	pthread_mutex_t    res_mu;
	uint64_t           next_lsn;     /* last LSN handed out */
	uint64_t           res_pos;      /* next record starts here */
	uint64_t           last_pos;     /* the last frame starts here
	                                  * (UINT64_MAX: unknown) */
	int                direct;       /* a big record is being written
	                                  * directly: reservations wait */
	uint8_t           *ring;         /* WAL_RING bytes: positions mod size */
	struct wal_slot   *slot;         /* WAL_SLOTS completion slots */

	/* Flush (fl_mu): the leader flag, the watermarks, the waiter queue. */
	pthread_mutex_t    fl_mu;
	int                flushing;     /* a leader is running */
	uint64_t           pre_end;      /* file is written (zeros) to here:
	                                  * leader-only, see wal_prealloc */
	uint64_t           copied_lsn;   /* every LSN <= this is in the ring */
	uint64_t           copied_pos;   /* ... and ends here */
	uint64_t written;                /* bytes below are pwritten */
	struct wal_waiter *wq;           /* sorted by need (ascending) */
	struct wal_waiter *wfree;        /* recycled waiters (BDB free_commits) */

	uint64_t durable_lsn;
	/* Byte offset of the durable end of the file (always a frame
	 * boundary), published with durable_lsn. */
	uint64_t durable_off;
	/* Fail-stop latch.  Set on the first failed or short log write or
	 * fdatasync; once set, nothing more is written and every commit
	 * fails with XTC_E_IO until the log is reopened (process restart).
	 * After a failed fsync the kernel may have dropped the dirty pages
	 * it could not write, so retrying cannot make the earlier records
	 * durable (PostgreSQL's fsync lesson): stop instead. */
	int failed;

	/* Stats (fl_mu). */
	uint64_t s_commits;
	uint64_t s_batches;
	uint64_t s_bytes;
	uint64_t s_maxbatch;
	uint64_t s_failed;            /* commits refused by a failed log write */

	/* The background segment step (wal_bg_job): the deferred unlinks
	 * and the next segment, created ahead of its roll.  pre_st is the
	 * WAL_PRE_* state; the pre_* fields below it belong to whoever
	 * moved pre_st last (the job writes them and publishes READY, a
	 * roll or wal_close takes READY over). */
	int32_t    pre_st;
	uint32_t   pre_seg;           /* the segment created (w->seg + 1) */
	int        pre_fd;            /* its append fd, as wal_open_fd */
	int        pre_hfd;           /* a plain fd for its header */
	int        pre_dsync;
	int        pre_dio;           /* pre_fd is O_DIRECT (wal_pre_dio) */
	int        seg_made;          /* this handle made the current
	                               * segment durable (created or rolled
	                               * to it): wal_bg_job may unlink */
};

/* pre_st.  NONE: no step queued or running.  QUEUED: asked for (the
 * writer proc or the asking committer runs it).  RUNNING: wal_bg_job is
 * running (only it leaves RUNNING).  READY: the next segment exists.
 * ROLLING: a roll or wal_close owns the step (no job starts). */
#define WAL_PRE_NONE    0
#define WAL_PRE_QUEUED  1
#define WAL_PRE_RUNNING 2
#define WAL_PRE_READY   3
#define WAL_PRE_ROLLING 4

/* The file offset of log position pos in the current segment. */
static inline int64_t
wal_foff(const wal_t *w, uint64_t pos)
{
	return (int64_t)(pos - w->seg_base);
}

/* 1 when one xtc_aio_pwrite put all n bytes at off, else 0: a short
 * write is a failed one here, as every log write is (the caller does
 * not retry a tail; the flush fails and the log goes dead). */
static int
wal_put(int fd, const void *buf, size_t n, int64_t off)
{
	size_t done = 0;

	return xtc_aio_pwrite(fd, buf, n, off, &done) == XTC_OK && done == n;
}

/* Scan an open log fd to its end: *off_out := offset just past the last
 * COMPLETE record (a torn tail is excluded), *maxlsn_out := highest LSN
 * seen.  Used to resume appending to an existing log. */
static void
wal_scan_tail(int fd, off_t *off_out, uint64_t *maxlsn_out)
{
	struct wal_rd r;
	const uint8_t *body;
	off_t o = 0;
	uint64_t maxlsn = 0, lsn;
	uint32_t len;
	wal_rd_init(&r, fd, 1);
	while (wal_rd_frame(&r, o, &lsn, &len, &body)) {
		if (lsn > maxlsn) maxlsn = lsn;
		o += (off_t)WAL_REC_HDR + (off_t)len + (off_t)WAL_REC_CRC;
	}
	free(r.buf);
	*off_out = o;
	*maxlsn_out = maxlsn;
}

/*
 * Check a tail hint (wal_opts_t.tail) against the file in O(one frame):
 * the frame at last_off is complete, checksums, ends at end and carries
 * max_lsn, and no complete frame starts at end (nothing was appended
 * after the scan that produced the hint).  1 if it holds.
 */
static int
wal_tail_ok(int fd, const wal_tail_t *t)
{
	off_t fsize = wal_fsize(fd);
	uint64_t lsn;
	uint32_t len;
	if (t == NULL || !t->valid || t->last_off > t->end ||
	    t->end > (uint64_t)fsize)
		return 0;
	if (wal_frame_ok(fd, (off_t)t->end, fsize, 0, &lsn, &len))
		return 0;                    /* the log goes on past the hint */
	if (t->last_off == t->end)       /* an empty log */
		return t->end == 0 && t->max_lsn == 0;
	return wal_frame_ok(fd, (off_t)t->last_off, fsize, 0, &lsn, &len) &&
	    t->last_off + WAL_REC_HDR + len + WAL_REC_CRC == t->end &&
	    lsn == t->max_lsn;
}

/* Point every watermark at (pos, lsn): an empty buffer.  Callers hold no
 * concurrent committers (open, rebind, truncate run quiesced). */
static void
wal_reset_marks(wal_t *w, uint64_t pos, uint64_t lsn)
{
	xtc_atomic_store_u64(&w->off, pos, xtc_mo_relaxed);
	w->res_pos = pos;
	w->last_pos = pos == 0 ? 0 : UINT64_MAX;   /* see wal_get_tail */
	w->next_lsn = lsn;
	w->copied_pos = pos;
	w->copied_lsn = lsn;
	w->pre_end = pos;            /* the file ends at pos (see callers) */
	xtc_atomic_store_u64(&w->written, pos, xtc_mo_release);
	xtc_atomic_store_u64(&w->durable_off, pos, xtc_mo_release);
	xtc_atomic_store_u64(&w->durable_lsn, lsn, xtc_mo_release);
}

/*
 * Open the log for appending.  Outside the simulator the fd is O_DSYNC,
 * so every write is durable when it returns and a flush is ONE write
 * with no fdatasync.  On a fiber that is what matters: io_uring cannot
 * fdatasync without punting it to a worker thread, and the second op
 * made a fiber's commit cost 47 us against 31 us for the same O_DSYNC
 * write (32-vCPU x86-64 host, local NVMe, XFS; on a plain thread the two
 * cost the same).  Every write to the log fd -- the flush, the zero fill
 * and a big record's direct writes -- is then synced by itself, so
 * skipping the fdatasync loses nothing.  Under the simulator the log
 * keeps write + fdatasync: its crash model makes bytes durable at an
 * fdatasync, which is what the DST crash tests (and the planted
 * skip-the-fdatasync bug) check.  *dsync says which one this fd is.
 */
static int
wal_open_fd(const char *path, int flags, int *dsync)
{
	uint32_t fl = XTC_FS_READ | XTC_FS_WRITE;
	int fd;

	if (flags & O_CREAT)
		fl |= XTC_FS_CREATE;
	if (flags & O_TRUNC)
		fl |= XTC_FS_TRUNC;
	*dsync = 0;
	if (strcmp(xtc_io_backend_name(), "sim") != 0 &&
	    xtc_fs_open(path, fl | XTC_FS_DSYNC, &fd) == XTC_OK) {
		*dsync = 1;
		wal_hold_writes(fd);
		return fd;
	}
	if (xtc_fs_open(path, fl, &fd) != XTC_OK)
		return -1;
	wal_hold_writes(fd);
	return fd;
}

/*
 * Late writes.  A process killed with an io_uring write in flight is
 * reaped before the write reaches the file: the kernel finishes the
 * request after the exit, and on a slow disk that is tens of
 * milliseconds later (an O_DIRECT write submitted just before a SIGKILL
 * was absent at waitpid and present 200 ms on, every time, on NVMe too).
 * An open that read the log in between truncated the torn tail and
 * appended there, and the dead process's frame then overwrote the new
 * one: a commit the restart had acknowledged was lost, and one it had
 * dropped came back (test_crash_oracle on a 25 ms disk, both).
 *
 * The in-flight request holds the file description, so a lock on it
 * outlives the process until the write is done.  Every fd that writes a
 * store file takes a shared flock (wal_hold_writes); an open takes an
 * exclusive one on each file before it reads it (wal_wait_writes), which
 * waits for every late write of a dead writer.  A lock on a separate
 * file would not do: the dead process's lock file is closed at its exit,
 * while its data file is still referenced by the request.
 */
void
wal_hold_writes(int fd)
{
	/* Shared: the live writers of this process do not exclude each
	 * other.  Best-effort: a file system without flock (some network
	 * ones) keeps the window, as before. */
	if (fd >= 0)
		(void)flock(fd, LOCK_SH | LOCK_NB);
}

int
wal_wait_writes(const char *path, int64_t timeout_ns)
{
	int64_t until = xtc_clock_mono() + timeout_ns;
	int fd, rc;

	/* The simulator completes every write before it returns, and its
	 * crash model keeps a dup of each fd it watches (which would hold
	 * this process's own lock). */
	if (strcmp(xtc_io_backend_name(), "sim") == 0)
		return XTC_OK;
	if ((fd = open(path, O_RDONLY | O_CLOEXEC)) < 0)
		return errno == ENOENT ? XTC_OK : xtc_err_from_errno(errno);
	while ((rc = flock(fd, LOCK_EX | LOCK_NB)) != 0 &&
	    errno == EWOULDBLOCK && xtc_clock_mono() < until) {
		if (xtc_pid_is_none(xtc_self()))
			(void)xtc_thrd_sleep_ns(1000LL * 1000);
		else
			(void)xtc_proc_sleep(1000LL * 1000);
	}
	/* A file system that refuses flock holds no lock for a late write
	 * either: nothing to wait for. */
	if (rc != 0 && errno != EWOULDBLOCK)
		rc = 0;
	(void)close(fd);
	return rc == 0 ? XTC_OK : XTC_E_TIMEDOUT;
}

static void wal_seg_path(const char *dir, uint32_t seg, char *out,
    size_t cap);

int
wal_wait_seg_writes(const char *dir, int64_t timeout_ns)
{
	uint32_t lo, hi, s;
	char p[1200];
	int rc;

	wal_seg_list_dir(dir, &lo, &hi);
	for (s = lo; hi != 0 && s <= hi; s++) {
		wal_seg_path(dir, s, p, sizeof p);
		if ((rc = wal_wait_writes(p, timeout_ns)) != XTC_OK)
			return rc;
	}
	return XTC_OK;
}

/*
 * Direct I/O for the log (Linux O_DIRECT on an O_DSYNC fd): a flush is
 * one write that goes to the device with no page-cache copy -- 26.3 us
 * against 30.7 us for a buffered O_DSYNC write of 300 B on this disk,
 * which has no volatile write cache -- and, unlike buffered writes, two
 * direct writes to one file overlap in the device.  Every write then
 * covers whole WAL_BLK blocks at aligned offsets from an aligned buffer.
 * The frames stay contiguous, with no padding in the log: a flush writes
 * from the start of the block that holds its first byte, rewriting that
 * block's durable bytes with the same values, and the zeros that fill
 * its last block are where the next frame will go (zeros end the log,
 * as in the preallocated region).  Sub-block writes of 512 B (the
 * device's stx_dio_offset_align) took ~145 us 7% of the time: XFS
 * serializes direct writes inside one fs block.  So WAL_BLK is 4 KiB.
 * The ring is WAL_BLK-aligned and a multiple of it, so ring position p
 * and file offset p share their alignment and a flush writes straight
 * from the ring; only the partial last block is copied (to stage), so a
 * committer still copying into the rest of that ring block is never
 * written mid-copy.  Off when the fs cannot do 4 KiB direct I/O, when
 * the stage cannot be allocated, or in a build with -DWAL_DIO=0 (the
 * buffered O_DSYNC path).  The simulator never sees it (no O_DSYNC fd
 * there, wal_open_fd).
 */
#ifndef WAL_DIO
#define WAL_DIO 1
#endif
#if WAL_DIO && defined(O_DIRECT)
/* 1 if fd's filesystem takes WAL_BLK direct I/O (see above). */
static int
wal_dio_align_ok(int fd)
{
	size_t mem = 0, off = 0, len = 0;

	return xtc_fs_dio_align(fd, &mem, &off, &len) == XTC_OK &&
	    mem <= WAL_BLK && off <= WAL_BLK && len <= WAL_BLK &&
	    (WAL_BLK % (off ? off : 1)) == 0;
}
#endif

static void
wal_dio_setup(wal_t *w)
{
#if WAL_DIO && defined(O_DIRECT)
	size_t n;
	uint64_t a;
	w->dio = 0;
	if (!w->dsync || !wal_dio_align_ok(w->fd))
		return;
	if (w->stage == NULL &&
	    (w->stage = xtc_aligned_alloc(WAL_BLK, WAL_STAGE)) == NULL)
		return;
	/* The first flush rewrites the block holding the log's end from the
	 * ring: put the file's bytes of that block there (read before the
	 * fd turns direct, so this read has no alignment rule). */
	a = w->res_pos & ~(uint64_t)(WAL_BLK - 1);
	n = (size_t)(w->res_pos - a);
	if (n > 0 && pread(w->fd, w->ring + (a & (WAL_RING - 1)), n,
	    (off_t)wal_foff(w, a)) != (ssize_t)n)
		return;
	if (xtc_fs_set_direct(w->fd, 1) != XTC_OK)
		return;
	/* Probe: write that block back the way the first flush will (the
	 * same bytes, zeros past the end).  A filesystem that takes the flag
	 * but not the writes stays buffered instead of fail-stopping. */
	memcpy(w->stage, w->ring + (a & (WAL_RING - 1)), n);
	memset(w->stage + n, 0, WAL_BLK - n);
	if (pwrite(w->fd, w->stage, WAL_BLK, (off_t)wal_foff(w, a)) !=
	    (ssize_t)WAL_BLK) {
		(void)xtc_fs_set_direct(w->fd, 0);
		return;
	}
	if (a + WAL_BLK > w->pre_end)
		w->pre_end = a + WAL_BLK;
	w->dio = 1;
#else
	w->dio = 0;
#endif
}

/* wal_dio_setup as a blocking job: its pread and its durable probe
 * write run off the loop (xtc_blocking_run). */
static int
wal_dio_job(void *arg)
{
	wal_dio_setup(arg);
	return 0;
}

/* ---- segments (wal_opts_t.segment_bytes) ---- */

#define WAL_SEG_FMT "%s/wal-%08u.log"

/* The path of segment `seg` of the log in `dir`. */
static void
wal_seg_path(const char *dir, uint32_t seg, char *out, size_t cap)
{
	snprintf(out, cap, WAL_SEG_FMT, dir, seg);
}

/*
 * Fail-stop the log, logging the first transition once on stderr with
 * the segment and what failed: a client sees only "I/O error", and an
 * operator needs the file and the cause (a full disk, EIO) at the moment
 * it happens (REVIEW-phaseb N3).  The flag is set either way.
 */
static void
wal_fail_now(wal_t *w, const char *what, int rc)
{
	char p[1100];

	if (xtc_atomic_exchange_i32(&w->failed, 1, xtc_mo_acq_rel) != 0)
		return;
	if (w->dir != NULL)
		wal_seg_path(w->dir, w->seg, p, sizeof p);
	else
		snprintf(p, sizeof p, "the one-file log");
	fprintf(stderr, "sqlxtc: the write-ahead log fail-stopped: %s %s "
	    "failed (%s): every later write is refused until restart\n",
	    what, p, rc != 0 ? xtc_strerror(rc) : "short write");
}

/* The lowest and highest segment numbers in `dir` (both 0 if there is
 * none).  Only names exactly as wal_seg_path prints them count (8 to 10
 * digits); other files are ignored. */
static void
wal_seg_list(const char *dir, uint32_t *lo, uint32_t *hi)
{
	DIR *d;
	struct dirent *e;
	unsigned long long v;
	char tail, canon[32];

	*lo = *hi = 0;
	if ((d = opendir(dir)) == NULL)
		return;
	while ((e = readdir(d)) != NULL) {
		if (sscanf(e->d_name, "wal-%10llu.lo%c", &v, &tail) != 2 ||
		    tail != 'g' || v == 0 || v > WAL_WA_MAX_SEG)
			continue;
		snprintf(canon, sizeof canon, "wal-%08u.log", (unsigned)v);
		if (strcmp(canon, e->d_name) != 0)
			continue;
		if (*lo == 0 || v < *lo)
			*lo = v;
		if (v > *hi)
			*hi = v;
	}
	(void)closedir(d);
}

/* 1 if the bytes of fd from `off` to the end are all zero (the
 * preallocated region past the last frame), 0 otherwise. */
static int
wal_zero_from(int fd, off_t off)
{
	uint8_t buf[64 * 1024];
	ssize_t n, i;

	for (;;) {
		n = pread(fd, buf, sizeof buf, off);
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			return n == 0;
		for (i = 0; i < n; i++)
			if (buf[i] != 0)
				return 0;
		off += n;
	}
}

/*
 * The segment header (STORAGE_DESIGN 6.2): the first WAL_SEG_HDR bytes of
 * every segment file, written and made durable, with the directory entry,
 * before the segment takes a frame:
 *
 *     magic "SXWALSEG" (8) | version (4) | segment number (4) |
 *     first LSN (8) | seg_base (8) | CRC32C of the 32 bytes before (4)
 *
 * and zeros to WAL_SEG_HDR.  The first LSN is the one the segment's first
 * frame will carry, so the LSN survives a retention that deleted every
 * segment holding a frame: the open resumes from max(the highest LSN it
 * scans, first LSN - 1).  seg_base is the log position of the segment's
 * byte 0.  The header has a block to itself, so a direct-I/O flush never
 * rewrites it.
 */
_Static_assert(WAL_SEG_HDR % WAL_BLK == 0, "a header block of its own");
_Static_assert(WAL_WA_SEG_BITS + WAL_WA_OFF_BITS == 64, "wa is 64 bits");
_Static_assert(WAL_WA_SEG_BITS <= 32, "a segment number is a uint32_t");
_Static_assert(WAL_SEG_BYTES_MAX % WAL_BLK == 0 &&
    WAL_SEG_BYTES_MAX + WAL_BLK - 1u <= WAL_WA_OFF_MASK,
    "a segment rounded up to WAL_BLK fits the offset field");
#define WAL_SEG_MAGIC "SXWALSEG"
/* Version 2: stamped frames (WAL_STAMP).  Version 3: a frame's first
 * stamp may be WAL_STAMP_SYNC, a flush boundary.  Version 1 and 2
 * segments, from older builds, are read; the open never appends to one.
 * A build before version 3 refuses a version 3 segment. */
#define WAL_SEG_VER   3u
#define WAL_SEG_HLEN  36u

struct wal_seg_hdr {
	uint32_t seg;
	uint64_t first_lsn;
	uint64_t base;
	uint32_t ver;                 /* wal_seg_hdr_read: 1 to WAL_SEG_VER */
};

/* Write segment header h to fd and make it durable.  0 or -1. */
static int
wal_seg_hdr_write(int fd, const struct wal_seg_hdr *h)
{
	static const uint8_t zeros[WAL_SEG_HDR];
	uint8_t b[WAL_SEG_HLEN];
	uint32_t v = WAL_SEG_VER, crc;

	memcpy(b, WAL_SEG_MAGIC, 8);
	memcpy(b + 8, &v, 4);
	memcpy(b + 12, &h->seg, 4);
	memcpy(b + 16, &h->first_lsn, 8);
	memcpy(b + 24, &h->base, 8);
	crc = wal_crc32c(0, b, 32);
	memcpy(b + 32, &crc, 4);
	if (pwrite(fd, zeros, sizeof zeros, 0) != (ssize_t)sizeof zeros ||
	    pwrite(fd, b, sizeof b, 0) != (ssize_t)sizeof b ||
	    fdatasync(fd) != 0)
		return -1;
	return 0;
}

/* Read and check the header of segment `seg` from fd: 1 with *h if it is
 * intact and names that segment, 0 otherwise. */
static int
wal_seg_hdr_read(int fd, uint32_t seg, struct wal_seg_hdr *h)
{
	uint8_t b[WAL_SEG_HLEN];
	uint32_t v, crc;

	if (pread(fd, b, sizeof b, 0) != (ssize_t)sizeof b ||
	    memcmp(b, WAL_SEG_MAGIC, 8) != 0)
		return 0;
	memcpy(&v, b + 8, 4);
	memcpy(&h->seg, b + 12, 4);
	memcpy(&h->first_lsn, b + 16, 8);
	memcpy(&h->base, b + 24, 8);
	memcpy(&crc, b + 32, 4);
	h->ver = v;
	return v >= 1 && v <= WAL_SEG_VER && crc == wal_crc32c(0, b, 32) &&
	    h->seg == seg && h->first_lsn != 0 &&
	    (h->base & (WAL_BLK - 1)) == 0;
}

/* The work of a roll that blocks the OS thread (open, unlink, directory
 * fsync), run under xtc_blocking_run so a fiber parks instead. */
struct wal_roll_job {
	wal_t   *w;
	uint32_t seg;            /* the new segment */
	uint64_t first_lsn;      /* its header */
	uint64_t base;
	uint32_t del_upto;       /* unlink segments [w->seg_lo, del_upto) */
	int      pre;            /* seg is the one wal_pre_create made */
	int      hfd;            /* pre: its header fd */
	int      dio;            /* pre: fd is O_DIRECT */
	int      fd;             /* the new segment's fd (out unless pre) */
	int      dsync;          /* out unless pre */
	int      err;            /* out: errno of a failed directory fsync */
};

static int
wal_roll_io(void *arg)
{
	struct wal_roll_job *j = arg;
	struct wal_seg_hdr h;
	char p[1200];
	uint32_t k;

	h.seg = j->seg;
	h.first_lsn = j->first_lsn;
	h.base = j->base;
	wal_seg_path(j->w->dir, j->seg, p, sizeof p);
	if (j->pre) {
		/* The file, its size and its name are durable already
		 * (wal_pre_create), so the header is an overwrite of zeros in
		 * place: one fdatasync, no directory fsync.  A crash before it
		 * returns leaves a newest segment with no valid header and
		 * zeros past it, which the open removes. */
		if (wal_seg_hdr_write(j->hfd, &h) != 0) {
			(void)close(j->hfd);
			(void)close(j->fd);
			j->fd = -1;
			return -1;
		}
		(void)close(j->hfd);
	} else {
		j->fd = wal_open_fd(p, O_RDWR | O_CREAT | O_TRUNC, &j->dsync);
		if (j->fd < 0)
			return -1;
		/* The new segment's header and its name are durable before an
		 * old segment goes: a crash in between leaves the old
		 * segments, and an empty new one whose header carries the next
		 * LSN. */
		if (wal_seg_hdr_write(j->fd, &h) != 0) {
			(void)close(j->fd);
			j->fd = -1;
			return -1;
		}
		/* No frame may go into a segment whose name a crash can
		 * lose: the commit would be acknowledged and then gone.  The
		 * file stays, an empty newest segment the open appends to. */
		if (wal_sync_dir(p) != 0) {
			j->err = errno;
			(void)close(j->fd);
			j->fd = -1;
			return -1;
		}
	}
	/* The old segment is durable and nobody writes it (the roll holds
	 * the leadership and the direct flag): close it here, off the loop;
	 * wal_roll_swap installs the new fd. */
	(void)close(j->w->fd);
	/* Oldest first, each durable before the next, so what is left is
	 * always one contiguous range even on a filesystem that persists
	 * unlinks out of order (one directory fsync per 64 MiB segment). */
	for (k = j->w->seg_lo; k < j->del_upto; k++) {
		wal_seg_path(j->w->dir, k, p, sizeof p);
		(void)unlink(p);
		/* A failed fsync stops the unlinks, which the next step
		 * retries from k (wal_bg_job says why no commit is lost). */
		if (wal_sync_dir(p) != 0) {
			j->del_upto = k;
			break;
		}
	}
	return 0;
}

/* Create segment `seg` of w's log with header (seg, first_lsn, base),
 * durable with its name, and make it w's current segment.  0 or -1. */
static int
wal_seg_create(wal_t *w, uint32_t seg, uint64_t first_lsn, uint64_t base)
{
	struct wal_seg_hdr h;
	char p[1200];

	wal_seg_path(w->dir, seg, p, sizeof p);
	w->fd = wal_open_fd(p, O_RDWR | O_CREAT | O_TRUNC, &w->dsync);
	if (w->fd < 0)
		return -1;
	h.seg = seg;
	h.first_lsn = first_lsn;
	h.base = base;
	if (wal_seg_hdr_write(w->fd, &h) != 0 || wal_sync_dir(p) != 0)
		return -1;
	w->seg = w->seg_lo = seg;
	w->seg_base = base;
	w->seg_made = 1;
	return 0;
}

/*
 * The segment chain, read the way recovery reads it.  wal_seg_walk
 * walks segments [first, hi] of `dir` in order and checks that they form
 * one log: every file is there, its header is intact and names it, the
 * LSNs run on without a gap from frame to frame and from one segment's
 * last frame to the next one's header, and every segment but the newest
 * holds complete frames to its end (zeros past them).  Only the newest
 * may end in a torn frame, and only when nothing acknowledged lies past
 * it (wal_tail_is_torn); a newest segment with no header is a roll's
 * create that crashed before it took a frame (the end of the log).  Each
 * frame at or past from_wa goes to cb (NULL: none).
 *
 * XTC_OK when the walk reached the end of the newest segment or cb
 * stopped it; XTC_E_IO, with the failing segment named on stderr, when
 * the chain breaks before that: a lost or damaged older segment is
 * corruption at rest, and every commit past it would be invisible to
 * recovery.  *end gets the newest segment's append offset, *last the
 * last LSN the chain has issued (the newest header's first LSN - 1 when
 * no frame is left).
 */
struct wal_walk {
	const char      *dir;
	uint64_t         from_wa;
	wal_replay_wa_cb cb;
	void            *user;
	uint64_t         last;     /* out: the last LSN issued */
	off_t            end;      /* out: the newest segment's append offset */
	int              stopped;  /* out: cb stopped the walk */
	int              nohdr;    /* out: the newest segment has no header */
};

static int
wal_walk_bad(const char *dir, uint32_t seg, const char *why)
{
	fprintf(stderr, "sqlxtc wal: " WAL_SEG_FMT ": %s: the log is "
	    "damaged\n", dir, seg, why);
	return XTC_E_IO;
}

/*
 * The unit a storage device persists atomically, and the unit this file
 * reasons about a torn write in: 512 bytes, the smallest sector any
 * device we target writes.  A device whose real sector is larger still
 * persists each 512-byte piece of it all-or-nothing, so the smaller unit
 * is the safe one to use (etcd's minSectorSize, for the same reason).
 */
#define WAL_SECTOR 512u

/*
 * Does the failing frame's extent [off, next) carry the image of an
 * INTERRUPTED WRITE rather than of damage at rest?
 *
 * The test is etcd's (decoder.isTornEntry): take the 512-byte sectors of
 * the FILE that the extent falls in, and ask of each whether the extent's
 * bytes inside it are all zero.  One such sector says the write that
 * should have put the frame there did not reach it, which is a tear.  The
 * intersection is what matters, not the whole sector: a tear can leave
 * the whole of a short frame inside the zeroed tail of one sector while
 * the next frame starts in the sector after it.
 *
 * 1 (a tear) or 0 (damage, including a read error, since bytes that
 * cannot be read cannot be shown to be zero).
 */
static int
wal_gap_has_zero_sector(int fd, off_t off, off_t next)
{
	uint8_t buf[WAL_SECTOR];
	off_t s, a, b;
	ssize_t n;
	size_t i;

	for (s = off - off % (off_t)WAL_SECTOR; s < next;
	    s += (off_t)WAL_SECTOR) {
		a = s > off ? s : off;
		b = s + (off_t)WAL_SECTOR < next ? s + (off_t)WAL_SECTOR : next;
		do {
			n = pread(fd, buf, (size_t)(b - a), a);
		} while (n < 0 && errno == EINTR);
		if (n != b - a)
			return 0;
		for (i = 0; i < (size_t)n && buf[i] == 0; i++)
			;
		if (i == (size_t)n)
			return 1;
	}
	return 0;
}

/*
 * 1 if the stamped frame at off reached the disk in full: its extent, by
 * the length it carries, fits in the file, and every stamp and its last
 * byte are non-zero.  A write cut short leaves a sector of the extent
 * the device never got, whose share holds a stamp or the last byte, all
 * zero (property 4 of wal_tail_is_torn below); that holds when the cut
 * falls in the length field too, since the sector after the frame's
 * first holds the stamp at frame byte 512, or, for a frame that short,
 * its last byte.  So such a frame that fails its check was damaged at
 * rest.  The test is for a
 * non-zero byte and not for the stamp's value: a flipped bit cannot zero
 * a stamp (WAL_STAMP) or the tag byte, and a stamp with a flipped bit
 * must still count as written.  0 also on a read error.
 */
static int
wal_st_whole(int fd, off_t off, off_t fsize)
{
	uint8_t hdr[WAL_SEG_BODY_AT], b;
	uint64_t fl, k;
	uint32_t len;

	if (pread(fd, hdr, sizeof hdr, off) != (ssize_t)sizeof hdr)
		return 0;
	memcpy(&len, hdr + WAL_SEG_LEN_AT, 4);
	fl = wal_flen(1, len);
	if ((uint64_t)off + fl > (uint64_t)fsize)
		return 0;
	for (k = 0; k < fl; k += WAL_STAMP_RUN + 1u)
		if (pread(fd, &b, 1, off + (off_t)k) != 1 || b == 0)
			return 0;
	return pread(fd, &b, 1, off + (off_t)fl - 1) == 1 && b != 0;
}

/* What the torn-tail search reads: the newest segment and its version,
 * and the highest LSN a frame past the stop can carry. */
struct wal_tail_q {
	int      fd;
	uint32_t ver;
	off_t    fsize;
	uint64_t hi;
};

/*
 * The first checking frame at or past `from` whose LSN is in (lo, q->hi]:
 * 1 with its offset in *h, 0 when there is none before the end of the
 * file, -1 on a read error.  The search is for the 8 LSN bytes (a frame's
 * first field, after the first stamp in a stamped frame) with a checksum
 * check per hit, so a hit by chance inside a body costs only that check;
 * in a stamped frame the byte before them must be a first stamp, which
 * keeps the stamps of a zero BLOB (WAL_STAMP and then zeros, read as a
 * small LSN) from costing a check each.
 */
static int
wal_next_frame(const struct wal_tail_q *q, off_t from, uint64_t lo, off_t *h)
{
	uint8_t win[256 * 1024];
	uint64_t v, lsn;
	uint32_t len;
	off_t at = from;
	ssize_t n;
	size_t i, s = q->ver >= 2 ? 1 : 0;

	while (at < q->fsize) {
		n = pread(q->fd, win, sizeof win, at);
		if (n < 0 && errno == EINTR)
			continue;
		if (n < 0)
			return -1;
		if ((size_t)n < s + 8)
			return 0;            /* no frame can start in what is left */
		for (i = 0; i + s + 8 <= (size_t)n; i++) {
			memcpy(&v, win + i + s, 8);
			if (v <= lo || v > q->hi || (s != 0 &&
			    win[i] != WAL_STAMP && !(q->ver >= 3 &&
			    win[i] == WAL_STAMP_SYNC)))
				continue;
			*h = at + (off_t)i;
#if XTC_DST_BUG(XTC_DST_BUG_TORNPLAIN)   /* planted bug: searched as plain */
			*h = at + (off_t)i + (off_t)s;
#endif
			if (wal_frame_ok(q->fd, *h, q->fsize, q->ver, &lsn,
			    &len) && lsn == v)
				return 1;
		}
		/* Overlap, so a frame start across the window boundary is
		 * seen. */
		at += n - (off_t)(s + 8 - 1);
	}
	return 0;
}

/*
 * 1 if the checking frame at h (found by wal_next_frame past a failing
 * frame) or any later one starts with WAL_STAMP_SYNC, 0 if none does, -1
 * on a read error.  The walk goes frame by frame from h, and searches
 * again past a frame that does not check.  lo: the LSN below h's.  For a
 * version 3 segment.
 */
static int
wal_marked_from(const struct wal_tail_q *q, off_t h, uint64_t lo)
{
	uint64_t lsn;
	uint32_t len;
	uint8_t b;
	int r;

	while (h < q->fsize) {
		if (!wal_frame_ok(q->fd, h, q->fsize, q->ver, &lsn, &len) ||
		    lsn <= lo || lsn > q->hi) {
			if ((r = wal_next_frame(q, h, lo, &h)) <= 0)
				return r;
			continue;
		}
		if (pread(q->fd, &b, 1, h) != 1)
			return -1;
		if (b == WAL_STAMP_SYNC)
			return 1;
		lo = lsn;
		h += (off_t)wal_flen(1, len);
	}
	return 0;
}

/*
 * Is the newest segment's stop at `off` a TORN TAIL (what a crash, a kill
 * or a power cut leaves) rather than damage in the middle of the log?
 *
 * The frame at `off` did not check, so the scan would end the log there
 * and every commit past it would be silently dropped.  That is right for
 * a torn tail: the writer's last write was interrupted, so what follows
 * is the preallocated zeros, or the sectors of one write that the device
 * did persist.  It is wrong for damage at rest (a flipped byte, a bad
 * block): the frames after the damaged one are whole, and they hold
 * commits this store acknowledged.
 *
 * The two are told apart by the log itself.  Nothing but zeros past
 * `off` ends the log at once, which is the usual tail after a crash and
 * after a clean close (the preallocated region).  Otherwise, in steps:
 *
 * First, in a stamped segment, is the failing frame WHOLE (wal_st_whole:
 * its extent, by the length it carries, fits in the file, and every stamp
 * and its last byte are non-zero)?  Then the write reached every sector
 * of it (property 4 below), so it was written in full and has changed
 * since: damage, wherever it is, the last durable frame too.
 *
 * Second, where does the failing frame end?  It would have carried LSN
 * `last + 1`, so a frame after it carries a higher one, at most one per
 * smallest frame the rest of the file could hold: the search is for any
 * of those LSNs (wal_next_frame), checked per hit, and the first complete
 * frame in file order, at `h`, bounds the failing extent [off, h).  More
 * than one damaged frame in a row is then still bounded by the first
 * whole frame after them.  With no complete frame anywhere past `off`,
 * nothing acknowledged follows and the stop is a tail.
 *
 * Third, in a version 3 segment, is there a flush boundary past the stop
 * (property 5: a checking frame from `h` on whose first stamp is
 * WAL_STAMP_SYNC, wal_marked_from)?  Then the failing frame was durable
 * before that frame was written: damage.
 *
 * Last, the stop is a tear exactly when some 512-byte sector of the file
 * has its bytes inside [off, h) all zero (wal_gap_has_zero_sector).
 * Otherwise it is damage and the caller refuses the log.
 *
 * That is sound here because of five properties of this writer:
 *
 *   1. A device persists a sector all or nothing, so a byte of the
 *      failing frame that is wrong lies in a sector the write did not
 *      reach.
 *   2. Every byte of the log is written exactly once, and nothing past
 *      the durable end is ever non-zero.  A segment file is created with
 *      O_TRUNC and its header block zero-filled before it takes a frame;
 *      the open truncates a torn tail away before appending; wal_prealloc
 *      writes zeros ahead of the end; the direct-I/O paths zero the tail
 *      of their last block (wal_write_dio, wal_write_big_dio,
 *      wal_dio_setup); a big record's own writes (wal_write_big) only
 *      extend the file, where unwritten bytes are a hole and read as
 *      zeros.  The only rewrite is the direct-I/O path's first block,
 *      written back with the same values its durable bytes already hold.
 *      So a sector the write did not reach reads as zeros.
 *   3. At most one write is in flight over the log's end: a flush runs
 *      only as the leader (w->flushing, taken under fl_mu), and the
 *      direct writer of a big record and a segment roll each take the
 *      direct flag AND the leadership and make everything reserved
 *      durable first.  On the O_DSYNC fd this writer uses, a write
 *      returns only once it is durable, so the interrupted write is the
 *      only one whose sectors can be missing.  (On a filesystem without
 *      O_DSYNC the flush's own writes stay buffered until its fdatasync,
 *      so more than one may be unpersisted; property 2 covers that, since
 *      each of those bytes is still written once and was zero before.)
 *   4. Every 512-byte sector of the file that a written frame reaches
 *      holds a non-zero byte of it, whatever the row: the stamp at every
 *      512th byte of the frame and the checksum tag at its end
 *      (WAL_STAMP).  So an all-zero share means the write did not reach
 *      that sector, never that the row holds zeros.
 *   5. A flush whose range starts where everything before it is already
 *      durable (`from == durable_off` in wal_flush_locked, read under
 *      fl_mu) writes its first frame's first stamp as WAL_STAMP_SYNC;
 *      every other stamp is WAL_STAMP.  So a marked frame was written
 *      only after every byte before it was durable, and no frame before
 *      a marked one can be torn by a power cut.  A big record's direct
 *      write leaves `written` past durable_off until a flush syncs it, so
 *      the flush after it does not mark.  One flipped bit cannot turn
 *      one stamp value into the other (they differ in all eight bits).
 *
 * So a power cut inside one group-commit write, whose several KB the
 * device may persist out of order, leaves a zeroed sector in the frame
 * that failed and no marked frame after it, and the open ends the log
 * there -- none of those frames was acknowledged, because the write
 * never returned.
 *
 * What the rule still reads as a tear: damage that leaves an all-zero
 * sector in a frame that no checking marked frame follows, which is the
 * frames of the last group commit (and of the one flush right after a
 * big record's direct write, which is not marked), and a flipped bit in the
 * length field that lengthens the newest frame past what was written, so
 * the frame no longer reads as whole.  Either loses the frames from the
 * damage to the end of the log, normally at most the last group commit,
 * and the open reports the whole ones among them (wal_warn_discarded).
 *
 * Property 4 holds only for a segment of version 2 or 3, and property 5
 * only for version 3.  In a version 2 segment (written by a build before
 * the flush mark, which this build reads but never appends to) a block
 * zeroed in the middle of the log reads as a tear when whole frames
 * follow it.  In a version 1 segment (unstamped frames, written by a
 * build before the stamp) a frame whose extent holds an all-zero sector
 * by content, a zero BLOB or a zero-padded value, or whose first 1 to 7
 * bytes are the zero low bytes of its LSN at the end of a sector, reads
 * as a tear however it was damaged; there one flipped bit ends the log
 * and drops the acknowledged commits after it.  A device that tears
 * INSIDE a sector breaks property 1 and so breaks the test.
 *
 * 1 (a torn tail: end the log at `off`), or 0 (damage: the caller
 * refuses the log).  A read error reads as damage, since an unreadable
 * tail cannot be shown to hold nothing.  *gap_at, when non-NULL, takes
 * the offset of the first complete frame found past `off`, or 0 when
 * nothing whole follows (the all-zeros tail of every crash and clean
 * close), so the caller can report what the stop discards.
 */
static int
wal_tail_is_torn(int fd, uint32_t ver, off_t off, uint64_t last, off_t fsize,
    off_t *gap_at)
{
	struct wal_tail_q q = { fd, ver, fsize, 0 };
	off_t h;
	int r;

	if (gap_at != NULL)
		*gap_at = 0;
	/* Nothing but zeros past it: the usual tail, after a crash and after
	 * a clean close (the preallocated region, which ends every scan). */
	if (wal_zero_from(fd, off))
		return 1;
	/* A whole stamped frame that does not check: damage, wherever it is
	 * (the last durable frame too, which nothing whole follows). */
	if (ver >= 2 && !XTC_DST_BUG(XTC_DST_BUG_WHOLEOFF) &&  /* planted */
	    wal_st_whole(fd, off, fsize))
		return 0;
	/* The frame of LSN last + 1 + k starts at least k smallest frames
	 * past off, so no frame of the log past off carries a higher LSN. */
	q.hi = last + 2u + (uint64_t)(fsize - off) / wal_flen(ver >= 2, 0);
#if XTC_DST_BUG(XTC_DST_BUG_NEXTONLY)    /* planted bug: only last + 2 */
	q.hi = last + 2u;
#endif
	r = wal_next_frame(&q, off, last + 1u, &h);
	if (r <= 0)
		return r == 0;               /* none: torn; error: damage */
	if (gap_at != NULL)
		*gap_at = h;
	/* A flush boundary past the stop: the failing frame was durable. */
	if (ver >= 3 && (r = wal_marked_from(&q, h, last + 1u)) != 0)
		return 0;                    /* marked, or a read error */
	return wal_gap_has_zero_sector(fd, off, h);
}

/*
 * Say at WARN what a torn-tail stop discarded (REREVIEW-phaseb SF-2).
 *
 * A stop that cuts COMPLETE frames away deserves an operator's
 * attention.  After a crash those frames were never acknowledged, since
 * the write that would have put the failing frame there never returned.
 * But in a version 1 or 2 segment, or past damage that the rule still
 * reads as a tear (see wal_tail_is_torn above), they may have been, and
 * then a part of the database has gone; without this line a
 * truncated history looks exactly like a clean start.
 *
 * `stop` is where the log ends and `gap` the offset of the first complete
 * frame past it.  A `gap` of 0 means nothing whole follows, which is
 * every crash and every clean close, and those stay SILENT: there is
 * nothing to report, and the line must not become noise at each start.
 * Counts the complete frames from `gap` to the end of the file, so the
 * line names frames and bytes and not just an offset.  The failing frame
 * itself is not among them (its own bytes are the hole the stop is
 * about), so the count is the whole frames the log loses.  The message
 * stays short enough for the default record_max of 256 bytes with a long
 * directory; what the cut can mean is in sqlxtc.md, not here.
 */
static void
wal_warn_discarded(const char *dir, uint32_t seg, int fd, uint32_t ver,
    off_t stop, off_t gap, off_t fsize)
{
	off_t at = gap, last = gap;
	uint64_t lsn;
	uint32_t len;
	unsigned long n = 0;

	if (gap == 0)
		return;
	while (at < fsize && wal_frame_ok(fd, at, fsize, ver, &lsn, &len)) {
		at += (off_t)wal_flen(ver >= 2, len);
		last = at;
		n++;
	}
	XTC_LOG_WARN_F("sqlxtc wal: " WAL_SEG_FMT " ends at %#llx: %lu whole "
	    "frame%s (%llu bytes) past it were discarded as an interrupted "
	    "write", dir, seg, (unsigned long long)stop, n, n == 1 ? "" : "s",
	    (unsigned long long)(last - gap));
}

/* Walk one segment (fd) of the chain: see wal_walk. */
static int
wal_walk_seg(struct wal_walk *k, int fd, uint32_t seg, int newest)
{
	struct wal_rd r;
	struct wal_seg_hdr h;
	const uint8_t *body;
	uint8_t *buf = NULL;
	size_t cap = 0;
	off_t off = (off_t)WAL_SEG_HDR;
	uint64_t lsn, wa;
	uint32_t len;
	int rc = XTC_OK;

	if (!wal_seg_hdr_read(fd, seg, &h)) {
		if (newest && wal_zero_from(fd, (off_t)WAL_SEG_HDR)) {
			k->nohdr = 1;
			return XTC_OK;
		}
		return wal_walk_bad(k->dir, seg, "no valid segment header");
	}
	if (k->last != UINT64_MAX && h.first_lsn != k->last + 1)
		return wal_walk_bad(k->dir, seg, "its first LSN does not "
		    "follow the previous segment");
	k->last = h.first_lsn - 1;
	wal_rd_init(&r, fd, 1);
	r.stamped = h.ver >= 2;
	r.synced = h.ver >= 3;
	while (wal_rd_frame(&r, off, &lsn, &len, &body)) {
		if (lsn != k->last + 1) {
			rc = wal_walk_bad(k->dir, seg,
			    "a frame's LSN breaks the sequence");
			break;
		}
		wa = WAL_WA(seg, (uint64_t)off + wal_boff(r.stamped));
		if (body == NULL && k->cb != NULL && wa >= k->from_wa) {
			if (len > cap) {
				uint8_t *nb = realloc(buf, len);
				if (nb == NULL) {
					rc = XTC_E_NOMEM;
					break;
				}
				buf = nb;
				cap = len;
			}
			if (!wal_rd_body(&r, off, len, buf)) {
				rc = XTC_E_IO;
				break;
			}
			body = buf;
		}
		off += (off_t)wal_flen(r.stamped, len);
		k->last = lsn;
		if (k->cb != NULL && wa >= k->from_wa &&
		    k->cb(lsn, wa, body, len, k->user) != 0) {
			k->stopped = 1;
			break;
		}
	}
	free(r.buf);
	free(r.dec);
	free(buf);
	k->end = off;
	/* Only the newest segment may end before its last byte in anything
	 * but zeros (a roll waits until the old segment is durable), and only
	 * when nothing whole lies past the frame it ends at, or that frame's
	 * own bytes carry the image of an interrupted write. */
	if (rc == XTC_OK && !k->stopped && !newest && !wal_zero_from(fd, off))
		rc = wal_walk_bad(k->dir, seg, "a damaged frame before the "
		    "end of an older segment");
	if (rc == XTC_OK && !k->stopped && newest) {
		off_t gap = 0;

		if (!wal_tail_is_torn(fd, h.ver, off, k->last, r.fsize,
		    &gap))
			rc = wal_walk_bad(k->dir, seg, "a frame that does not "
			    "check with whole frames of the log after it: the "
			    "damage is inside the log, not a torn tail");
		else
			wal_warn_discarded(k->dir, seg, fd, h.ver, off, gap,
			    r.fsize);
	}
	return rc;
}

/* 1 if segment `seg` of `dir` has no valid header and only zeros past
 * the header block: a segment made ahead of its roll (wal_pre_create),
 * or a roll's create, that never took a frame. */
static int
wal_seg_blank(const char *dir, uint32_t seg)
{
	struct wal_seg_hdr h;
	char p[1200];
	int fd, blank;

	wal_seg_path(dir, seg, p, sizeof p);
	if ((fd = open(p, O_RDONLY)) < 0)
		return 0;
	blank = !wal_seg_hdr_read(fd, seg, &h) &&
	    wal_zero_from(fd, (off_t)WAL_SEG_HDR);
	close(fd);
	return blank;
}

static int
wal_seg_walk(struct wal_walk *k, uint32_t first, uint32_t hi)
{
	char p[1200];
	uint64_t s;                      /* hi may be WAL_WA_MAX_SEG */
	uint64_t top = hi;               /* the newest segment with a frame */
	int fd, rc = XTC_OK;

	k->last = UINT64_MAX;
	k->end = (off_t)WAL_SEG_HDR;
	k->stopped = k->nohdr = 0;
	/* A blank segment hi is created before the one below it is done
	 * (wal_pre_create), so that one may end in a torn frame: it is the
	 * end of the log, and is walked as the newest. */
	if (hi > first && wal_seg_blank(k->dir, hi))
		top = hi - 1u;
	for (s = first; s <= hi && rc == XTC_OK && !k->stopped; s++) {
		wal_seg_path(k->dir, (uint32_t)s, p, sizeof p);
		if ((fd = open(p, O_RDONLY)) < 0)
			return wal_walk_bad(k->dir, (uint32_t)s,
			    "missing from the chain");
		rc = wal_walk_seg(k, fd, (uint32_t)s, s >= top);
		close(fd);
	}
	if (k->last == UINT64_MAX)
		k->last = 0;
	return rc;
}

/*
 * Open the segment log for wal_open: create the directory, then either
 * start segment 1 (no segment, or not append: an existing log is
 * removed) or append to the newest segment after its last complete
 * frame.  The chain from opts->check_from's segment (the oldest when it
 * is 0, or below the oldest) is checked first, the way wal_scan_segs
 * reads it (wal_seg_walk): appending past a point recovery stops at
 * would make every later commit invisible to it, so a lost or damaged
 * segment there refuses the open (XTC_E_IO).  Sets w->fd, seg, seg_lo and
 * seg_base; *o is the log position of the append point and *maxlsn the
 * last LSN issued: the highest one on disk, or the newest header's first
 * LSN - 1 when no frame is left (retention deleted every segment that
 * held one).  A newest segment with no header never took a frame (a
 * roll writes the header first): a crash in that roll left it, and it
 * is removed.
 */
static int
wal_open_segs(wal_t *w, const wal_opts_t *opts, off_t *o, uint64_t *maxlsn)
{
	struct wal_walk k;
	struct wal_seg_hdr h;
	struct stat sb;
	char p[1200];
	uint32_t lo, hi, first;
	uint64_t s;
	int rc;

	if (opts->segment_bytes < 2u * WAL_SEG_HDR ||
	    opts->segment_bytes > WAL_SEG_BYTES_MAX)
		return XTC_E_INVAL;          /* must fit the offset field */
	if ((w->dir = strdup(opts->path)) == NULL)
		return XTC_E_NOMEM;
	/* Every directory fsync of the open is checked: a log whose names
	 * may not be durable takes no commit.  The directory's own name is
	 * synced even when it exists: an earlier open may have made it and
	 * then failed this fsync. */
	if (mkdir(w->dir, 0700) != 0 && errno != EEXIST)
		return XTC_E_INTERNAL;
	if (wal_sync_dir(w->dir) != 0)
		return XTC_E_IO;
	w->seg_bytes = opts->segment_bytes;
	wal_seg_list(w->dir, &lo, &hi);
	if (!opts->append && hi != 0) {
		/* Oldest first, each durable before the next and all before
		 * segment 1 exists: a crash leaves one contiguous range, never
		 * a new segment 1 beside old ones (as the roll's unlinks). */
		for (s = lo; s <= hi; s++) {
			wal_seg_path(w->dir, (uint32_t)s, p, sizeof p);
			(void)unlink(p);
			if (wal_sync_dir(p) != 0)
				return XTC_E_IO;
		}
		lo = hi = 0;
	}
	memset(&k, 0, sizeof k);
	k.dir = w->dir;
	/* A check_from past the newest segment is left to the replay, which
	 * refuses it (wal_scan_segs_end): here the newest is walked. */
	first = WAL_WA_SEG(opts->check_from);
	if (first < lo)
		first = lo;
	if (first > hi)
		first = hi;
	if (hi != 0 && (rc = wal_seg_walk(&k, first, hi)) != XTC_OK)
		return rc;
	if (hi != 0 && k.nohdr) {
		/* The roll's create that crashed: drop it, and append to the
		 * segment before it (whose end the walk did not record). */
		if (hi == lo && hi != 1)
			return wal_walk_bad(w->dir, hi, "no segment before it "
			    "carries the LSN");
		wal_seg_path(w->dir, hi, p, sizeof p);
		(void)unlink(p);
		if (wal_sync_dir(p) != 0)
			return XTC_E_IO;
		if (--hi < lo)
			hi = 0;                  /* the first segment's create */
		else if ((rc = wal_seg_walk(&k, hi, hi)) != XTC_OK)
			return rc;
	}
	if (hi == 0) {
		if (wal_seg_create(w, 1, 1, 0) != 0)
			return XTC_E_IO;
		w->stamped = w->synced = 1;
		*o = (off_t)WAL_SEG_HDR;
		*maxlsn = 0;
		return XTC_OK;
	}
	wal_seg_path(w->dir, hi, p, sizeof p);
	/* The names an earlier process made are durable before this one
	 * appends: its directory fsync may have failed (a roll that
	 * fail-stopped on it leaves its new segment as the newest). */
	if (wal_sync_dir(p) != 0)
		return XTC_E_IO;
	w->fd = wal_open_fd(p, O_RDWR, &w->dsync);
	if (w->fd < 0 || !wal_seg_hdr_read(w->fd, hi, &h))
		return XTC_E_IO;
	w->seg = hi;
	w->seg_lo = lo;
	w->seg_base = h.base;
	w->stamped = h.ver >= 2;
	w->synced = h.ver >= 3;       /* 0: wal_open rolls past it */
	/* k.last is at least the newest header's first LSN - 1 (the walk
	 * starts each segment from its header). */
	*maxlsn = k.last;
	/* Drop a torn tail (or the zero fill past the end), durably: once a
	 * roll makes this an older segment, the chain walk requires it to
	 * be zeros past its last frame, and a truncate that a power cut
	 * loses brings torn bytes back (REREVIEW-sbf SF2).  An O_DSYNC fd
	 * does not cover a truncate.  One fdatasync per open; a failure
	 * refuses the open, as the walk would after the next roll. */
	if (fstat(w->fd, &sb) == 0 && sb.st_size > (off_t)k.end &&
	    (ftruncate(w->fd, k.end) != 0 || fdatasync(w->fd) != 0))
		return XTC_E_IO;
	*o = (off_t)(h.base + (uint64_t)k.end);
	return XTC_OK;
}

/* wal_open_segs as one blocking job: its directory walk, opens,
 * unlinks and chain read run off the loop (xtc_blocking_run; inline
 * off a loop). */
static void wal_nap(void);
static int wal_pre_take(wal_t *w);

struct wal_open_job {
	wal_t            *w;
	const wal_opts_t *opts;
	off_t             o;
	uint64_t          maxlsn;
};

static int
wal_open_segs_job(void *arg)
{
	struct wal_open_job *j = arg;

	return wal_open_segs(j->w, j->opts, &j->o, &j->maxlsn);
}

static int
wal_open_segs_off(wal_t *w, const wal_opts_t *opts, off_t *o,
    uint64_t *maxlsn)
{
	struct wal_open_job j;
	int rc, res = XTC_E_INTERNAL;

	j.w = w;
	j.opts = opts;
	j.o = 0;
	j.maxlsn = 0;
	while ((rc = xtc_blocking_run(wal_open_segs_job, &j, &res)) ==
	    XTC_E_AGAIN)
		wal_nap();
	if (rc != XTC_OK)
		return rc;
	*o = j.o;
	*maxlsn = j.maxlsn;
	return res;
}

int
wal_open(const wal_opts_t *opts, wal_t **out)
{
	wal_t *w;
	off_t o = 0;
	uint64_t maxlsn = 0, last = UINT64_MAX;

	if (opts == NULL || opts->path == NULL || out == NULL)
		return XTC_E_INVAL;
	w = calloc(1, sizeof *w);
	if (w == NULL)
		return XTC_E_NOMEM;
	w->fd = -1;
	if (opts->segment_bytes != 0) {
		int rc = wal_open_segs_off(w, opts, &o, &maxlsn);
		if (rc != XTC_OK) {
			if (w->fd >= 0)
				close(w->fd);
			free(w->dir);
			free(w);
			return rc;
		}
	} else if ((w->fd = wal_open_fd(opts->path,
	    O_RDWR | O_CREAT | (opts->append ? 0 : O_TRUNC), &w->dsync)) < 0) {
		free(w);
		return XTC_E_INTERNAL;   /* no XTC_E_IO in the core enum -- see gaps ledger */
	}
	if (opts->append && opts->segment_bytes == 0) {
		/* Continue an existing log: resume LSNs past the highest on
		 * disk, and append after the last COMPLETE record (a torn tail
		 * from a crash mid-append is dropped). */
		int tr;
		if (wal_tail_ok(w->fd, opts->tail)) {
			o = (off_t)opts->tail->end;   /* trusted: no scan */
			maxlsn = opts->tail->max_lsn;
			last = opts->tail->last_off;
		} else {
			wal_scan_tail(w->fd, &o, &maxlsn);
		}
		tr = ftruncate(w->fd, o);  /* drop torn tail */
		(void)tr;                  /* non-fatal: appends overwrite it */
	}
	w->window_ns = opts->window_ns > 0 ? opts->window_ns : 500000;   /* 0.5ms */
	w->max_batch = opts->max_batch > 0 ? opts->max_batch : 256;
	/* block-aligned: a direct write goes straight from the ring */
	w->ring = xtc_aligned_alloc(WAL_BLK, WAL_RING);
	w->slot = calloc(WAL_SLOTS, sizeof *w->slot);
	if (w->ring == NULL || w->slot == NULL) {
		xtc_aligned_free(w->ring); free(w->slot); close(w->fd);
		free(w->dir); free(w);
		return XTC_E_NOMEM;
	}
	(void)pthread_mutex_init(&w->res_mu, NULL);
	(void)pthread_mutex_init(&w->fl_mu, NULL);
	wal_reset_marks(w, (uint64_t)o, maxlsn);
	if (o != 0 && last != UINT64_MAX)
		w->last_pos = last;           /* from the verified hint */
	/* A segmented log's open does no file I/O on the loop's thread
	 * (test_onloop_io): the direct-I/O probe is a durable write.  A
	 * full offload queue leaves the log buffered (best-effort, as the
	 * roll's). */
	if (w->seg_bytes != 0)
		(void)xtc_blocking_run(wal_dio_job, w, &(int){ 0 });
	else
		wal_dio_setup(w);
	/* A failed upgrade fails the open; a deferred one is the caller's
	 * (wal_upgrade). */
	if (!opts->defer_upgrade && wal_upgrade(w) != XTC_OK) {
		wal_close(w);
		return XTC_E_IO;
	}
	*out = w;
	return XTC_OK;
}

/*
 * The newest segment is a version 1 or 2 one, from an older build: its
 * frames are read, but this build writes only version 3 segments
 * (stamped frames that may mark a flush boundary), so the first frame
 * goes to a new segment.  The roll writes no frame, and sets synced
 * (wal_roll_swap).
 */
int
wal_upgrade(wal_t *w)
{
	if (w == NULL || w->seg_bytes == 0 || w->synced ||
	    XTC_DST_BUG(XTC_DST_BUG_V1APPEND))     /* planted: append to v1 */
		return XTC_OK;
	w->stamped = 1;
	return wal_roll(w);
}

void
wal_close(wal_t *w)
{
	struct wal_waiter *q;
	char p[1200];

	if (w == NULL)
		return;
	/* A segment made ahead of a roll that never came: remove it, so the
	 * newest segment on disk is the one the log ends in.  The open would
	 * remove it too (no header); the directory fsync orders it before
	 * any later unlink, as the roll's unlinks are. */
	if (w->seg_bytes != 0 && wal_pre_take(w)) {
		(void)close(w->pre_hfd);
		(void)close(w->pre_fd);
		wal_seg_path(w->dir, w->pre_seg, p, sizeof p);
		(void)unlink(p);
		(void)wal_sync_dir(p);      /* lost: a blank segment, removed */
	}
	while ((q = w->wfree) != NULL) {
		w->wfree = q->next;
		xtc_notify_destroy(q->n);
		xtc_free(q);
	}
	(void)pthread_mutex_destroy(&w->fl_mu);
	(void)pthread_mutex_destroy(&w->res_mu);
	if (w->fd >= 0)
		close(w->fd);
	xtc_aligned_free(w->ring);
	xtc_aligned_free(w->stage);
	free(w->slot);
	free(w->dir);
	free(w);
}

/*
 * res_mu / fl_mu are held only for a few instructions and never across a
 * park, but under involuntary preemption (xtc_runtime_set_preempt_involuntary) a
 * fiber could still be preempted while holding one; a loop-mate that
 * then blocks its OS thread on the same mutex can never let the holder
 * run again (test_wal_kill preempt-nokill hung that way with no kill at
 * all).  A proc critical section makes the preemption timer defer for
 * the hold.  Off a proc both calls are no-ops.
 */
static void
wal_lock(pthread_mutex_t *m)
{
	xtc_proc_critical_enter();
	(void)pthread_mutex_lock(m);
}

static void
wal_unlock(pthread_mutex_t *m)
{
	(void)pthread_mutex_unlock(m);
	xtc_proc_critical_leave();
}

/*
 * DST pessimal point: under the simulator with buggify on, yield the
 * fiber here on a seeded coin.  Every site sits in a window a reviewer
 * flagged (the copy between reservation and publication, a leader about
 * to write, a waiter about to park, the direct big-record write): the
 * yield lets peers run there and makes the window a kill delivery point,
 * so test_sim_wal_kill can kill a committer at exactly that moment.  A
 * single relaxed load in production; never called with a lock held.
 */
static void
wal_buggify_yield(const char *site)
{
	if (XTC_SIM_BUGGIFY(site) && xtc_sim_buggify_fault(250) &&
	    !xtc_pid_is_none(xtc_self()))
		xtc_yield();
}

/* Copy n bytes to ring position pos (wrapping). */
static void
ring_put(wal_t *w, uint64_t pos, const void *src, size_t n)
{
	size_t at = (size_t)(pos & (WAL_RING - 1)), k = WAL_RING - at;
	if (n <= k) {
		memcpy(w->ring + at, src, n);
	} else {
		memcpy(w->ring + at, src, k);
		memcpy(w->ring, (const uint8_t *)src + k, n - k);
	}
}

/* A wal_put_fn into the ring at an advancing position. */
struct wal_ring_sink {
	wal_t   *w;
	uint64_t pos;
};

static int
wal_ring_sink_put(void *ctx, const void *src, size_t n)
{
	struct wal_ring_sink *k = ctx;

	ring_put(k->w, k->pos, src, n);
	k->pos += n;
	return 1;
}

/* Copy the frame (hdr, record, trl) into the ring at start, stamped if
 * the log is.  The yield is the window between the reservation and the
 * publication that test_sim_wal_kill kills a committer in. */
static void
wal_ring_frame(wal_t *w, uint64_t start, const uint8_t *hdr,
    const void *record, uint32_t len, const uint8_t *trl)
{
	struct wal_ring_sink k;

	if (w->stamped) {
		wal_buggify_yield("wal.append.copy_yield");
		k.w = w;
		k.pos = start;
		(void)wal_stamp_emit(hdr, record, len, trl, WAL_STAMP,
		    wal_ring_sink_put, &k);
		return;
	}
	ring_put(w, start, hdr, WAL_REC_HDR);
	wal_buggify_yield("wal.append.copy_yield");   /* reserved, unpublished */
	if (len)
		ring_put(w, start + WAL_REC_HDR, record, len);
	ring_put(w, start + WAL_REC_HDR + len, trl, WAL_REC_CRC);
}

/* fl_mu held: advance the contiguous-completed watermark. */
static void
wal_advance_copied(wal_t *w)
{
	for (;;) {
		uint64_t want = w->copied_lsn + 1;
		struct wal_slot *s = &w->slot[want & (WAL_SLOTS - 1)];
		if (xtc_atomic_load_u64(&s->lsn, xtc_mo_acquire) != want)
			return;
		w->copied_lsn = want;
		w->copied_pos = s->end;
	}
}

/* fl_mu held on entry and exit: wake every waiter `durable` covers and,
 * if any waiter is left, hand ONE of them the leadership.
 *
 * The waiters are unlinked under fl_mu and signalled after it is
 * dropped.  Signalling every covered waiter under fl_mu (a thread's
 * signal is a futex wake, ~3 us), the baton last, kept the log idle for
 * most of each round: at 64 threads the gap between one fdatasync and the
 * next pwrite was 68 us against 41 us of I/O.  Order, measured with
 * bench_wal: fiber waiters and the first WAL_WAKE_FIRST thread waiters
 * before the baton (they re-append in time to join the next batch: the
 * baton first lost 15% at 4 threads and 10% at 64 fibers), then the
 * baton, then the other threads, whose wakes no longer delay the next
 * flush (32 threads: 282k commits/s against 125k).  An unlinked waiter is
 * touched only by its own committer once signalled, so the lists are
 * complete before the first signal. */
#define WAL_WAKE_FIRST 2
static void
wal_wake_locked(wal_t *w, uint64_t durable, int give_baton)
{
	struct wal_waiter *q, *now = NULL, *later = NULL, *bat = NULL;
	struct wal_waiter **nt = &now, **lt = &later;
	int k = 0;
	while ((q = w->wq) != NULL && q->need <= durable) {
		w->wq = q->next;
		q->next = NULL;
		if (q->fiber || k++ < WAL_WAKE_FIRST) {
			*nt = q;
			nt = &q->next;
		} else {
			*lt = q;
			lt = &q->next;
		}
	}
	if (give_baton && w->wq != NULL && !w->flushing) {
		bat = w->wq;
		bat->baton = 1;
		w->flushing = 1;             /* counted for the baton holder */
		w->wq = bat->next;
	}
	if (now == NULL && bat == NULL && later == NULL)
		return;
	wal_unlock(&w->fl_mu);
	while ((q = now) != NULL) {
		now = q->next;
		(void)xtc_notify_signal(q->n);
	}
	if (bat != NULL)
		(void)xtc_notify_signal(bat->n);
	while ((q = later) != NULL) {
		later = q->next;
		(void)xtc_notify_signal(q->n);
	}
	wal_lock(&w->fl_mu);
}

/*
 * Keep the file written with zeros at least WAL_PRE_AHEAD past `upto`,
 * WAL_PRE_CHUNK at a time.  The next appends then OVERWRITE written
 * blocks inside the file instead of growing it, so a commit's fdatasync
 * flushes data only -- no size or extent metadata to journal.  Measured
 * on this XFS NVMe, 300-byte commits: append+fdatasync 104 us, the same
 * into a pre-written file 34 us (an fallocate'd, unwritten range: 43 us,
 * 120 us at 4 KiB -- it still converts extents, so real zeros).
 * WiredTiger preallocates its log (__log_prealloc), InnoDB's redo files
 * are fixed size.  The leader writes the zeros inside its flush, so
 * every commit queued behind it waits for them: WAL_PRE_CHUNK is one
 * 1 MiB write (~0.3-0.5 ms), once per MiB of log.  It was 8 MiB (8 such
 * writes, ~3 ms): the top latency slots of an open-loop ledger run at
 * 35k commits/s, p99.9 2.9 ms against 0.6 ms at 1 MiB (64-vCPU host;
 * 512 KiB was no better, 256 KiB cost p99).  Zeros end the log for every scan: a zero frame has
 * length 0 and checksum 0, and a length-0 record's checksum is never 0
 * (FNV-1a of 12 bytes from an odd basis is odd).
 *
 * Leader-only (w->flushing held, fl_mu NOT held): normal records reach
 * the file only through the leader, and the direct writer takes the
 * leadership too, so nothing else writes past `upto` meanwhile.  The
 * fdatasync that follows also makes the zeros durable (once a chunk).
 * Best-effort: a failed extension leaves the log appending, as before.
 */
#define WAL_PRE_CHUNK (1u << 20)
#define WAL_PRE_AHEAD (4u << 20)
/* test_wal_zero_step sees each call's zero bytes (it #includes wal.c). */
#ifndef WAL_ZERO_TEST_HOOK
#define WAL_ZERO_TEST_HOOK(n) ((void)0)
#endif
static void
wal_prealloc(wal_t *w, uint64_t upto)
{
	static _Alignas(WAL_BLK) const uint8_t zeros[WAL_PRE_CHUNK];
	uint64_t at, end;
	if (upto + WAL_PRE_AHEAD <= w->pre_end)
		return;
	at = w->pre_end > upto ? w->pre_end : upto;
	if (w->dio)                      /* blocks past upto's: no live byte */
		at = (at + WAL_BLK - 1) & ~(uint64_t)(WAL_BLK - 1);
	end = at + WAL_PRE_CHUNK;
	if (w->seg_bytes != 0) {
		/* No zeros past the segment's end: the next frame that would
		 * cross it goes to a new segment (wal_roll_if). */
		uint64_t lim = w->seg_base +
		    ((w->seg_bytes + WAL_BLK - 1) & ~(uint64_t)(WAL_BLK - 1));
		if (at >= lim)
			return;
		if (end > lim)
			end = lim;
	}
	WAL_ZERO_TEST_HOOK(end - at);
	if (!wal_put(w->fd, zeros, (size_t)(end - at), wal_foff(w, at)))
		return;
	w->pre_end = end;
}

/* Leader: write ring bytes [from, upto) to the same file offsets. */
static int
wal_write_ring(wal_t *w, uint64_t from, uint64_t upto)
{
	size_t at = (size_t)(from & (WAL_RING - 1));
	size_t n = (size_t)(upto - from), k = WAL_RING - at;
	if (n <= k)
		return wal_put(w->fd, w->ring + at, n, wal_foff(w, from));
	return wal_put(w->fd, w->ring + at, k, wal_foff(w, from)) &&
	    wal_put(w->fd, w->ring, n - k, wal_foff(w, from + k));
}

/* Leader, direct I/O (wal_dio_setup): write [from, upto) as the whole
 * blocks that hold it, in ONE write: the ring's full blocks in place
 * (two pieces at the wrap) and the partial last block from stage, its
 * tail zeroed.  The ring keeps every byte of the first block: a
 * reservation needs room from that block's start (wal_append). */
static int
wal_write_dio(wal_t *w, uint64_t from, uint64_t upto)
{
	struct iovec iv[3];
	uint64_t fa = from & ~(uint64_t)(WAL_BLK - 1);
	uint64_t ua = upto & ~(uint64_t)(WAL_BLK - 1), tot = 0;
	size_t at, n, k, done = 0;
	int ni = 0, i;
	if (ua > fa) {
		at = (size_t)(fa & (WAL_RING - 1));
		n = (size_t)(ua - fa);
		k = WAL_RING - at;
		iv[ni].iov_base = w->ring + at;
		iv[ni++].iov_len = n <= k ? n : k;
		if (n > k) {
			iv[ni].iov_base = w->ring;
			iv[ni++].iov_len = n - k;
		}
	}
	if (upto > ua) {
		at = (size_t)(ua & (WAL_RING - 1));  /* a block: never wraps */
		n = (size_t)(upto - ua);
		memcpy(w->stage, w->ring + at, n);
		memset(w->stage + n, 0, WAL_BLK - n);
		iv[ni].iov_base = w->stage;
		iv[ni++].iov_len = WAL_BLK;
	}
	for (i = 0; i < ni; i++)
		tot += iv[i].iov_len;
	return xtc_aio_pwritev(w->fd, iv, ni, wal_foff(w, fa), &done) ==
	    XTC_OK && done == tot;
}

/* fl_mu held on entry and exit, w->flushing set by the caller: write
 * and fdatasync the contiguous completed prefix, up to at least `need`
 * (the leader's own record, which its own copy has completed). */
static void
wal_flush_locked(wal_t *w, uint64_t need)
{
	uint64_t from, upto, lsn_upto;
	uint32_t nrec;
	int ok = 1, spins = 0;
	for (;;) {
		wal_advance_copied(w);
		if (w->copied_pos >= need)
			break;
		/* A record before ours is mid-copy (a memcpy: it never parks):
		 * wait for it outside the lock. */
		wal_unlock(&w->fl_mu);
		if (++spins > 64) {
			if (xtc_pid_is_none(xtc_self())) (void)xtc_thrd_sleep_ns(1000);
			else xtc_yield();
		}
		wal_lock(&w->fl_mu);
	}
	from = xtc_atomic_load_u64(&w->written, xtc_mo_relaxed);
	upto = w->copied_pos;
	lsn_upto = w->copied_lsn;
	/* Buggify: flush only up to our own record instead of the whole
	 * completed prefix -- more, smaller batches and fsync boundaries for
	 * crash recovery to cut at (legal: no batching promise is made). */
	if (XTC_SIM_BUGGIFY("wal.flush.tiny_batch") && xtc_sim_buggify_fault(300) &&
	    need > from && need < upto) {
		uint64_t l = w->copied_lsn;
		while (
		    l > xtc_atomic_load_u64(&w->durable_lsn, xtc_mo_relaxed) &&
		    w->slot[l & (WAL_SLOTS - 1)].end > need)
			l--;
		upto = w->slot[l & (WAL_SLOTS - 1)].end;
		lsn_upto = l;
	}
	nrec = (uint32_t)(lsn_upto -
	    xtc_atomic_load_u64(&w->durable_lsn, xtc_mo_relaxed));
	/* Everything before `from` is durable, so the frame there (written
	 * and durable_off move by whole frames) marks a flush boundary: the
	 * open reads a failing frame before a marked one as damage
	 * (wal_tail_is_torn).  After a big record's direct write, written is
	 * past durable_off until a flush syncs it, and nothing is marked.
	 * The ring keeps the mark, so a direct-I/O flush that rewrites this
	 * block writes it again. */
#if !XTC_DST_BUG(XTC_DST_BUG_SYNCOFF)    /* planted bug: no flush mark */
	if (w->synced && from < upto &&
	    from == xtc_atomic_load_u64(&w->durable_off, xtc_mo_relaxed))
		w->ring[from & (WAL_RING - 1)] = WAL_STAMP_SYNC;
#endif
	wal_unlock(&w->fl_mu);
	wal_buggify_yield("wal.flush.leader_yield");

	if (xtc_atomic_load_i32(&w->failed, xtc_mo_acquire)) {
		ok = 0;
	} else if (upto >
	    xtc_atomic_load_u64(&w->durable_off, xtc_mo_relaxed)) {
		wal_prealloc(w, upto);
		ok = from == upto ? 1 :      /* written directly; only sync it */
		    w->dio ? wal_write_dio(w, from, upto) :
		    wal_write_ring(w, from, upto);
#if XTC_DST_BUG(XTC_DST_BUG_NODURABLE)
		/* planted bug: skip the fdatasync but still report durable */
#else
		if (ok && !w->dsync && xtc_aio_fdatasync(w->fd) != 0)
			ok = 0;              /* (an O_DSYNC write was the sync) */
#endif
	}

	wal_lock(&w->fl_mu);
	if (ok) {
		xtc_atomic_store_u64(&w->written, upto, xtc_mo_release);
		if (upto >
		    xtc_atomic_load_u64(&w->durable_off, xtc_mo_relaxed)) {
			xtc_atomic_store_u64(&w->durable_off, upto,
			    xtc_mo_release);
			xtc_atomic_store_u64(&w->durable_lsn, lsn_upto,
			    xtc_mo_release);
		}
		w->s_batches++;
		w->s_commits += nrec;
		if (nrec > w->s_maxbatch) w->s_maxbatch = nrec;
	} else {
		wal_fail_now(w, "a write or fdatasync of", 0);
		w->s_failed += nrec;
	}
}

/* Wait (fl_mu held; returns with it held) until `need` is durable, the
 * log fails, or this committer is handed the leadership. */
static void
wal_wait_locked(wal_t *w, uint64_t need)
{
	struct wal_waiter *q = w->wfree, **pp;
	if (q != NULL) {
		w->wfree = q->next;
	} else {
		/* xtc_calloc: the preemption-safe allocator (a fiber here
		 * holds no lock, but could be preempted inside glibc's) */
		q = xtc_calloc(1, sizeof *q);
		if (q == NULL || xtc_notify_create(NULL, &q->n) != XTC_OK) {
			/* no waiter object: poll instead */
			xtc_free(q);
			wal_unlock(&w->fl_mu);
			if (xtc_pid_is_none(xtc_self())) (void)xtc_thrd_sleep_ns(20000);
			else (void)xtc_proc_sleep(20000);
			wal_lock(&w->fl_mu);
			return;
		}
	}
	q->need = need;
	q->baton = 0;
	q->fiber = !xtc_pid_is_none(xtc_self());
	for (pp = &w->wq; *pp != NULL && (*pp)->need <= need; pp = &(*pp)->next)
		;
	q->next = *pp;
	*pp = q;
	wal_unlock(&w->fl_mu);
	wal_buggify_yield("wal.wait.queued_yield");
	(void)xtc_notify_wait(q->n, -1);
	wal_lock(&w->fl_mu);
	/* A covered waiter was unlinked by the waker; a baton holder too.
	 * Unlink defensively (a stored signal from an earlier round). */
	for (pp = &w->wq; *pp != NULL; pp = &(*pp)->next)
		if (*pp == q) { *pp = q->next; break; }
	if (q->baton) {
		q->baton = 0;
		w->flushing = 0;             /* the caller re-claims it below */
	}
	q->next = w->wfree;
	w->wfree = q;
}

/* fl_mu held: make `need` durable -- lead a flush, or wait for one. */
static int
wal_durable_locked(wal_t *w, uint64_t need)
{
	for (;;) {
		if (xtc_atomic_load_u64(&w->durable_off, xtc_mo_acquire) >=
		    need) {
			/* Covered.  A baton holder that turns out to be covered
			 * (noxu's handoff) passes the leadership on, so the
			 * waiters behind it are never left without a leader. */
			if (!w->flushing && w->wq != NULL)
				wal_wake_locked(w,
				    xtc_atomic_load_u64(&w->durable_off,
				        xtc_mo_relaxed),
				    1);
			return XTC_OK;
		}
		if (xtc_atomic_load_i32(&w->failed, xtc_mo_acquire)) {
			wal_wake_locked(w, UINT64_MAX, 0);   /* fail them all */
			return XTC_E_IO;
		}
		if (!w->flushing) {
			w->flushing = 1;
			wal_flush_locked(w, need);
			w->flushing = 0;
			wal_wake_locked(w,
			    xtc_atomic_load_i32(&w->failed, xtc_mo_acquire) ?
			        UINT64_MAX :
			        xtc_atomic_load_u64(&w->durable_off,
			            xtc_mo_relaxed),
			    1);
			continue;
		}
		wal_wait_locked(w, need);
	}
}

/* Sleep briefly: park a fiber, block a thread. */
static void
wal_nap(void)
{
	if (xtc_pid_is_none(xtc_self()))
		(void)xtc_thrd_sleep_ns(20LL * 1000);
	else
		(void)xtc_proc_sleep(20LL * 1000);
}

/* Append n bytes of the big record's stream to stage; write each full
 * stage to the file at *at (direct I/O: wal_write_big_dio). */
static int
wal_big_put(wal_t *w, size_t *fill, uint64_t *at, const void *src, size_t n)
{
	const uint8_t *p = src;
	while (n > 0) {
		size_t k = WAL_STAGE - *fill < n ? WAL_STAGE - *fill : n;
		memcpy(w->stage + *fill, p, k);
		*fill += k;
		p += k;
		n -= k;
		if (*fill == WAL_STAGE) {
			if (!wal_put(w->fd, w->stage, WAL_STAGE,
			    wal_foff(w, *at)))
				return 0;
			*at += WAL_STAGE;
			*fill = 0;
		}
	}
	return 1;
}

/* wal_big_put as a wal_put_fn, for a stamped frame's stream. */
struct wal_big_sink {
	wal_t   *w;
	size_t   fill;
	uint64_t at;
};

static int
wal_big_sink_put(void *ctx, const void *src, size_t n)
{
	struct wal_big_sink *k = ctx;

	return wal_big_put(k->w, &k->fill, &k->at, src, n);
}

/* The frame (hdr, record, trl) through wal_big_put, stamped if the log
 * is: 1 if every full stage was written. */
static int
wal_big_frame(wal_t *w, struct wal_big_sink *k, const uint8_t *hdr,
    const void *record, uint32_t len, const uint8_t *trl)
{
	uint8_t stamp = WAL_STAMP;

#if XTC_DST_BUG(XTC_DST_BUG_STAMPBIG)    /* planted bug: big frames unstamped */
	stamp = 0;
#endif
	if (w->stamped)
		return wal_stamp_emit(hdr, record, len, trl, stamp,
		    wal_big_sink_put, k);
	return wal_big_put(w, &k->fill, &k->at, hdr, WAL_REC_HDR) &&
	    wal_big_put(w, &k->fill, &k->at, record, len) &&
	    wal_big_put(w, &k->fill, &k->at, trl, WAL_REC_CRC);
}

/*
 * The big record at `start`, direct I/O: the whole blocks from the one
 * holding `start` (its earlier, durable bytes come from the ring, as a
 * flush writes them) through the record's end, staged WAL_STAGE at a
 * time, the last block zero-padded.  Then the record's partial last
 * block goes into the ring, where the next flush rewrites that block
 * from.  Leader (and direct) only: nothing else is reserved meanwhile,
 * so those ring bytes belong to no other record.
 */
static int
wal_write_big_dio(wal_t *w, uint64_t start, const uint8_t *hdr,
    const void *record, uint32_t len, const uint8_t *trl)
{
	struct wal_big_sink bs;
	uint64_t end = start + wal_flen(w->stamped, len);
	uint64_t ea = end & ~(uint64_t)(WAL_BLK - 1), b;
	size_t k;

	bs.w = w;
	bs.fill = 0;
	bs.at = start & ~(uint64_t)(WAL_BLK - 1);
	if (!wal_big_put(w, &bs.fill, &bs.at,
	    w->ring + (bs.at & (WAL_RING - 1)), (size_t)(start - bs.at)) ||
	    !wal_big_frame(w, &bs, hdr, record, len, trl))
		return 0;
	if (bs.fill > 0) {
		k = (bs.fill + WAL_BLK - 1) & ~(size_t)(WAL_BLK - 1);
		memset(w->stage + bs.fill, 0, k - bs.fill);
		if (!wal_put(w->fd, w->stage, k, wal_foff(w, bs.at)))
			return 0;
	}
	/* Its partial tail block [ea, end) into the ring, for the next
	 * flush: the stage still holds it (from bs.at, a block start at or
	 * below ea; nothing when the frame ended on a stage boundary). */
	b = ea > start ? ea : start;
	if (b < end)
		ring_put(w, b, w->stage + (b - bs.at), (size_t)(end - b));
	return 1;
}

/* The big stamped record at `start`, buffered: its stream staged and
 * written WAL_STAGE at a time (the stage is the leader's, allocated
 * here when the log has no direct I/O). */
static int
wal_write_big_st(wal_t *w, uint64_t start, const uint8_t *hdr,
    const void *record, uint32_t len, const uint8_t *trl)
{
	struct wal_big_sink bs;

	if (w->stage == NULL &&
	    (w->stage = xtc_aligned_alloc(WAL_BLK, WAL_STAGE)) == NULL)
		return 0;
	bs.w = w;
	bs.fill = 0;
	bs.at = start;
	if (!wal_big_frame(w, &bs, hdr, record, len, trl))
		return 0;
	return bs.fill == 0 || wal_put(w->fd, w->stage, bs.fill,
	    wal_foff(w, bs.at));
}

/* res_mu held: 1 if a frame of `need` bytes must go to a new segment
 * (the current one has a frame and this one would take it past
 * segment_bytes). */
static int
wal_seg_full(const wal_t *w, uint64_t need)
{
	return w->seg_bytes != 0 && w->res_pos > w->seg_base + WAL_SEG_HDR &&
	    w->res_pos - w->seg_base + need > w->seg_bytes;
}

/*
 * The next segment, made ahead of its roll (wal_bg_job), so a roll on
 * the commit path writes only the new segment's header: the create, the
 * zeros through the first frame's block, their fdatasync, the directory
 * fsync that makes the name durable and the direct-I/O probe all run
 * here, off the commit path.  The file is left with no header (zeros):
 * a crash before its roll leaves a newest segment that never took a
 * frame, which the open removes (wal_open_segs).  The roll writes the
 * header through pre_hfd, a plain fd, as wal_seg_create does.  Caller:
 * wal_bg_job, the only one running (pre_st RUNNING).  0 or -1.
 */
#define WAL_PRE_LEN (WAL_SEG_HDR + WAL_BLK)
static _Alignas(WAL_BLK) const uint8_t wal_zeros[WAL_PRE_LEN];

/* 1 if fd (O_DSYNC) takes direct I/O for the segment: O_DIRECT set and
 * the first frame's block written back as zeros (wal_dio_setup's probe,
 * for an empty segment). */
static int
wal_pre_dio(const wal_t *w, int fd, int dsync)
{
#if WAL_DIO && defined(O_DIRECT)
	if (!dsync || w->stage == NULL || !wal_dio_align_ok(fd) ||
	    xtc_fs_set_direct(fd, 1) != XTC_OK)
		return 0;
	if (pwrite(fd, wal_zeros, WAL_BLK, (off_t)WAL_SEG_HDR) !=
	    (ssize_t)WAL_BLK) {
		(void)xtc_fs_set_direct(fd, 0);
		return 0;
	}
	return 1;
#else
	(void)w;
	(void)fd;
	(void)dsync;
	return 0;
#endif
}

static int
wal_pre_create(wal_t *w)
{
	char p[1200];
	int hfd, fd, dsync;

	wal_seg_path(w->dir, w->seg + 1, p, sizeof p);
	if ((hfd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0600)) < 0)
		return -1;
	/* The size and the name durable before the roll: then a frame the
	 * roll lets in is lost to a crash only with its own bytes. */
	if (pwrite(hfd, wal_zeros, WAL_PRE_LEN, 0) != (ssize_t)WAL_PRE_LEN ||
	    fdatasync(hfd) != 0) {
		(void)close(hfd);
		(void)unlink(p);
		(void)wal_sync_dir(p);
		return -1;
	}
	/* A name that is not durable is not used: the roll then creates
	 * the segment itself, and its own directory fsync decides.  The
	 * unlink is not synced (that just failed); a name a crash brings
	 * back is a segment with no header, which the open removes. */
	if (wal_sync_dir(p) != 0) {
		(void)close(hfd);
		(void)unlink(p);
		return -1;
	}
	if ((fd = wal_open_fd(p, O_RDWR, &dsync)) < 0) {
		(void)close(hfd);
		(void)unlink(p);
		(void)wal_sync_dir(p);
		return -1;
	}
	w->pre_seg = w->seg + 1;
	w->pre_hfd = hfd;
	w->pre_fd = fd;
	w->pre_dsync = dsync;
	w->pre_dio = wal_pre_dio(w, fd, dsync);
	return 0;
}

/*
 * The segment work a roll used to do on the commit path, run after it:
 * unlink the segments the retention boundary releases (oldest first,
 * each durable before the next, as wal_roll_io does), then make the next
 * segment (wal_pre_create).  The unlinks come first, so when one runs
 * the newest segment is the current one, whose header is durable (a
 * roll returns only after its fdatasync): the LSN outlives them.  Runs
 * on a blocking-pool thread for the writer proc (wal_bg_run), or inline
 * under the simulator and off a loop.  Only one job runs, and never
 * during a roll: it starts only from QUEUED, and a roll waits out
 * RUNNING before it looks at the segments (wal_pre_take).
 */
static int
wal_bg_job(void *arg)
{
	wal_t *w = arg;
	char p[1200];
	int32_t st = WAL_PRE_QUEUED;
	uint32_t rel, upto, k;

	if (!xtc_atomic_cas_i32(&w->pre_st, &st, WAL_PRE_RUNNING,
	    xtc_mo_acq_rel, xtc_mo_acquire))
		return 0;                    /* a roll took the request over */
	/* Only below a current segment whose header and name this handle
	 * made durable: an open's newest segment may have been left by a
	 * process that died between its header write and the syncs. */
	rel = WAL_WA_SEG(xtc_atomic_load_u64(&w->release, xtc_mo_acquire));
	upto = !w->seg_made ? 0 : rel < w->seg ? rel : w->seg;
	for (k = w->seg_lo; k < upto; k++) {
		wal_seg_path(w->dir, k, p, sizeof p);
		(void)unlink(p);
		/* A failed fsync here loses no commit: a segment a crash
		 * brings back is below the flush boundary, which recovery
		 * starts from.  So it is reported (wal_sync_dir), and the
		 * unlinks stop at k, which the next job retries: the range
		 * left stays contiguous. */
		if (wal_sync_dir(p) != 0)
			break;
		wal_lock(&w->res_mu);
		w->seg_lo = k + 1u;
		wal_unlock(&w->res_mu);
	}
	st = w->seg != WAL_WA_MAX_SEG &&
	    !xtc_atomic_load_i32(&w->failed, xtc_mo_acquire) &&
	    wal_pre_create(w) == 0 ? WAL_PRE_READY : WAL_PRE_NONE;
	xtc_atomic_store_i32(&w->pre_st, st, xtc_mo_release);
	return 0;
}

/* Run a queued wal_bg_job, parking a fiber (the pool runs it).  A job
 * the pool could not take is dropped: the next roll then does the work
 * itself. */
static void
wal_bg_run(wal_t *w)
{
	int32_t st = WAL_PRE_QUEUED;
	int res = 0;

	if (xtc_atomic_load_i32(&w->pre_st, xtc_mo_acquire) != WAL_PRE_QUEUED)
		return;
	if (xtc_blocking_run(wal_bg_job, w, &res) != XTC_OK)
		(void)xtc_atomic_cas_i32(&w->pre_st, &st, WAL_PRE_NONE,
		    xtc_mo_acq_rel, xtc_mo_acquire);
}

/*
 * Ask for a wal_bg_job.  The writer proc runs it when it is alive (a
 * message, so the asking committer never waits for it); otherwise the
 * caller runs it here when `inline_ok` (a roll on the commit path, off
 * the engine: tests and benches with no writer).  A forced roll does not
 * (the clean close's roll comes after wal_writer_stop, and a segment
 * made then would only be deleted by wal_close).  The caller holds no
 * lock, the direct flag or the leadership.
 */
static void
wal_bg_request(wal_t *w, int inline_ok)
{
	uint8_t kind = WAL_KIND_PRE;
	int32_t st = WAL_PRE_NONE;
	int alive = xtc_atomic_load_i32(&w->writer_alive, xtc_mo_acquire);

	if ((!alive && !inline_ok) ||
	    !xtc_atomic_cas_i32(&w->pre_st, &st, WAL_PRE_QUEUED,
	    xtc_mo_acq_rel, xtc_mo_acquire))
		return;
	if (alive && xtc_send(w->writer_pid, &kind, sizeof kind) == XTC_OK)
		return;
	if (alive && !inline_ok) {
		st = WAL_PRE_QUEUED;
		(void)xtc_atomic_cas_i32(&w->pre_st, &st, WAL_PRE_NONE,
		    xtc_mo_acq_rel, xtc_mo_acquire);
		return;
	}
	wal_bg_run(w);
}

/* A roll (direct flag and leadership held) claims the segment step:
 * waits out a running job, takes a queued one over, and returns 1 when
 * the next segment is ready (pre_fd, pre_hfd).  pre_st is ROLLING until
 * the roll stores NONE. */
static int
wal_pre_take(wal_t *w)
{
	int32_t st;

	for (;;) {
		st = xtc_atomic_load_i32(&w->pre_st, xtc_mo_acquire);
		if (st == WAL_PRE_RUNNING) {
			wal_nap();
			continue;
		}
		if (xtc_atomic_cas_i32(&w->pre_st, &st, WAL_PRE_ROLLING,
		    xtc_mo_acq_rel, xtc_mo_acquire))
			return st == WAL_PRE_READY;
	}
}


/* Swap the handle onto the segment job->seg opened: everything reserved
 * is durable and this caller holds the direct flag and the leadership,
 * so no frame is in the ring.  The new segment's position 0 (j->base) is
 * the old end rounded up to WAL_BLK, so a direct-I/O flush stays
 * aligned; its first frame starts after the header block. */
static void
wal_roll_swap(wal_t *w, const struct wal_roll_job *j)
{
	wal_lock(&w->res_mu);
	wal_lock(&w->fl_mu);
	w->fd = j->fd;
	w->dsync = j->dsync;
	w->seg = j->seg;
	if (j->del_upto > w->seg_lo)
		w->seg_lo = j->del_upto;
	w->seg_base = j->base;
	w->seg_made = 1;
	w->synced = w->stamped;      /* the new segment is version 3 */
	wal_reset_marks(w, j->base + WAL_SEG_HDR, w->next_lsn);
	if (j->pre) {
		/* wal_pre_create wrote zeros through the first frame block
		 * and decided direct I/O on this fd. */
		w->dio = j->dio;
		w->pre_end = j->base + WAL_PRE_LEN;
	}
	wal_unlock(&w->fl_mu);
	wal_unlock(&w->res_mu);
}

/*
 * Start a new segment if a frame of `need` bytes no longer fits in the
 * current one (force: always), deleting the old segments the retention
 * boundary allows (force: before it returns; else in wal_bg_job, after
 * it).  Called with no lock held, before a reservation; the
 * caller re-checks after (another committer may fill the new segment
 * first).  The roll takes the direct flag, which holds off every new
 * reservation, waits until everything reserved is durable, takes the
 * leadership, and then writes the header of the segment made ahead of
 * it (wal_pre_create), or creates one when none is ready, off the loop
 * (xtc_blocking_run).  A failed open fail-stops the log: the
 * old segment is full, so no commit could be written anywhere.
 */
static int
wal_roll_if(wal_t *w, uint64_t need, int force)
{
	struct wal_roll_job j;
	uint64_t target;
	uint32_t rel;
	int rc, res = -1;

	for (;;) {
		wal_lock(&w->res_mu);
		if (xtc_atomic_load_i32(&w->failed, xtc_mo_acquire)) {
			wal_unlock(&w->res_mu);
			return XTC_E_IO;
		}
		if (!force && !wal_seg_full(w, need)) {
			wal_unlock(&w->res_mu);
			return XTC_OK;
		}
		if (!w->direct)
			break;
		wal_unlock(&w->res_mu);
		wal_nap();
	}
	w->direct = 1;
	target = w->res_pos;
	wal_unlock(&w->res_mu);

	/* Everything reserved durable, then the leadership: as the direct
	 * writer (wal_append_direct) does. */
	wal_lock(&w->fl_mu);
	rc = wal_durable_locked(w, target);
	while (rc == XTC_OK && w->flushing) {
		wal_unlock(&w->fl_mu);
		wal_nap();
		wal_lock(&w->fl_mu);
	}
	if (rc == XTC_OK)
		w->flushing = 1;
	wal_unlock(&w->fl_mu);
	if (rc == XTC_OK) {
		wal_buggify_yield("wal.roll.durable_yield");
		memset(&j, 0, sizeof j);
		/* First, so no wal_bg_job runs from here on (it moves
		 * seg_lo). */
		if ((j.pre = wal_pre_take(w)) != 0) {
			j.fd = w->pre_fd;
			j.hfd = w->pre_hfd;
			j.dsync = w->pre_dsync;
			j.dio = w->pre_dio;
		} else {
			j.fd = -1;
		}
		j.w = w;
		j.seg = w->seg + 1;
		/* Nothing is reserved meanwhile (the direct flag). */
		j.first_lsn = w->next_lsn + 1;
		j.base = (target + WAL_BLK - 1) & ~(uint64_t)(WAL_BLK - 1);
		rel = WAL_WA_SEG(xtc_atomic_load_u64(&w->release,
		    xtc_mo_acquire));
		/* wal_roll deletes what the boundary allows before it
		 * returns; a roll on the commit path leaves the unlinks to
		 * wal_bg_job, after it. */
		j.del_upto = !force ? w->seg_lo : rel < j.seg ? rel : j.seg;
		/* A full offload queue did not run the job: wait and retry. */
		while ((rc = w->seg == WAL_WA_MAX_SEG ? XTC_E_RESOURCE :
		    xtc_blocking_run(wal_roll_io, &j, &res)) == XTC_E_AGAIN)
			wal_nap();
		if (rc != XTC_OK && j.pre) {
			/* Not run: the pre-created segment stays headerless
			 * on disk, which the open removes. */
			(void)close(j.hfd);
			(void)close(j.fd);
		}
		if (rc != XTC_OK || res != 0) {
			/* The job closed what it opened; the old segment
			 * stays open and full. */
			if (rc == XTC_OK && j.err != 0)
				wal_fail_now(w, "the directory fsync naming the "
				    "segment after", xtc_err_from_errno(j.err));
			else
				wal_fail_now(w, "starting the segment after", rc);
			rc = XTC_E_IO;
		} else {
			wal_roll_swap(w, &j);
			/* Best-effort (a failure leaves it buffered). */
			if (!j.pre)
				(void)xtc_blocking_run(wal_dio_job, w, &res);
		}
		xtc_atomic_store_i32(&w->pre_st, WAL_PRE_NONE,
		    xtc_mo_release);
		wal_lock(&w->fl_mu);
		w->flushing = 0;
		wal_wake_locked(w, rc == XTC_OK ?
		    xtc_atomic_load_u64(&w->durable_off, xtc_mo_relaxed) :
		    UINT64_MAX, 1);
		wal_unlock(&w->fl_mu);
	}
	wal_lock(&w->res_mu);
	w->direct = 0;
	wal_unlock(&w->res_mu);
	/* The next segment, and the unlinks this roll left: the writer
	 * proc's job, or this committer's once it holds nothing. */
	if (rc == XTC_OK)
		wal_bg_request(w, !force);
	return rc;
}

/* Write a big record's frame (header, body, trailer) at log position
 * start, straight to the file: 1 if every byte was written.  The caller
 * holds the direct flag and the leadership (wal_append_direct). */
static int
wal_write_big(wal_t *w, uint64_t start, uint64_t lsn, const void *record,
    uint32_t len)
{
	uint8_t hdr[WAL_REC_HDR], trl[WAL_REC_CRC];
	uint64_t crc;
	uint32_t done, k;
	int ok;

	memcpy(hdr, &lsn, 8);
	memcpy(hdr + 8, &len, 4);
	crc = wal_rec_crc(lsn, len, record);
	wal_trl_put(trl, crc, w->stamped);
	if (w->dio)
		return wal_write_big_dio(w, start, hdr, record, len, trl);
	if (w->stamped)
		return wal_write_big_st(w, start, hdr, record, len, trl);
	ok = wal_put(w->fd, hdr, WAL_REC_HDR, wal_foff(w, start));
	/* The body in pieces of at most 16 MiB per aio. */
	for (done = 0; ok && done < len; done += k) {
		k = len - done < (1u << 24) ? len - done : (1u << 24);
		ok = wal_put(w->fd, (const uint8_t *)record + done, k,
		    wal_foff(w, start + WAL_REC_HDR + done));
	}
	return ok && wal_put(w->fd, trl, WAL_REC_CRC,
	    wal_foff(w, start + WAL_REC_HDR + len));
}

/*
 * A record bigger than a quarter of the log buffer (a bulk transaction)
 * is written straight to the file, as JE writes an oversized entry and
 * WiredTiger an "unbuffered" one.  The `direct` flag (under res_mu) holds
 * off new reservations -- they nap and retry rather than block, because
 * the writer parks (its own flush, xtc_aio) and a fiber blocked on a
 * pthread mutex would stall the loop that parked fiber needs.  Then:
 * make everything reserved before it durable, reserve its range, pwrite
 * it, and publish it like a copied record, so a leader fdatasyncs it with
 * nothing left to write for it.  Rare (bulk loads), so serializing the log
 * behind it is fine.
 */
static uint64_t
wal_append_direct(wal_t *w, const void *record, uint32_t len, uint64_t *end,
    uint64_t *wa, int *rc)
{
	uint64_t need = wal_flen(w->stamped, len), start, lsn;
	uint64_t target;
	struct wal_slot *s;
	int ok;

	for (;;) {                       /* one direct writer at a time */
		wal_lock(&w->res_mu);
		if (!w->direct && wal_seg_full(w, need)) {
			wal_unlock(&w->res_mu);
			if ((*rc = wal_roll_if(w, need, 0)) != XTC_OK)
				return 0;
			continue;
		}
		if (!w->direct)
			break;
		wal_unlock(&w->res_mu);
		wal_nap();
	}
	w->direct = 1;
	target = w->res_pos;
	wal_unlock(&w->res_mu);

	/* Everything before it durable, then take the leadership: no other
	 * leader may write (or zero-fill, wal_prealloc) while this pwrites.
	 * Nothing new is reserved meanwhile, so a running leader has only
	 * records below target left and soon lets go. */
	wal_lock(&w->fl_mu);
	*rc = wal_durable_locked(w, target);
	while (*rc == XTC_OK && w->flushing) {
		wal_unlock(&w->fl_mu);
		wal_nap();
		wal_lock(&w->fl_mu);
	}
	if (*rc == XTC_OK)
		w->flushing = 1;
	wal_unlock(&w->fl_mu);
	wal_buggify_yield("wal.direct.leader_yield");
	wal_lock(&w->res_mu);
	if (*rc != XTC_OK) {
		w->direct = 0;
		wal_unlock(&w->res_mu);
		return 0;
	}
	lsn = ++w->next_lsn;
	start = w->res_pos;              /* == target: nobody reserved since */
	*wa = w->seg_bytes == 0 ? 0 :
	    WAL_WA(w->seg, start - w->seg_base + wal_boff(w->stamped));
	w->last_pos = start;
	w->res_pos = start + need;
	xtc_atomic_store_u64(&w->off, w->res_pos, xtc_mo_relaxed);
	wal_unlock(&w->res_mu);

	ok = wal_write_big(w, start, lsn, record, len);
	if (start + need > w->pre_end)   /* the record grew the file */
		w->pre_end = w->dio ? (start + need + WAL_BLK - 1) &
		    ~(uint64_t)(WAL_BLK - 1) : start + need;

	wal_lock(&w->fl_mu);
	if (ok) {
		/* in the page cache: the next leader only needs to sync it */
		xtc_atomic_store_u64(&w->written, start + need, xtc_mo_release);
		s = &w->slot[lsn & (WAL_SLOTS - 1)];
		s->end = start + need;
		xtc_atomic_store_u64(&s->lsn, lsn, xtc_mo_release);
		xtc_atomic_fetch_add_u64(&w->s_bytes, len, xtc_mo_relaxed);
	} else {
		/* fail-stop: the reserved range is never published, so no LSN
		 * after it can become durable either */
		wal_fail_now(w, "a write of", 0);
		w->s_failed++;
	}
	w->flushing = 0;
	wal_wake_locked(w,
	    ok ? xtc_atomic_load_u64(&w->durable_off, xtc_mo_relaxed) :
	         UINT64_MAX,
	    1);
	wal_unlock(&w->fl_mu);
	wal_lock(&w->res_mu);
	w->direct = 0;
	wal_unlock(&w->res_mu);
	if (!ok) {
		*rc = XTC_E_IO;
		return 0;
	}
	*end = start + need;
	*rc = XTC_OK;
	return lsn;
}

/* Reserve room for one record and copy it in.  Returns its LSN and end
 * position, or 0 (*rc set) on failure.  Never holds a lock while copying. */
static uint64_t
wal_append(wal_t *w, const void *record, uint32_t len, uint64_t *end,
    uint64_t *wa, int *rc)
{
	uint64_t need = wal_flen(w->stamped, len), start, lsn, crc;
	uint8_t hdr[WAL_REC_HDR], trl[WAL_REC_CRC];
	struct wal_slot *s;

	if (need > WAL_RING / 4)
		return wal_append_direct(w, record, len, end, wa, rc);
	for (;;) {
		wal_lock(&w->res_mu);
		if (xtc_atomic_load_i32(&w->failed, xtc_mo_acquire)) {
			wal_unlock(&w->res_mu);
			*rc = XTC_E_IO;
			return 0;
		}
		if (w->direct) {             /* a big record is being written */
			wal_unlock(&w->res_mu);
			wal_nap();
			continue;
		}
		if (wal_seg_full(w, need)) {
			wal_unlock(&w->res_mu);
			if ((*rc = wal_roll_if(w, need, 0)) != XTC_OK)
				return 0;
			continue;
		}
		/* Room in the ring (the oldest unwritten byte must not be
		 * overwritten) and a free completion slot for the LSN. */
		/* (from the start of the block holding the oldest unwritten
		 * byte: a direct flush rewrites that block from the ring) */
		if (w->res_pos + need -
		            (xtc_atomic_load_u64(&w->written, xtc_mo_acquire) &
		                ~(uint64_t)(WAL_BLK - 1)) <=
		        WAL_RING &&
		    w->next_lsn + 1 -
		            xtc_atomic_load_u64(&w->durable_lsn,
		                xtc_mo_acquire) <
		        WAL_SLOTS)
			break;
		{
			uint64_t target = w->res_pos;
			wal_unlock(&w->res_mu);
			/* Full: make what is reserved so far durable, then retry. */
			wal_lock(&w->fl_mu);
			*rc = wal_durable_locked(w, target);
			wal_unlock(&w->fl_mu);
			if (*rc != XTC_OK)
				return 0;
		}
	}
	lsn = ++w->next_lsn;
	start = w->res_pos;
	*wa = w->seg_bytes == 0 ? 0 :
	    WAL_WA(w->seg, start - w->seg_base + wal_boff(w->stamped));
	w->last_pos = start;
	w->res_pos += need;
	xtc_atomic_store_u64(&w->off, w->res_pos, xtc_mo_relaxed);
	wal_unlock(&w->res_mu);

	memcpy(hdr, &lsn, 8);
	memcpy(hdr + 8, &len, 4);
	crc = wal_rec_crc(lsn, len, record);
	wal_trl_put(trl, crc, w->stamped);
	wal_ring_frame(w, start, hdr, record, len, trl);
	s = &w->slot[lsn & (WAL_SLOTS - 1)];
	s->end = start + need;
	xtc_atomic_store_u64(&s->lsn, lsn, xtc_mo_release); /* publish */
	xtc_atomic_fetch_add_u64(&w->s_bytes, len, xtc_mo_relaxed);
	*end = start + need;
	*rc = XTC_OK;
	return lsn;
}

static int
wal_commit_any(wal_t *w, const void *record, uint32_t len, uint64_t *lsn,
    uint64_t *wa)
{
	uint64_t my_lsn, end = 0, my_wa = 0;
	int rc;

	if (w == NULL || (record == NULL && len != 0))
		return XTC_E_INVAL;
	/* In a segmented log every byte of the frame must have an address
	 * (else wal_end_wa past it would wrap): a record alone in its
	 * segment starts after the header. */
	if (w->seg_bytes != 0 && (uint64_t)WAL_SEG_HDR + wal_flen(w->stamped,
	    len) > WAL_WA_OFF_MASK + 1u)
		return XTC_E_INVAL;
	/*
	 * A kill (xtc_exit_pid, a linked exit) raised at a park point below
	 * -- the waiter queue, the leader's yield or aio, a nap -- would
	 * unwind this fiber with its waiter still queued (a leader later
	 * hands that dead waiter the leadership), with the leadership or the
	 * direct flag held, or with its reserved range never published; the
	 * next flush then waits forever (test_wal_kill).  So the commit runs
	 * with cancellation masked and the kill is delivered by
	 * xtc_mask_leave once the record is durable or failed.  Off a proc
	 * both calls are no-ops.
	 */
#if !XTC_DST_BUG(XTC_DST_BUG_WALKILL)       /* planted bug: unmasked */
	(void)xtc_mask_enter();
#endif
	if ((my_lsn = wal_append(w, record, len, &end, &my_wa, &rc)) != 0) {
		wal_lock(&w->fl_mu);
		rc = wal_durable_locked(w, end);
		wal_unlock(&w->fl_mu);
	}
#if !XTC_DST_BUG(XTC_DST_BUG_WALKILL)
	(void)xtc_mask_leave();      /* may not return: a latched kill */
#endif
	if (rc == XTC_OK && lsn != NULL)
		*lsn = my_lsn;
	if (rc == XTC_OK && wa != NULL)
		*wa = my_wa;
	return rc;
}

/*
 * The writer proc no longer carries the log: every committer appends and
 * group-commits itself.  It is kept as a proc a caller can spawn and stop
 * (tests and the engine do), flushing whatever is reserved but not yet
 * durable when it is told to stop.
 */
/* At-exit hook of the writer proc: runs on a normal return AND when the
 * proc is killed (xtc_exit_pid, a link), so wal_writer_stop never waits
 * out its timeout for a writer that is already gone. */
static void
wal_writer_gone(void *arg)
{
	wal_t *w = arg;
	xtc_atomic_store_i32(&w->writer_alive, 0, xtc_mo_release);
}

static void
wal_writer_proc(void *arg)
{
	wal_t *w = arg;
	if (xtc_proc_at_exit(wal_writer_gone, w) != XTC_OK)
		wal_writer_gone(w);          /* no hook: stop must not wait */
	for (;;) {
		void *m = NULL;
		size_t n = 0;
		if (xtc_recv(&m, &n, -1) != XTC_OK || m == NULL)
			continue;
		if (n >= 1 && ((const uint8_t *)m)[0] == WAL_KIND_STOP) {
			free(m);
			break;
		}
		if (n >= 1 && ((const uint8_t *)m)[0] == WAL_KIND_PRE)
			wal_bg_run(w);
		free(m);
	}
	(void)xtc_mask_enter();          /* as wal_commit_any: no torn flush */
	wal_lock(&w->fl_mu);
	(void)wal_durable_locked(w, w->res_pos);
	wal_unlock(&w->fl_mu);
	(void)xtc_mask_leave();
}

int
wal_writer_spawn(wal_t *w, xtc_loop_t *loop, xtc_pid_t *pid)
{
	xtc_proc_opts_t o = XTC_PROC_OPTS_INIT;
	xtc_pid_t p;
	int rc;

	if (w == NULL || loop == NULL)
		return XTC_E_INVAL;
	o.name = "wal";
	xtc_atomic_store_i32(&w->writer_alive, 1, xtc_mo_release);
	rc = xtc_proc_spawn(loop, wal_writer_proc, w, &o, &p);
	if (rc != XTC_OK) {
		xtc_atomic_store_i32(&w->writer_alive, 0, xtc_mo_release);
		return rc;
	}
	w->writer_pid = p;
	if (pid != NULL)
		*pid = p;
	/* The session's first roll finds its segment made. */
	if (w->seg_bytes != 0)
		wal_bg_request(w, 0);
	return XTC_OK;
}

xtc_pid_t
wal_writer_pid(const wal_t *w)
{
	return w->writer_pid;
}

int
wal_commit(wal_t *w, const void *record, uint32_t len, uint64_t *lsn)
{
	return wal_commit_any(w, record, len, lsn, NULL);
}

int
wal_commit_sync(wal_t *w, const void *record, uint32_t len, uint64_t *lsn)
{
	return wal_commit_any(w, record, len, lsn, NULL);
}

int
wal_commit_wa(wal_t *w, const void *record, uint32_t len, uint64_t *lsn,
    uint64_t *wa)
{
	return wal_commit_any(w, record, len, lsn, wa);
}

uint64_t
wal_end_wa(wal_t *w)
{
	uint64_t wa = 0;

	if (w == NULL || w->seg_bytes == 0)
		return 0;
	wal_lock(&w->res_mu);
	wa = WAL_WA(w->seg, w->res_pos - w->seg_base);
	wal_unlock(&w->res_mu);
	return wa;
}

void
wal_set_release(wal_t *w, uint64_t wa)
{
	uint64_t cur;

	if (w == NULL)
		return;
	cur = xtc_atomic_load_u64(&w->release, xtc_mo_relaxed);
	while (wa > cur &&
	    !xtc_atomic_cas_weak_u64(&w->release, &cur, wa, xtc_mo_release,
	        xtc_mo_relaxed))
		;
}

void
wal_seg_range(wal_t *w, uint32_t *lo, uint32_t *cur)
{
	uint32_t a = 0, b = 0;

	if (w != NULL) {
		wal_lock(&w->res_mu);
		a = w->seg_lo;
		b = w->seg;
		wal_unlock(&w->res_mu);
	}
	if (lo != NULL)
		*lo = a;
	if (cur != NULL)
		*cur = b;
}

int
wal_roll(wal_t *w)
{
	int rc, masked;

	if (w == NULL || w->seg_bytes == 0)
		return XTC_E_INVAL;
	masked = xtc_mask_enter() == XTC_OK;   /* as wal_commit_any */
	rc = wal_roll_if(w, 0, 1);
	if (masked)
		(void)xtc_mask_leave();
	return rc;
}

void
wal_fail_stop(wal_t *w)
{
	if (w != NULL)
		xtc_atomic_store_i32(&w->failed, 1, xtc_mo_release);
}

int
wal_failed(const wal_t *w)
{
	return w != NULL && xtc_atomic_load_i32(&w->failed, xtc_mo_acquire);
}

/* Rebind an open log handle to `path` after it was replaced on disk
 * (the compaction rename).  This layer just wrote the file, so its end
 * offset and highest LSN are known: no rescan (a rescan cost ~0.2 s per
 * 100 MB, all of it with commits quiesced).  Caller holds no concurrent
 * committers. */
static int
wal_rebind_at(wal_t *w, const char *path, off_t off, uint64_t lsn)
{
	int dsync, fd = wal_open_fd(path, O_RDWR, &dsync);
	if (fd < 0)
		return XTC_E_INTERNAL;
	if (w->fd >= 0) close(w->fd);
	w->fd = fd;
	w->dsync = dsync;
	wal_reset_marks(w, (uint64_t)off, lsn);
	wal_dio_setup(w);
	return XTC_OK;
}

int
wal_sync_dir(const char *path)
{
	char dir[1100];
	char *slash;
	int dfd, rc, e;
	snprintf(dir, sizeof dir, "%s", path);
	slash = strrchr(dir, '/');
	if (slash != NULL) *slash = '\0'; else { dir[0] = '.'; dir[1] = '\0'; }
	dfd = open(dir, O_RDONLY);
	if (dfd < 0) {
		rc = -1;
	} else {
		rc = fsync(dfd);
		e = errno;
		(void)close(dfd);
		errno = e;
	}
	if (rc != 0) {
		e = errno;
		XTC_LOG_WARN_F("sqlxtc wal: the fsync of directory %s failed "
		    "(%s): a name made or removed in it may not be durable",
		    dir, xtc_strerror(xtc_err_from_errno(e)));
		errno = e;
	}
	return rc;
}

/* Emit context for wal_checkpoint: appends framed records to the temp
 * compaction file, assigning fresh sequential LSNs that CONTINUE the
 * log's sequence (they start just above the handle's next_lsn), so LSNs
 * never go backwards across a checkpoint -- see wal_checkpoint. */
/*
 * The records are staged in a 1 MiB buffer and written in large
 * chunks: three pwrite()s per record (header, body, trailer) made a W=1
 * TPC-C checkpoint ~2M syscalls and 1-3.5 s, all of it with commits
 * quiesced.  `off` counts bytes emitted (flushed + staged).
 */
#define WAL_CMP_BUF (1u << 20)
struct wal_cmp_ctx {
	int fd; off_t off; uint64_t lsn; int err;
	off_t last;                              /* the last frame starts here */
	uint8_t *buf; size_t blen; off_t boff;   /* staged bytes start at boff */
};

static void
wal_cmp_flush(struct wal_cmp_ctx *c)
{
	size_t done = 0;
	while (!c->err && done < c->blen) {
		ssize_t n = pwrite(c->fd, c->buf + done, c->blen - done,
		    c->boff + (off_t)done);
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			c->err = 1;
		else
			done += (size_t)n;
	}
	/* Start the chunk's write-back now (advisory, no wait): the dump
	 * of the live set is hundreds of MB, and left to the kernel it was
	 * written back in one burst that the log's own syncs queued behind
	 * (PostgreSQL's checkpoint_flush_after does the same).  XTC_E_NOSYS
	 * off Linux: the kernel's own write-back then. */
	if (!c->err && c->blen > 0)
		(void)xtc_aio_sync_range(c->fd, c->boff, (int64_t)c->blen, 0);
	c->boff += (off_t)c->blen;
	c->blen = 0;
}

static void
wal_cmp_put(struct wal_cmp_ctx *c, const void *p, size_t n)
{
	const uint8_t *s = p;
	while (n > 0 && !c->err) {
		size_t room = WAL_CMP_BUF - c->blen, k = n < room ? n : room;
		memcpy(c->buf + c->blen, s, k);
		c->blen += k; s += k; n -= k;
		if (c->blen == WAL_CMP_BUF)
			wal_cmp_flush(c);
	}
}

static void
wal_cmp_emit(void *vctx, const void *payload, uint32_t len)
{
	struct wal_cmp_ctx *c = vctx;
	uint8_t hdr[WAL_REC_HDR];
	uint8_t trl[WAL_REC_CRC];
	uint64_t lsn = ++c->lsn;
	uint64_t crc;
	if (c->err)
		return;
	memcpy(hdr, &lsn, 8);
	memcpy(hdr + 8, &len, 4);
	crc = wal_rec_crc(lsn, len, payload);
	memcpy(trl, &crc, WAL_REC_CRC);
	wal_cmp_put(c, hdr, WAL_REC_HDR);
	if (len)
		wal_cmp_put(c, payload, len);
	wal_cmp_put(c, trl, WAL_REC_CRC);
	c->last = c->off;
	c->off += (off_t)WAL_REC_HDR + (off_t)len + (off_t)WAL_REC_CRC;
}

int
wal_checkpoint(wal_t *w, const char *path,
    int (*dump)(wal_emit_fn emit, void *emit_ctx, void *user), void *user)
{
	char tmp[1100];
	struct wal_cmp_ctx c;
	int fd, rc;

	if (w == NULL || path == NULL || dump == NULL)
		return XTC_E_INVAL;
	if ((int)strlen(path) + 9 >= (int)sizeof tmp || w->seg_bytes != 0)
		return XTC_E_INVAL;  /* a segmented log is never compacted */
	if (xtc_atomic_load_i32(&w->failed, xtc_mo_acquire))
		return XTC_E_IO;
	snprintf(tmp, sizeof tmp, "%s.compact", path);
	fd = open(tmp, O_RDWR | O_CREAT | O_TRUNC, 0600);
	if (fd < 0)
		return XTC_E_INTERNAL;
	c.fd = fd; c.off = 0; c.err = 0; c.last = 0;
	c.blen = 0; c.boff = 0;
	c.buf = malloc(WAL_CMP_BUF);
	if (c.buf == NULL) {
		(void)close(fd);
		(void)unlink(tmp);
		return XTC_E_NOMEM;
	}
	/*
	 * Continue the LSN sequence; do not restart it.  A data page carries
	 * the LSN of the last change written to it, and recovery redoes a
	 * logged page image only if the record's LSN is NEWER than the page's
	 * (bm_apply_page_image_at).  Numbering the compacted log from 1 made
	 * every post-checkpoint record older than the pages flushed before
	 * the checkpoint, so in-place recovery refused their images and lost
	 * post-checkpoint changes on exactly those pages (test_fuzzy_checkpoint
	 * hit it once eviction order flushed tail pages differently;
	 * test_wal_lsn_monotone pins it).  wal_rebind_at resumes next_lsn from
	 * the compacted file's highest LSN, which is now above every LSN the
	 * old log handed out.
	 */
	c.lsn = w->next_lsn;

	/* The dump emits every record of the compacted log, starting with
	 * its own checkpoint record -- this layer does not interpret the
	 * record bytes. */
	rc = dump(wal_cmp_emit, &c, user);
	wal_cmp_flush(&c);
	free(c.buf);
	/* A dump cut short (a page it could not read, no memory): the image
	 * misses live rows, so it must never replace the complete log. */
	if (rc != XTC_OK) {
		(void)close(fd);
		(void)unlink(tmp);
		return rc;
	}
	/* An empty replacement cannot persist the LSN high-water mark.
	 * Reject before rename so reopen cannot restart the sequence. */
	if (!c.err && c.off == 0) {
		(void)close(fd);
		(void)unlink(tmp);
		return XTC_E_INVAL;
	}

	if (c.err || fsync(fd) != 0) {
		(void)close(fd);
		(void)unlink(tmp);
		return XTC_E_INTERNAL;
	}
	(void)close(fd);
	/* Failed during the dump (wal_fail_stop: a page it read was damaged,
	 * so the dump may be cut short): never replace the complete log. */
	if (xtc_atomic_load_i32(&w->failed, xtc_mo_acquire)) {
		(void)unlink(tmp);
		return XTC_E_IO;
	}
	if (rename(tmp, path) != 0) {     /* atomic replace of the live log */
		(void)unlink(tmp);
		return XTC_E_INTERNAL;
	}
	/* Make the rename durable so a crash cannot resurrect the old log.
	 * Past the rename the old name is gone: if its fsync failed, a
	 * commit appended to the new file could be lost with the rename,
	 * so the log fail-stops (as a manifest's rename does). */
	if (wal_sync_dir(path) != 0) {
		wal_fail_now(w, "the directory fsync after compacting",
		    xtc_err_from_errno(errno));
		return XTC_E_IO;
	}
	if (wal_rebind_at(w, path, c.off, c.lsn) != XTC_OK)
		return XTC_E_INTERNAL;
	w->last_pos = (uint64_t)c.last;
	return XTC_OK;
}

int
wal_scan_ex(const char *path, wal_replay_cb cb, void *user, wal_tail_t *tail)
{
	struct wal_rd r;
	int fd, rc = XTC_OK, stopped = 0;
	off_t off = 0, last = 0;
	uint8_t *buf = NULL;
	size_t bufcap = 0;
	uint64_t maxlsn = 0;

	if (tail != NULL)
		memset(tail, 0, sizeof *tail);
	if (path == NULL || cb == NULL)
		return XTC_E_INVAL;
	fd = open(path, O_RDONLY);
	if (fd < 0)
		return XTC_OK;                /* no log yet: nothing to replay */
	wal_rd_init(&r, fd, 1);
	for (;;) {
		uint64_t lsn;
		uint32_t len;
		const uint8_t *body;
		/* Verified before anything is allocated (wal_rd_frame). */
		if (!wal_rd_frame(&r, off, &lsn, &len, &body))
			break;                   /* the end, or a torn tail */
		if (body == NULL) {
			if (len > bufcap) {
				uint8_t *nb = realloc(buf, len);
				if (nb == NULL) { rc = XTC_E_NOMEM; break; }
				buf = nb; bufcap = len;
			}
			if (len > 0 && pread(fd, buf, len, off + (off_t)WAL_REC_HDR) !=
			    (ssize_t)len) {
				stopped = 1;          /* as before: end the replay */
				break;
			}
			body = buf;
		}
		if (lsn > maxlsn)
			maxlsn = lsn;
		last = off;
		off += (off_t)WAL_REC_HDR + (off_t)len + (off_t)WAL_REC_CRC;
		if (cb(lsn, body, len, user) != 0) {
			stopped = 1;
			break;
		}
	}
	if (tail != NULL && rc == XTC_OK && !stopped) {
		tail->valid = 1;
		tail->end = (uint64_t)off;
		tail->last_off = (uint64_t)(off == 0 ? 0 : last);
		tail->max_lsn = maxlsn;
	}
	free(r.buf);
	free(buf);
	close(fd);
	return rc;
}

int
wal_scan(const char *path, wal_replay_cb cb, void *user)
{
	return wal_scan_ex(path, cb, user, NULL);
}

int
wal_scan_segs(const char *dir, uint64_t from_wa, wal_replay_wa_cb cb,
    void *user)
{
	return wal_scan_segs_end(dir, from_wa, cb, user, NULL);
}

int
wal_scan_segs_end(const char *dir, uint64_t from_wa, wal_replay_wa_cb cb,
    void *user, uint64_t *end_wa)
{
	struct wal_walk k;
	uint32_t lo, hi, first;
	int rc;

	if (end_wa != NULL)
		*end_wa = 0;
	if (dir == NULL || cb == NULL)
		return XTC_E_INVAL;
	wal_seg_list(dir, &lo, &hi);
	if (hi == 0)
		return from_wa == 0 ? XTC_OK : XTC_E_NOTFOUND;
	first = from_wa == 0 ? lo : WAL_WA_SEG(from_wa);
	/* Below the oldest: deleted by retention.  Past the newest: the
	 * segment that held from_wa is gone, and with it every frame from
	 * there on (only damage removes the newest segment). */
	if (first < lo || first > hi)
		return XTC_E_NOTFOUND;
	memset(&k, 0, sizeof k);
	k.dir = dir;
	k.from_wa = from_wa;
	k.cb = cb;
	k.user = user;
	rc = wal_seg_walk(&k, first, hi);
	/* The end: the newest segment's append point, or, when it is a
	 * roll's header-less create, the one before it (if walked). */
	if (rc == XTC_OK && !k.stopped && end_wa != NULL) {
		if (!k.nohdr)
			*end_wa = WAL_WA(hi, (uint64_t)k.end);
		else if (hi > first)
			*end_wa = WAL_WA(hi - 1u, (uint64_t)k.end);
	}
	return rc;
}

void
wal_seg_list_dir(const char *dir, uint32_t *lo, uint32_t *hi)
{
	wal_seg_list(dir, lo, hi);
}

int
wal_truncate(wal_t *w)
{
	if (w == NULL || w->seg_bytes != 0)
		return XTC_E_INVAL;
	wal_lock(&w->res_mu);
	wal_lock(&w->fl_mu);
	if (ftruncate(w->fd, 0) != 0) {
		wal_unlock(&w->fl_mu);
		wal_unlock(&w->res_mu);
		return XTC_E_INTERNAL;
	}
	/* next append at offset 0; next_lsn keeps rising */
	wal_reset_marks(w, 0, w->next_lsn);
	wal_unlock(&w->fl_mu);
	wal_unlock(&w->res_mu);
	return XTC_OK;
}

uint64_t
wal_durable_lsn(const wal_t *w)
{
	if (w == NULL)
		return 0;
	return xtc_atomic_load_u64(&w->durable_lsn, xtc_mo_relaxed);
}

uint64_t
wal_size(const wal_t *w)
{
	return w == NULL ? 0 : xtc_atomic_load_u64(&w->off, xtc_mo_relaxed);
}

int
wal_get_tail(wal_t *w, wal_tail_t *out)
{
	if (out == NULL)
		return XTC_E_INVAL;
	memset(out, 0, sizeof *out);
	if (w == NULL)
		return XTC_E_INVAL;
	wal_lock(&w->res_mu);
	wal_lock(&w->fl_mu);
	/* Quiesced only: every reserved byte durable, no direct write, not
	 * failed -- then the file holds exactly the frames in [0, res_pos). */
	if (w->seg_bytes == 0 && !w->direct && !w->flushing &&
	    w->last_pos != UINT64_MAX &&
	    !xtc_atomic_load_i32(&w->failed, xtc_mo_acquire) &&
	    xtc_atomic_load_u64(&w->durable_off, xtc_mo_acquire) ==
	        w->res_pos) {
		out->valid = 1;
		out->end = w->res_pos;
		out->last_off = w->last_pos;
		/* as a scan reports it: the last frame's LSN, 0 for none */
		out->max_lsn = w->res_pos == 0 ? 0 : w->next_lsn;
	}
	wal_unlock(&w->fl_mu);
	wal_unlock(&w->res_mu);
	return out->valid ? XTC_OK : XTC_E_AGAIN;
}

int
wal_fd(const wal_t *w)
{
	return (w == NULL) ? -1 : w->fd;
}

int
wal_flush_through(wal_t *w, uint64_t lsn)
{
	if (w == NULL)
		return XTC_E_INVAL;
	/* The change at `lsn` was logged-and-acked before the page that
	 * carries it was dirtied, so the log is already durable this far in
	 * the current commit-before-apply protocol; report whether it is.
	 * (When uncommitted pages may be stolen to disk, this is where the
	 * log would be forced.) */
	if (xtc_atomic_load_u64(&w->durable_lsn, xtc_mo_relaxed) >= lsn)
		return XTC_OK;
	return XTC_E_AGAIN;
}

int
wal_writer_stop(wal_t *w)
{
	uint8_t kind = WAL_KIND_STOP;
	int rc, i;

	if (w == NULL)
		return XTC_E_INVAL;
	while ((rc = xtc_send(w->writer_pid, &kind, sizeof kind)) == XTC_E_AGAIN)
		(void)xtc_proc_sleep(10LL * 1000);   /* soft cap: never drop STOP */
	/* Wait for the writer to drain its batch and exit before a caller
	 * (wal_close) frees the log out from under it. */
	for (i = 0; i < 100000 &&
	     xtc_atomic_load_i32(&w->writer_alive, xtc_mo_acquire);
	     i++)
		if (xtc_proc_sleep(200LL * 1000) != XTC_OK) break;
	return rc;
}

void
wal_get_stats(wal_t *w, wal_stats_t *out)
{
	if (w == NULL || out == NULL)
		return;
	/* the counters are written under fl_mu (by the flush leader) */
	wal_lock(&w->fl_mu);
	out->commits = w->s_commits;
	out->batches = w->s_batches;
	out->max_batch_seen = w->s_maxbatch;
	out->failed = w->s_failed;
	wal_unlock(&w->fl_mu);
	out->bytes = xtc_atomic_load_u64(&w->s_bytes, xtc_mo_relaxed);
	out->durable_lsn = xtc_atomic_load_u64(&w->durable_lsn, xtc_mo_relaxed);
}
