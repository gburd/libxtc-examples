/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/wal.h
 *	A write-ahead log with a dedicated group-commit writer process.
 *
 *	The WAL writer is a single xtc_proc that exclusively owns the log
 *	file (durability is inherently serial -- one append-only writer,
 *	exactly the shape kaka gives a partition).  Committing fibers do
 *	NOT write the file; each sends its record to the writer and parks
 *	on the acknowledgement.
 *
 *	Group commit: the writer drains its mailbox, batching every
 *	commit that arrives within a short window (or until a batch cap),
 *	writes the whole batch with ONE write(2) and amortizes ONE
 *	fsync(2) across all of them, then acks every committer in the
 *	batch.  The file write and the fsync are offloaded via
 *	xtc_blocking_run so the loop keeps serving peers while the writer
 *	is parked on disk.  This is the canonical place a database trades
 *	one fsync per commit for one fsync per batch.
 *
 *	See the design notes (stage 1).
 */

#ifndef SQLXTC_WAL_H
#define SQLXTC_WAL_H

#include <stdint.h>
#include <stddef.h>

#include "xtc.h"
#include "xtc_loop.h"
#include "xtc_proc.h"

typedef struct wal wal_t;

#define WAL_HAVE_FAILSTOP 1   /* wal_failed(); commits fail-stop on I/O error */
#define WAL_HAVE_TAIL 1       /* wal_tail_t, wal_scan_ex, wal_get_tail */

/*
 * Where a log ends: the offset just past its last complete frame, the
 * offset of that frame (last_off == end when the log is empty) and the
 * highest LSN in the log.  wal_scan_ex fills one; wal_open (append) takes
 * one so it need not scan the whole log again.  valid is 1 only when the
 * scan reached the end of the log -- a torn tail and the zero-filled
 * preallocated region both count as the end; a callback that stopped the
 * scan early, a missing file or an error leave it 0.
 */
typedef struct wal_tail {
	int      valid;
	uint64_t end;
	uint64_t last_off;
	uint64_t max_lsn;
} wal_tail_t;

typedef struct wal_opts {
	const char *path;          /* log file */
	int64_t     window_ns;     /* group-commit gather window (e.g. 500us) */
	uint32_t    max_batch;     /* cap on records per fsync (e.g. 256) */
	int         append;        /* 1: preserve an existing log and append
	                            * (resume LSNs, drop a torn tail); 0:
	                            * truncate to a fresh empty log */
	const wal_tail_t *tail;    /* append only, optional: the end of THIS
	                            * file as a scan just found it.  Verified
	                            * (the frame at last_off checksums, ends at
	                            * end and carries max_lsn; no frame starts
	                            * at end), else the full scan runs.  NULL
	                            * or !valid: scan, as before.  Ignored by
	                            * a segmented log. */
	uint64_t    segment_bytes; /* 0: one file at path (compacted in place,
	                            * wal_checkpoint).  Else a segmented log:
	                            * path is a directory (created if missing)
	                            * of segment files wal-<seg>.log, and a
	                            * segment rolls before a frame would take
	                            * it past this size (a frame never spans
	                            * two; one larger than this gets a segment
	                            * of its own).  See "Segments" below.
	                            * An append open checks the segment
	                            * chain and refuses a damaged one
	                            * (XTC_E_IO, as wal_scan_segs). */
	uint64_t    check_from;    /* segmented append only: a WAL address;
	                            * the chain is checked from the segment
	                            * holding it, as wal_scan_segs(dir,
	                            * check_from) reads it.  The segments below
	                            * are kept (retention deletes them) but
	                            * not read: no replay from check_from
	                            * reads them, so their damage can hide no
	                            * commit.  0: from the oldest. */
	int         defer_upgrade; /* segmented append only: 1 leaves a
	                            * version 1 or 2 newest segment as it is,
	                            * and the caller must call wal_upgrade
	                            * before the first commit; 0 starts the
	                            * version 3 segment in wal_open
	                            * (wal_upgrade). */
} wal_opts_t;

typedef struct wal_stats {
	uint64_t commits;          /* records made durable */
	uint64_t batches;          /* fsync calls (commits/batches == group factor) */
	uint64_t bytes;            /* payload bytes logged */
	uint64_t max_batch_seen;   /* largest batch coalesced */
	uint64_t durable_lsn;      /* highest LSN on stable storage */
	uint64_t failed;           /* commits refused because a log write failed */
} wal_stats_t;

/* Create the log and its backing file (does not spawn the writer). */
int  wal_open(const wal_opts_t *opts, wal_t **out);
void wal_close(wal_t *w);

/* Spawn the group-commit writer process on `loop`.  Returns its pid in
 * *pid (also retrievable via wal_writer_pid). */
int  wal_writer_spawn(wal_t *w, xtc_loop_t *loop, xtc_pid_t *pid);
xtc_pid_t wal_writer_pid(const wal_t *w);

/*
 * Append `record` to the log and block until it is durable: a fiber
 * parks, a plain thread blocks.  Callable from a proc or off a loop.
 * Returns XTC_OK with the assigned durable LSN in *lsn, or an error.
 * Many callers calling concurrently coalesce into one fsync (group
 * commit); the copy into the log buffer runs in parallel.
 *
 * Fail-stop: if a log write or fdatasync fails (or is short), every
 * commit in that batch returns XTC_E_IO, durable_lsn does not advance,
 * and the log latches failed -- every later wal_commit/wal_commit_sync
 * returns XTC_E_IO without writing, until the log is reopened.  A commit
 * that got XTC_E_IO may or may not be on disk after a restart (its bytes
 * may have reached the file before the fsync failed); a commit that got
 * XTC_OK is durable.
 */
int  wal_commit(wal_t *w, const void *record, uint32_t len, uint64_t *lsn);

/* The same as wal_commit (kept as a name: the two paths used to differ). */
int  wal_commit_sync(wal_t *w, const void *record, uint32_t len, uint64_t *lsn);

/*
 * Replay: scan the log file at `path` in LSN order, invoking `cb` for
 * each complete record.  A torn trailing record (a partial write at
 * crash) is detected by a short read and ends the scan -- everything
 * before it is intact.  Reads the raw file, so it runs at startup
 * before any writer is spawned.  cb returns 0 to continue, non-zero to
 * stop.
 */
typedef int (*wal_replay_cb)(uint64_t lsn, const void *rec, uint32_t len,
    void *user);
int  wal_scan(const char *path, wal_replay_cb cb, void *user);
/* wal_scan that also reports where the log ended (tail may be NULL). */
int  wal_scan_ex(const char *path, wal_replay_cb cb, void *user,
         wal_tail_t *tail);

/*
 * Truncate the log to empty: discard all records and reset the append
 * offset (the LSN counter keeps advancing, so LSNs never repeat).
 * Safe ONLY when the data the log describes is already durable on the
 * data file (after bm_checkpoint) AND no commit is in flight -- a
 * checkpoint quiesces commits, truncates, then resumes.  Returns XTC_OK.
 */
int  wal_truncate(wal_t *w);

/* 1 once a log write/fsync has failed (the log is fail-stopped). */
int  wal_failed(const wal_t *w);

/* Fail-stop the log as a failed write does: every later commit is
 * refused and no compaction replaces the log (the engine calls it when a
 * page of the page file fails its checksum, so the base is not trusted
 * again and the next open rebuilds it from the log). */
void wal_fail_stop(wal_t *w);

/* CRC32C (Castagnoli), hardware-accelerated where the host has it: the
 * log's frame checksum, for the page checksum too.  crc = 0 starts a sum;
 * passing a returned value continues it over the next bytes. */
uint32_t wal_crc32c(uint32_t crc, const void *p, size_t n);

/* Bytes of complete records in the log (the append offset).  NB: for a
 * segmented log this is a log position (it keeps rising across rolls,
 * and restarts low at reopen), not a byte count of the files on disk. */
uint64_t wal_size(const wal_t *w);

/*
 * Where an open, quiesced log ends, in the form wal_scan_ex reports and
 * wal_opts_t.tail takes, so a clean shutdown can record it and the next
 * open need not scan.  XTC_OK with out->valid = 1 when nothing is in
 * flight (every reserved byte durable, no direct write, not failed) and
 * the handle knows where its last frame starts: after an append or a
 * compaction on it, an open of an empty log or an open with a verified
 * hint -- not after an open that scanned a non-empty log.  Otherwise
 * XTC_E_AGAIN with valid = 0.
 */
int  wal_get_tail(wal_t *w, wal_tail_t *out);

/* The highest LSN on stable storage (fsync'd).  Monotonic. */
uint64_t wal_durable_lsn(const wal_t *w);

/* The underlying WAL file descriptor.  Exposed for the DST crash tests,
 * which arm the sim write-back model on it (a crash loses bytes past the
 * last fsync) to verify durability is tied to fsync, not just to the
 * writer's self-reported LSN.  Returns -1 if the WAL is closed. */
int wal_fd(const wal_t *w);

/* Late writes of a killed process (wal.c, "Late writes").  Every fd
 * that writes a store file calls wal_hold_writes on it once opened.  An
 * open calls wal_wait_writes on a store file (wal_wait_seg_writes: on
 * each segment of a log directory) before reading it: XTC_OK once no
 * fd of a dead process can still write it (a missing file is XTC_OK),
 * XTC_E_TIMEDOUT if one still could after timeout_ns. */
void wal_hold_writes(int fd);
int  wal_wait_writes(const char *path, int64_t timeout_ns);
int  wal_wait_seg_writes(const char *dir, int64_t timeout_ns);

/* Ensure the log is durable through `lsn`: XTC_OK if it already is,
 * XTC_E_AGAIN if not yet (the buffer manager then defers writing a page
 * whose LSN is past the durable point -- the write-ahead rule). */
int  wal_flush_through(wal_t *w, uint64_t lsn);

/*
 * In-WAL checkpoint (log-compaction).  Atomically rewrites the log as a
 * fresh CHECKPOINT record (carrying `clock`) followed by whatever
 * `dump` emits -- the live database state as redo records.  This is the
 * checkpoint: it lives IN the log, not in a side file, and it bounds
 * the log because every record before it is superseded by the dump and
 * discarded.  Recovery replays the compacted log onto a fresh tree.
 *
 * The rewrite goes to `path`.compact, is fsync'd, atomically renamed
 * over `path`, and the handle is rebound to it (LSNs resume past the
 * dump).  Crash-atomic: a crash before the rename leaves the previous
 * (complete) log intact; after it, the compacted log.  Call ONLY when
 * commits are quiesced.  Returns XTC_OK or an error (log unchanged).
 *
 * `dump(emit, emit_ctx, user)` calls emit(emit_ctx, payload, len) once
 * per record of the compacted log, in the WAL payload format wal_scan
 * delivers, and returns XTC_OK once it has emitted ALL of them.  The
 * dump emits the leading checkpoint record itself; this layer does not
 * interpret the bytes.  A dump that returns an error (it was cut short)
 * is never swapped in: the temp file is removed, the log is unchanged
 * and that error is returned.  A NULL callback or a dump emitting zero
 * records is rejected with XTC_E_INVAL without replacing the log: an
 * empty file cannot preserve its LSN high-water mark across reopen.
 */
typedef void (*wal_emit_fn)(void *emit_ctx, const void *payload, uint32_t len);
int wal_checkpoint(wal_t *w, const char *path,
    int (*dump)(wal_emit_fn emit, void *emit_ctx, void *user), void *user);


/*
 * Segments (wal_opts_t.segment_bytes != 0).  The log is a sequence of
 * files <dir>/wal-<seg>.log, seg counting up from 1 and never reused.
 * The frame format, the LSNs (still a frame counter across segments),
 * group commit and fail-stop are those of the one-file log.  A WAL
 * address names a frame's body in a segment:
 *
 *     wa = seg (32 bits) | byte offset in the segment (32 bits)
 *
 * so wa 0 is "none", and wa order is log order.  wa is the file offset
 * of the record's body; a sub-record at byte k of the body is ordered by
 * wa + k, but a body longer than 499 bytes is not contiguous in the file
 * (WAL_SEG_BODY_AT below), so read it through a scan, not at wa + k.  The
 * first WAL_SEG_HDR bytes of a segment are its header (the segment
 * number, the first LSN it issues and its log position, under a CRC32C),
 * durable before the segment takes a frame, so the first frame's body
 * is at offset WAL_SEG_HDR + WAL_SEG_BODY_AT and the LSN keeps rising
 * even when retention has deleted every segment that held a frame.
 *
 * Retention: wal_set_release(w, wa) says every frame below wa is no
 * longer needed (the caller owns the rule: STORAGE_DESIGN 6.4); after a
 * segment roll, every segment whose number is below WAL_WA_SEG(wa) is
 * unlinked, oldest first, never the current one: by wal_roll before it
 * returns, and after a roll a commit made in the background, with the
 * next segment, which is created ahead of its roll (by the writer proc
 * when it runs).  The boundary only rises.  wal_checkpoint and wal_truncate refuse
 * a segmented log (XTC_E_INVAL): it is bounded by deletion instead.
 *
 * Limits: 2^32 - 1 segments of 64 MiB is 256 EiB of log, far beyond any
 * store's life.  The 32-bit offset caps segment_bytes at
 * WAL_SEG_BYTES_MAX (wal_open refuses more, XTC_E_INVAL), and a record
 * whose body would run past offset 2^32 - 1 is refused (XTC_E_INVAL),
 * so every sub-record address wa + k stays inside its segment's field.
 */
#define WAL_SEG_HDR     4096u
#define WAL_WA_SEG_BITS 32
#define WAL_WA_OFF_BITS 32
#define WAL_WA_MAX_SEG  0xFFFFFFFFu
#define WAL_WA_OFF_MASK ((1ull << WAL_WA_OFF_BITS) - 1u)
#define WAL_WA(seg, off) \
	(((uint64_t)(seg) << WAL_WA_OFF_BITS) | \
	 ((uint64_t)(off) & WAL_WA_OFF_MASK))
#define WAL_WA_SEG(wa)   ((uint32_t)((wa) >> WAL_WA_OFF_BITS))
#define WAL_WA_OFF(wa)   ((wa) & WAL_WA_OFF_MASK)
/* The largest segment_bytes: rounded up to the 4 KiB direct-I/O block,
 * a segment's every offset still fits the offset field. */
#define WAL_SEG_BYTES_MAX (WAL_WA_OFF_MASK + 1u - 4096u)

/*
 * A segment's frame (header version 2 or 3; wal.c, WAL_STAMP): a stamp
 * byte at every 512th byte of the frame from its first (0xA5; in version
 * 3 the first may be 0x5A, which marks the first frame of a flush that
 * started once everything before it was durable), and between them the
 * LSN (8), the body length (4), the body and the checksum (8).  So the
 * length is the u32 at byte WAL_SEG_LEN_AT of the frame, and the body
 * starts at WAL_SEG_BODY_AT, where its WAL address points.  A body of up
 * to 499 bytes is contiguous from there; a longer one has a stamp every
 * 511 bytes.  For tools and tests that walk a segment by hand.
 */
#define WAL_SEG_LEN_AT  9u
#define WAL_SEG_BODY_AT 13u
static inline uint64_t
wal_seg_frame_bytes(uint32_t len)
{
	uint64_t p = 20u + (uint64_t)len;

	return p + (p + 510u) / 511u;
}

/* wal_commit that also returns the WAL address of the record's body in
 * *wa (0 for a one-file log).  The address is assigned with the LSN. */
int  wal_commit_wa(wal_t *w, const void *record, uint32_t len, uint64_t *lsn,
         uint64_t *wa);

/*
 * The WAL end as an address: the start of the frame the next reservation
 * would get in the current segment (0 for a one-file log).  Every frame
 * reserved later has a body address above it, wherever it lands (a
 * roll only moves it up).  A commit reads it when it enters the
 * caller's in-flight registry, before its wal_commit_wa, and the flush
 * boundary is the minimum of those values and this one, read under the
 * registry's lock (kd_flush_boundary).
 */
uint64_t wal_end_wa(wal_t *w);

/* Raise the retention boundary (see above).  A lower wa is ignored. */
void wal_set_release(wal_t *w, uint64_t wa);

/* The oldest and the current segment numbers (both 0 for a one-file
 * log).  Segments in [*lo, *cur] are on disk. */
void wal_seg_range(wal_t *w, uint32_t *lo, uint32_t *cur);

/* Make the next commit start a new segment (it rolls, and deletes what
 * the boundary allows, first).  For tests and a clean close that wants
 * the retention applied; XTC_E_INVAL on a one-file log. */
int  wal_roll(wal_t *w);

/* When the newest segment is a version 1 or 2 one (an older build),
 * start a version 3 segment, since this build writes only version 3
 * frames: XTC_OK, or the roll's error.  XTC_OK and nothing done for a
 * version 3 log or a one-file log.  wal_open does it unless
 * wal_opts_t.defer_upgrade asked it not to; a caller that defers does it
 * once nothing below it can still refuse the open, so a crash in the
 * roll cannot leave behind a log its own records disagree with (sqlxtc's
 * clean-close tail, written before the roll, names the old end). */
int  wal_upgrade(wal_t *w);

/*
 * Replay a segmented log in <dir> from the segment holding from_wa (0:
 * the oldest on disk) through the last, calling cb with every complete
 * frame and the WAL address of its body.  The chain must be whole:
 * consecutive segments, each with an intact header that names it, LSNs
 * without a gap, and every segment but the newest complete to its end.
 * Only the newest may end in a torn frame (the end of the log).
 * XTC_E_NOTFOUND if from_wa's segment is gone (below the oldest on disk:
 * deleted by retention; past the newest: the newest segments are lost);
 * XTC_E_IO, naming the segment on stderr, if the chain breaks before
 * the newest segment's end (a missing or damaged older segment: the
 * open refuses such a log too, so no commit is acknowledged past a
 * point recovery cannot read); XTC_OK otherwise.  cb returns non-zero
 * to stop.  Reads the files directly: run it before the log is opened
 * for append.
 */
typedef int (*wal_replay_wa_cb)(uint64_t lsn, uint64_t wa, const void *rec,
    uint32_t len, void *user);
int  wal_scan_segs(const char *dir, uint64_t from_wa, wal_replay_wa_cb cb,
         void *user);
/* wal_scan_segs that also sets *end_wa to the address where the next
 * frame would go (what wal_end_wa says after an append open of the same
 * log), on XTC_OK when the walk reached the end; else 0.  0 also for a
 * log with no segment. */
int  wal_scan_segs_end(const char *dir, uint64_t from_wa, wal_replay_wa_cb cb,
         void *user, uint64_t *end_wa);

/* The lowest and highest segment numbers of the segmented log in `dir`
 * (both 0 if it holds none, or does not exist).  Only lists the
 * directory: no segment is opened or checked. */
void wal_seg_list_dir(const char *dir, uint32_t *lo, uint32_t *hi);

/* fsync the directory holding `path` (its parent), so a rename into it,
 * or a file or directory created in it, is durable.  0, or -1 with errno
 * set when the directory cannot be opened or its fsync fails (logged at
 * WARN with the directory).  On -1 the name may be lost to a crash: a
 * caller that is about to log into it, or to depend on it, must fail. */
int  wal_sync_dir(const char *path);

/* Ask the writer to flush any pending batch and exit.  Call once all
 * committers are done so the loop can drain. */
int  wal_writer_stop(wal_t *w);

void wal_get_stats(wal_t *w, wal_stats_t *out);

#endif /* SQLXTC_WAL_H */
