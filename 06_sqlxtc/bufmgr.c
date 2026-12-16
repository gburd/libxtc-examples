/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/bufmgr.c
 *	LeanStore-style buffer manager.  See bufmgr.h.
 *
 *	The Swip in a parent encodes the eviction state; the frame state
 *	tracks it in parallel.  Transitions are serialized by a CAS on
 *	the parent Swip word -- whoever wins the CAS owns the transition,
 *	the loser retries.  A pin count protects a frame from eviction
 *	while a worker holds it.  No thread-blocking lock is held across
 *	the offloaded page I/O, so a parked page-provider never wedges
 *	the loop.
 */

#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE   /* expose fcntl(F_NOCACHE) for direct I/O */
#endif

#include "bufmgr.h"
#include "xs_ctr.h"

#include "xtc_aio.h"
#include "xtc_blocking.h"   /* xtc_blocking_run: page-file growth off the loop */
#include "xtc_stats.h"
#include "xtc_sim.h"        /* xtc_sim_is_active: the eviction seed */
#include "xtc_sync.h"
#include "xtc_dio_sched.h"
#include "xtc_mem.h"        /* xtc_mem_map: the frames' placement */
#include "sx_dst.h"       /* DST planted bugs (no-op in prod) */
#include <stdlib.h>
#include <fcntl.h>

#include <pthread.h>
#include <stddef.h>
#include "xtc_atomic.h"
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/file.h>   /* flock: the page file's late writes */

/* ---- frame states ---- */
enum { BM_FREE = 0, BM_HOT, BM_COOL, BM_LOADED, BM_WRITING };

/* Stage 5 sharing-degree classes (design 7.4).  0 == TRANSIENT so a
 * zeroed frame reads as "scan/unclassified" until the classifier tags
 * it.  Only meaningful when built -DBM_CLASSIFY. */
enum { BM_CLS_TRANSIENT = 0, BM_CLS_COLD, BM_CLS_LOCAL_HOT, BM_CLS_SHARED_HOT };

#ifdef BM_CLASSIFY
/*
 * Sharing-degree classifier (design Planes 1-2, sections 6-7),
 * productionised from numa_claim_probe.  Per-carrier-cpu sketches
 * (doorkeeper Bloom + decayed count-min) fed by the access hook in
 * bm_fix_pid -- core-private writes only (Invariant 1).  Aggregated per
 * NUMA domain on the provider tick; classify() then tags each resident
 * frame's cls_cache.  All heap state hangs off struct bm so multiple
 * pools are independent.
 */
#include <sched.h>
#define BM_CLS_WAYS      4
#define BM_CLS_LOG_SLOTS 15
#define BM_CLS_SLOTS     (1u << BM_CLS_LOG_SLOTS)
#define BM_CLS_GENS      4          /* decay ring */
#define BM_CLS_DK_BITS   17
#define BM_CLS_DK_WORDS  (1u << (BM_CLS_DK_BITS - 6))
#define BM_CLS_MAXCORES  512
#define BM_CLS_MAXDOM    8          /* coherence domains tracked */
/* classification thresholds (design section 13) */
#define BM_CLS_SHARE_MIN_FREQ   4   /* per-domain estimate to count a domain */
#define BM_CLS_SHARED_DEG_MIN   2   /* domains touching => SHARED_HOT */
#define BM_CLS_SHARED_FREQ_MIN  64
#define BM_CLS_LOCAL_FREQ_MIN   8

typedef struct {
	uint8_t  cm[BM_CLS_GENS][BM_CLS_SLOTS];  /* 8-bit count-min per gen */
	uint64_t dk[BM_CLS_DK_WORDS];            /* doorkeeper Bloom (cur gen) */
	uint32_t cur_gen;
	uint64_t last_tick;
} bm_cls_sketch_t;
#endif /* BM_CLASSIFY */

/* Cache line for the descriptor split (Invariant 2).  64 on x86-64 /
 * aarch64; harmless if a target's real line differs (only affects
 * padding, never correctness). */
#ifndef BM_CACHELINE
#define BM_CACHELINE 64
#endif

struct bm_frame {
	/*
	 * CACHE-LINE SPLIT (numa-buffer-pool-design.md section 5, Invariant
	 * 2: no line holds both read-mostly and write-mostly fields).  The
	 * read fast path (ht_lookup_pin_fast + the OLC descent) reads pid /
	 * hnext / page / version on EVERY fix of a resident page; the
	 * evictor / writers write state / pin / dirty / ref rarely.  Keeping
	 * them on separate lines means a reader holding line 0 in S state is
	 * not invalidated by an evictor writing line 1 -- the false sharing
	 * that would otherwise bounce the hottest pages' cache line on every
	 * state write.  Independent of the epoch work; a pure layout win.
	 */

	/* ---- LINE 0: READ-MOSTLY (the fix fast path) ----
	 * pid and hnext are _Atomic so a HIT re-pin of an already-resident
	 * frame can walk the bucket chain lock-free (see ht_lookup_pin_fast):
	 * the writer side (insert on a miss, remove on evict/drop) still
	 * holds the bucket's stripe mutex while it mutates the chain, but
	 * publishes with a release store; a lock-free reader loads with
	 * acquire and re-validates pid after pinning (the same
	 * pin-then-recheck discipline the OLC content-version seqlock below
	 * uses for page bytes).  Frames are never freed -- only recycled in
	 * place across the fixed-size pool -- so a lock-free reader mid-walk
	 * can safely dereference a frame that was just unlinked; it can only
	 * ever observe a STALE pid there (caught by the recheck), never
	 * invalid memory. */
	bm_pid_t pid;
	struct bm_frame *hnext;       /* page-table hash chain */
	void             *page;       /* page_size bytes (into the pool) */
	xtc_arwlock_t    *latch;      /* content latch (fiber-yielding) */
	uint64_t version; /* OLC seqlock: EVEN when stable, ODD while
	                   * an exclusive holder is mutating the page.
	                   * An optimistic reader samples it before and
	                   * after reading the page and retries if it
	                   * changed or is odd -- so a lockless read
	                   * never observes a torn mid-write page and
	                   * takes no shared-latch write of its own. */
	struct bm_frame  *next_free;  /* free-list link; touched only when FREE */

	/* ---- LINE 1: WRITE-MOSTLY (evictor / writers) ----
	 * _Alignas(BM_CACHELINE) forces this field onto a fresh cache line,
	 * so the compiler pads line 0 automatically -- no fragile manual
	 * pad arithmetic, and the write-mostly group can never share a line
	 * with the read-mostly group regardless of field sizes. */
	_Alignas(BM_CACHELINE) uint8_t state;
	int pin;            /* >0: a worker holds it; do not evict */
	int io_busy;        /* a write is in flight */
	int dirty;          /* page modified since last write */
	int doomed;         /* reclaimed (bm_free_pid) while pinned: the
	                     * page is unlinked and removed from the
	                     * table, but a worker still holds a pin from
	                     * a read it began before the unlink.  The
	                     * frame cannot be reclaimed under the pin
	                     * (the worker reads valid pre-merge bytes);
	                     * the LAST unpin completes the drop, freeing
	                     * the frame to the pool.  This deferred,
	                     * pin-safe drop is the reclamation interlock:
	                     * a frame is never torn out from under a
	                     * live pin, and no bucket lock is held across
	                     * a blocking wait for the pin to drain. */
	int ref;            /* CLOCK second-chance: set on access,
	                     * cleared by the eviction sweep -- a
	                     * recently used COOL page survives one
	                     * sweep, so a hot page is not evicted
	                     * out from under a fixer about to
	                     * re-pin it (anti-thrash). */
	uint64_t dirty_seq; /* order it was dirtied (recLSN proxy) */
	uint64_t rec_lsn;   /* WAL LSN that first dirtied it since clean
	                     * (the ARIES recLSN; log truncation horizon) */
	uint8_t cls_cache;  /* stage 5: cached sharing-degree class
	                     * (BM_CLS_*), refreshed on the classify
	                     * tick; advisory input to sample_score.
	                     * On the write-mostly line (rare write,
	                     * batched) -- Invariant 2 safe. */
	char              _pad1[1];   /* keep the write-mostly group padded out;
	                               * the _Alignas on `state` gives the struct
	                               * BM_CACHELINE alignment, so sizeof rounds up
	                               * to a multiple of the line automatically */
};

/* Invariant 2 (numa-buffer-pool-design.md section 5): the write-mostly
 * group must start on a DIFFERENT cache line from the read-mostly group,
 * so an evictor writing state/pin/dirty does not invalidate the line a
 * reader holds for pid/version.  If a field is moved across the split,
 * these fire at compile time. */
_Static_assert(offsetof(struct bm_frame, state) == BM_CACHELINE,
    "bm_frame write-mostly fields must begin on cache line 1");
_Static_assert(offsetof(struct bm_frame, version) < BM_CACHELINE,
    "bm_frame read-mostly version must stay on cache line 0");

/*
 * Page-table lock striping: instead of one global mutex over all hash
 * buckets, an array of cache-line-isolated stripe locks, each guarding
 * the buckets b with (b & (BM_HT_STRIPES-1)) == stripe.  Every table
 * operation touches exactly one bucket, so it locks exactly one stripe;
 * fixes of unrelated pages then proceed in parallel.  The 128-byte
 * union keeps adjacent stripes off the same cache line (no false
 * sharing) regardless of array base alignment.
 *
 * These stripe latches -- and the free-list, page-id, prefetch-ring,
 * and double-write locks below -- are raw pthread mutexes by design,
 * NOT xtc_amutex.  The reason a pool lock would need to park is if it
 * were held across an xtc_aio page-in; this code is audited to release
 * every one of these locks BEFORE any I/O (a miss loads into a free
 * frame and only then re-takes the stripe to publish; the double-write
 * lock only hands out a ring slot and is dropped before the writes).
 * The page-CONTENT latch -- the one thing held across a page-in -- is
 * already an xtc_arwlock.  Since these locks never span a park, a
 * parking amutex would only add ownership-tracking overhead to the
 * hottest path in the engine (measured: ~18ns/fix with pthread vs
 * ~22ns with amutex, a 24% regression) for no loop-safety gain.
 */
#define BM_HT_STRIPES 256u
#define BM_POOL_MAXREG 8u   /* nodes an interleaved pool spreads over */
typedef union {
	struct {
		pthread_mutex_t m;
		uint64_t generation;     /* mapping changes, protected by m */
	};
	char pad[128];
} bm_htlock_t;

struct bm {
	int               fd;
	uint32_t          page_size;
	int               direct;             /* XTC_FS_DIRECT on fd */
	int               adaptive_writeback; /* GA-tuned trickler pacing */
	uint32_t          n_frames;
	uint32_t          cool_target; /* keep this many frames free+cool */
	int               scan_resist; /* probation + COOL-first eviction */
#ifdef BM_CLASSIFY
	/* Stage 5 classifier state (all lazily allocated).  sketch[cpu] is
	 * core-private on the fast path; agg[dom] is the per-domain merged
	 * count-min the classify tick reads. */
	bm_cls_sketch_t  *cls_sketch[BM_CLS_MAXCORES];
	uint32_t         *cls_agg[BM_CLS_MAXDOM];   /* [BM_CLS_SLOTS] each */
	int               cls_ncores;
	int               cls_ndom;
	uint8_t           cls_core_dom[BM_CLS_MAXCORES];
	uint64_t cls_gen_tick;
#endif
	bm_frame_t       *frames;
	unsigned char    *pool;        /* n_frames * page_size, aligned */
	/* With bm_opts_t.numa set, the frames' memory is pool_n regions
	 * from xtc_mem_map instead (pool is NULL): pool_reg[r] holds
	 * pool_len[r] bytes on node r (BM_NUMA_INTERLEAVE) or on the
	 * creating thread's node (BM_NUMA_LOCAL, one region). */
	int               pool_n;
	unsigned char    *pool_reg[BM_POOL_MAXREG];
	size_t            pool_len[BM_POOL_MAXREG];

	pthread_mutex_t   free_mu;
	bm_frame_t       *free_head;
	uint32_t free_n;

	pthread_mutex_t   pid_mu;
	bm_pid_t          next_pid;

	/* Page-id freelist: page ids reclaimed by bm_free_pid (e.g. the
	 * B-tree freeing a merged-away node), reissued by bm_alloc_pid
	 * before the file is grown.  An in-memory stack guarded by pid_mu
	 * -- the same lock that hands out next_pid -- so allocation pops a
	 * freed pid or bumps next_pid under one lock and a pid is never
	 * issued twice.  A clean close saves it in the store (fl_save) and
	 * a reopen reloads it (freelist_load); a crash leaks the freed pages
	 * (the file does not shrink) but never double-allocates one, which
	 * is the only unsafe outcome. */
	bm_pid_t         *free_pids;     /* stack of reclaimed page ids */
	uint32_t          free_pids_n;   /* live entries */
	uint32_t          free_pids_cap; /* allocated slots */
	/* Quarantine delays reuse until a later SMO pass and until all old
	 * pinned/writeback owners finish. This is not a grace period for
	 * arbitrary parked descents: the retired set below blocks stale
	 * loads even after these pids move to the reusable stack. */
	bm_pid_t         *quar_pids;
	uint32_t          quar_pids_n;
	uint32_t          quar_pids_cap;
	/* Retired-pid membership (the reclamation interlock). A freed pid
	 * stays here while quarantined AND reusable, until its initialized
	 * replacement is published. bm_fix_pid must not reload the dead
	 * disk image in that interval; it returns XTC_E_AGAIN so the stale
	 * descent retries from the root. Open-addressing/linear probing,
	 * guarded by pid_mu. Individual removal rehashes the probe cluster
	 * rather than leaving tombstones. */
	bm_pid_t         *quar_set;      /* open-addressing slots; 0 == empty */
	uint32_t          quar_set_cap;  /* power of two */
	uint32_t          quar_set_n;    /* live members */
	uint64_t s_freed;                /* total pages put on the freelist */
	uint64_t s_reissued; /* allocations served from the freelist */

	uint64_t pending_pid_drops; /* active drop + deferred frame owners */
	uint32_t clock;             /* round-robin victim cursor */
	uint64_t evict_rng;         /* sampled-eviction PRNG state (stage 2) */

	/* Sweep bound (bm_opts_t.claim_threshold; 0 = unbounded) and the
	 * eviction-cost instruments.  The per-call advance count is a LOCAL
	 * in evict_one, so the common path adds no shared write beyond these
	 * end-of-call stat updates. */
	uint32_t          claim_threshold;
	uint64_t s_allocs;   /* evict_one calls that reclaimed */
	uint64_t s_advances; /* frames visited by those calls */
	uint64_t s_adv_max;  /* worst single call */
	uint64_t s_forced;   /* reclaims taken by the bound */

	/* page table (pid mode): pid -> resident frame */
	bm_htlock_t      *ht_locks;    /* BM_HT_STRIPES striped bucket locks;
	                                * still taken for INSERT/REMOVE (the
	                                * chain-structure mutation), but no
	                                * longer for a HIT re-pin -- see
	                                * ht_lookup_pin_fast. */
	bm_frame_t **buckets;          /* bucket HEADS: atomic so a lock-free
	                                * reader's chain walk sees a
	                                * consistent, in-order-published
	                                * list (release-published by
	                                * insert, acquire-read by the
	                                * fast-path walk). */
	uint32_t          nbucket;

	/* page-provider */
	int pp_running;
	int pp_alive; /* proc is live; cleared on its exit */
	xtc_pid_t         pp_pid;

	/* trickler: paced, ordered dirty-page writeback */
	int tr_running;
	int tr_alive; /* proc is live; cleared on its exit */
	xtc_pid_t         tr_pid;
	uint64_t dirty_clock;     /* stamps dirty_seq on clean->dirty */
	uint64_t s_trickled;      /* pages written by the trickler */
	uint64_t s_tr_writes;     /* trickler pwrite calls (coalescing) */
	uint64_t s_evict_flush;   /* dirty pages flushed on the foreground
	                           * eviction path (no clean victim) */
	uint32_t s_dirty_backlog; /* dirty frames seen by the last
	                           * trickler pass (backlog gauge) */
	uint64_t s_tr_passes;     /* trickler passes (total) */
	uint64_t s_tr_visited;    /* frames the trickler visited (total) */
	uint64_t s_tr_adaptive;   /* trickler passes that ran the tuner */

	/* prefetch ring: read-ahead requests, drained by the provider so a
	 * scanning fiber never blocks on a prefetch (best-effort). */
	pthread_mutex_t   pf_mu;
	bm_pid_t          pf_ring[256];
	uint32_t          pf_head, pf_tail;
	uint64_t s_prefetched;

	/* stats.  s_hits is bumped by every fix of a resident page (every
	 * level of every descent, every thread): one shared atomic there was
	 * 20-28% of all samples at 8 readers, so it is striped (xs_ctr.h).
	 * The others count misses / evictions / flushes: rare, plain. */
	xs_ctr_t          s_hits;
	uint64_t s_rescues, s_loads, s_cooled, s_flushed, s_evicted;
	uint64_t resident;

	/* double-write buffer (torn-page protection); dw_fd < 0 == disabled */
	int               dw_fd;
	int               dw_off;        /* bm_set_double_write(bm, 0) */
	pthread_mutex_t   dw_mu;
	uint32_t          dw_slots;      /* ring size in slots */
	uint32_t          dw_next;       /* next slot to claim (round-robin) */
	uint64_t dw_seq;                 /* monotonic write sequence */
	uint64_t s_dw_repaired; /* pages restored from the DW on reopen */
	uint64_t s_dw_writes;   /* page images written to the DW ring */
	uint64_t s_io_errors;   /* failed page / double-write writes */

	/* ARIES page LSN (active when lsn_off >= 0). */
	int               lsn_off;       /* byte offset of the page LSN, or -1 */
	uint64_t cur_lsn; /* LSN stamped on the next clean->dirty edge */
	int             (*wal_flush)(void *ctx, uint64_t lsn);  /* write-ahead hook */
	void             *wal_ctx;

	/* Cold: freed page ids saved at the last clean close and reloaded by
	 * a trusted reopen (bm_write_super_clean / freelist_load): how many
	 * came back, and how many chain pages held the list.  At the END of
	 * the struct on purpose: inserted after pending_pid_drops they moved
	 * every hot field below by 8 bytes, and the ledger's read shapes at
	 * 32 connections fell 25-38% (balance 3.7M -> 2.4M lookups/s). */
	uint64_t          s_fl_loaded;
	uint32_t          s_fl_pages;

	/* Cold: page checksums (bm_opts.cksum_off; -1 = off). */
	int               cksum_off;
	uint32_t        (*cksum)(uint32_t crc, const void *p, size_t n);
	void            (*cksum_hook)(void *ctx, bm_pid_t pid);
	void             *cksum_ctx;
	/* Cold: page write-back failures (bm_set_write_fail_hook).  wfail
	 * is set by the first failed write and never cleared: from then on
	 * a dirty frame is not written back again, so it is never evicted,
	 * and an allocation that finds no clean victim fails rather than
	 * waits (get_free_frame). */
	void            (*wfail_hook)(void *ctx, bm_pid_t pid);
	void             *wfail_ctx;
	int               wfail;
	uint64_t s_cksum_bad;   /* loads refused by the checksum */
	uint64_t cksum_bad_pid; /* the last page refused */

	/* Cold: page-file preallocation (pf_extend).  Bytes. */
	uint64_t wr_end;  /* end of the highest page written */
	uint64_t pre_end; /* the file covers [0, pre_end) */
	int pre_busy;     /* a fiber is growing the file */
	int pre_on;       /* 0: growth failed once, stop trying */

	/* Cold: extra files (bm_file_attach).  xfd[file] holds fd + 1 (0:
	 * not attached), allocated on the first attach; xf_mu serializes
	 * attach and detach.  Their frames are read-only: never dirtied, so
	 * never double-written or written back.  ro_dirty counts refused
	 * attempts to dirty one (a caller bug). */
	int32_t          *xfd;
	pthread_mutex_t   xf_mu;
	uint64_t          ro_dirty;
};

/* The hash bucket of a page id.  A file-0 id hashes as it always has
 * (the page number); another file's pages are spread by a multiple of
 * the file number, or the same page of every run would share a chain. */
static inline uint32_t
bm_bucket(const bm_t *bm, bm_pid_t pid)
{
	uint64_t h = BM_PID_PAGE(pid) +
	    (uint64_t)BM_PID_FILE(pid) * 0x9E3779B1u;
	return (uint32_t)(h & (bm->nbucket - 1u));
}

/* The descriptor of page id pid's file, or -1 if it is not attached. */
static int
bm_file_fd(const bm_t *bm, bm_pid_t pid)
{
	uint16_t file = BM_PID_FILE(pid);
	int32_t *x;

	if (file == 0)
		return bm->fd;
	x = xtc_atomic_load_ptr(&bm->xfd, xtc_mo_acquire);
	if (x == NULL)
		return -1;
	return xtc_atomic_load_i32(&x[file], xtc_mo_acquire) - 1;
}

/* ---- page-file preallocation ----
 *
 * A buffered io_uring write that moves the end of file runs on an io-wq
 * worker, not inline: the filesystem takes the inode lock to update the
 * size (measured with plain liburing, Linux 6.12, XFS: 40,000 4 KiB
 * writes, each past the end, punted 2,440 times; the same writes into a
 * file grown ahead of them 75).  A page file grown one page per
 * write-back punted most write-backs (the uring gate's crash_oracle and
 * sqlxtc_iosoak).  So the file is grown ahead and a write-back lands
 * inside it.  The step is an eighth of the file, between 1 and 8 MiB:
 * a large store grows 8 MiB at a time, a small one never carries more
 * than an eighth of itself (or 1 MiB) past its pages.
 *
 * fallocate(mode 0): allocated but unwritten blocks and the new size, no
 * data written, and it never shrinks the file, so a writer racing past
 * the grower is safe.  Not real zeros as the WAL does (wal_prealloc):
 * the WAL measured the unwritten-extent conversion on every COMMIT's
 * fdatasync; the page file is only synced at a checkpoint or close.
 * Not FALLOC_FL_KEEP_SIZE: the write still moves the size, and punts.
 * Not ftruncate: it can shrink a file a concurrent writer just grew.
 * Elsewhere (no fallocate) the file grows as it is written, as before.
 *
 * A clean close (bm_destroy) trims the unused tail, so a closed store
 * is the size of its pages and a reopen resumes allocation at the true
 * end.  A crash leaves the tail (at most one step past the pages): the
 * reopen issues ids past it, so none is issued twice.
 */
#define BM_PRE_MIN (1ull << 20)
#define BM_PRE_MAX (8ull << 20)

static uint64_t
pf_step(uint64_t end)
{
	uint64_t s = (end / 8u) & ~(BM_PRE_MIN - 1u);   /* whole MiB */
	return s < BM_PRE_MIN ? BM_PRE_MIN : s > BM_PRE_MAX ? BM_PRE_MAX : s;
}

/* Grow the file to the next step boundary past `end`.  One grower at a
 * time; a writer that finds one running writes on (and extends the file
 * itself, as before).  xtc_aio_fallocate parks the fiber while the
 * blocking pool allocates (inline off a loop and under the simulator). */
static void
pf_grow(bm_t *bm, uint64_t end)
{
	uint64_t pre, step, len;
	int expect = 0;

	if (!xtc_atomic_load_i32(&bm->pre_on, xtc_mo_relaxed) ||
	    !xtc_atomic_cas_i32(&bm->pre_busy, &expect, 1, xtc_mo_seq_cst,
	        xtc_mo_seq_cst))
		return;
	pre = xtc_atomic_load_u64(&bm->pre_end, xtc_mo_acquire);
	if (end > pre) {
		step = pf_step(end);
		len = (end / step + 1u) * step - pre;
		if (xtc_aio_fallocate(bm->fd, (int64_t)pre, (int64_t)len, 0) ==
		    0)
			xtc_atomic_store_u64(&bm->pre_end, pre + len,
			    xtc_mo_release);
		else      /* unsupported, or no space: grow as written */
			xtc_atomic_store_i32(&bm->pre_on, 0, xtc_mo_relaxed);
	}
	xtc_atomic_store_i32(&bm->pre_busy, 0, xtc_mo_release);
}

/* Before a write of the page file ending at byte `end`. */
static void
pf_extend(bm_t *bm, uint64_t end)
{
	uint64_t w = xtc_atomic_load_u64(&bm->wr_end, xtc_mo_relaxed);
	while (end > w &&
	    !xtc_atomic_cas_weak_u64(&bm->wr_end, &w, end, xtc_mo_relaxed,
	        xtc_mo_relaxed))
		;
	if (end > xtc_atomic_load_u64(&bm->pre_end, xtc_mo_acquire))
		pf_grow(bm, end);
}

/* bm_destroy: drop the preallocated tail no page was written to. */
static void
pf_trim(bm_t *bm)
{
	uint64_t keep = xtc_atomic_load_u64(&bm->wr_end, xtc_mo_relaxed);
	off_t end;
	if (xtc_atomic_load_u64(&bm->pre_end, xtc_mo_relaxed) <= keep)
		return;                   /* nothing preallocated past the pages */
	end = lseek(bm->fd, 0, SEEK_END);
	if (end <= 0 || (uint64_t)end <= keep)
		return;
	/* Retry an interrupted call.  Any other failure keeps the tail: the
	 * file is then larger than its pages, and a reopen resumes page-id
	 * allocation past the tail (bm_create), as after a crash. */
	while (ftruncate(bm->fd, (off_t)keep) != 0 && errno == EINTR)
		;
}

/* ---- page I/O via libxtc async file ops (xtc_aio): native io_uring
 * completion where available, a blocking-pool offload elsewhere.  The
 * loop is never blocked: the fiber parks until the op completes. ---- */
static int
do_io(bm_t *bm, void *buf, bm_pid_t pid, int write)
{
	off_t off = (off_t)BM_PID_PAGE(pid) * (off_t)bm->page_size;
	int fd = bm_file_fd(bm, pid);
	size_t n = 0;
	if (fd < 0)
		return -1;
	if (write) {
		/* Only the page file is grown ahead (pf_extend). */
		if (BM_PID_FILE(pid) == 0)
			pf_extend(bm, (uint64_t)off + bm->page_size);
		return xtc_aio_pwrite(fd, buf, bm->page_size, off, &n) ==
		    XTC_OK && n == bm->page_size ? 0 : -1;
	}
	if (xtc_aio_pread(fd, buf, bm->page_size, off, &n) != XTC_OK)
		return -1;
	if (n < bm->page_size)                 /* short read: zero-fill the tail */
		memset((char *)buf + n, 0, bm->page_size - n);
	return 0;
}

/* Page 0's checksum slot: the 8 bytes before the freelist trailer at
 * the end of the superblock page (BM_FL_TRAILER, 32).  A page checksum
 * needs a page that holds the superblock, the slot and the trailer. */
#define BM_SUPER_CK_TAIL 40u       /* slot + trailer, from the page end */
#define BM_SUPER_CK_MIN  256u

/* ---- page checksums (bm_opts.cksum_off) ----
 *
 * The 8-byte slot at `off` holds [crc32c:4][pid:4], little-endian.  The
 * CRC covers the whole page with its own 4 bytes taken as zero, so the
 * pid word is covered too: a page written at another page's offset (a
 * misdirected write) fails, as do a bad byte and a torn write.  Data
 * pages keep the slot at cksum_off; page 0 at the end of the superblock
 * page, before the freelist trailer (BM_SUPER_CK_TAIL).  A page of a
 * file other than 0 starts the sum from its file number (two
 * little-endian bytes), so a run page read from another run at the same
 * offset fails too; a file-0 page starts from 0, as it always has. */
static void
ck_put32(uint8_t *p, uint32_t v)
{
	p[0] = (uint8_t)v; p[1] = (uint8_t)(v >> 8);
	p[2] = (uint8_t)(v >> 16); p[3] = (uint8_t)(v >> 24);
}

static uint32_t
ck_get32(const uint8_t *p)
{
	return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 |
	    (uint32_t)p[3] << 24;
}

static uint32_t
ck_sum(const bm_t *bm, const uint8_t *pg, bm_pid_t pid, uint32_t off)
{
	static const uint8_t zero4[4];
	uint16_t file = BM_PID_FILE(pid);
	uint8_t fb[2];
	uint32_t c = 0;

	if (file != 0) {
		fb[0] = (uint8_t)file;
		fb[1] = (uint8_t)(file >> 8);
		c = bm->cksum(0, fb, 2);
	}
	c = bm->cksum(c, pg, off);

	c = bm->cksum(c, zero4, 4);
	return bm->cksum(c, pg + off + 4, bm->page_size - off - 4);
}

/* Seal the image about to be written as page `pid`. */
static void
ck_seal(const bm_t *bm, uint8_t *pg, bm_pid_t pid, uint32_t off)
{
	ck_put32(pg + off + 4, (uint32_t)pid);
	ck_put32(pg + off, ck_sum(bm, pg, pid, off));
}

/* 1 if the image read back as page `pid` is the one sealed for it.  An
 * all-zero page fails too: every page the engine reads was written whole
 * first, so zeros are a lost or never-written block, not a page. */
static int
ck_ok(const bm_t *bm, const uint8_t *pg, bm_pid_t pid, uint32_t off)
{
	return ck_get32(pg + off + 4) == (uint32_t)pid &&
	    ck_get32(pg + off) == ck_sum(bm, pg, pid, off);
}

/* A load was refused (bad checksum, or the read failed): count it,
 * remember the page, tell the owner. */
static void
ck_fail(bm_t *bm, bm_pid_t pid)
{
	xtc_atomic_fetch_add_u64(&bm->s_cksum_bad, 1, xtc_mo_relaxed);
	xtc_atomic_store_u64(&bm->cksum_bad_pid, pid, xtc_mo_relaxed);
	if (bm->cksum_hook != NULL)
		bm->cksum_hook(bm->cksum_ctx, pid);
}

void
bm_set_cksum_hook(bm_t *bm, void (*hook)(void *ctx, bm_pid_t pid), void *ctx)
{
	if (bm == NULL)
		return;
	bm->cksum_ctx = ctx;
	bm->cksum_hook = hook;
}

void
bm_set_write_fail_hook(bm_t *bm, void (*hook)(void *ctx, bm_pid_t pid),
    void *ctx)
{
	if (bm == NULL)
		return;
	bm->wfail_ctx = ctx;
	bm->wfail_hook = hook;
}

int
bm_write_failed(const bm_t *bm)
{
	return bm != NULL && xtc_atomic_load_i32(&((bm_t *)bm)->wfail,
	    xtc_mo_acquire);
}

/* A page write-back (or its double-write slot) failed: count it and,
 * the first time, latch wfail and tell the owner.  The page stays dirty.  A write that fails once is not
 * retried: after an fsync or write error the kernel may have dropped
 * the dirty data it could not write, so a later success would not make
 * the earlier writes durable (PostgreSQL's rule), and a full disk does
 * not drain by retrying either. */
static void
wb_fail(bm_t *bm, bm_pid_t pid)
{
	int expect = 0;

	xtc_atomic_fetch_add_u64(&bm->s_io_errors, 1, xtc_mo_relaxed);
	if (xtc_atomic_cas_i32(&bm->wfail, &expect, 1, xtc_mo_acq_rel,
	    xtc_mo_acquire) && bm->wfail_hook != NULL)
		bm->wfail_hook(bm->wfail_ctx, pid);
}

uint64_t
bm_ro_dirty_refused(const bm_t *bm)
{
	return bm == NULL ? 0 :
	    xtc_atomic_load_u64(&bm->ro_dirty, xtc_mo_relaxed);
}

int
bm_cksum_off(const bm_t *bm)
{
	return bm->cksum_off;
}

uint32_t
bm_page_size(const bm_t *bm)
{
	return bm->page_size;
}

void
bm_seal_page(const bm_t *bm, void *page, bm_pid_t pid)
{
	if (bm != NULL && page != NULL && bm->cksum_off >= 0)
		ck_seal(bm, page, pid, (uint32_t)bm->cksum_off);
}

uint64_t
bm_cksum_failures(bm_t *bm, bm_pid_t *bad_pid)
{
	if (bm == NULL)
		return 0;
	if (bad_pid != NULL)
		*bad_pid =
		    xtc_atomic_load_u64(&bm->cksum_bad_pid, xtc_mo_relaxed);
	return xtc_atomic_load_u64(&bm->s_cksum_bad, xtc_mo_relaxed);
}

/* ---- pin protocol ----
 *
 * The pin count doubles as the eviction gate, so acquiring a pin and
 * reserving a frame for eviction race on ONE atomic word (no separate
 * pin and swip stores that could reorder past each other -- the
 * store/load race that a plain "pin++ then re-check swip" has).  A
 * fixer acquires only if pin >= 0 (CAS pin -> pin+1); the evictor
 * reserves an unpinned frame with CAS(pin 0 -> -1), after which no
 * fixer can pin it. Free/private frames retain -1 until publication. */
static int
try_pin(bm_frame_t *f)
{
	int p = xtc_atomic_load_i32(&f->pin, xtc_mo_acquire);
	for (;;) {
		if (p < 0)
			return 0;                 /* reserved for eviction */
		if (xtc_atomic_cas_weak_i32(&f->pin, &p, p + 1, xtc_mo_acquire,
		        xtc_mo_acquire))
			return 1;
	}
}
/* Reserve an UNPINNED frame for eviction: pin 0 -> -1.  Returns 1 on
 * success (caller now owns it exclusively), 0 if it is pinned. */
static int
try_reserve(bm_frame_t *f)
{
	int e = 0;
	return xtc_atomic_cas_i32(&f->pin, &e, -1, xtc_mo_acquire,
	    xtc_mo_relaxed);
}

/* Release an eviction reservation made by try_reserve: -1 -> 0, but
 * ONLY if we still hold it.  A plain store would be unsafe: a frame
 * that was concurrently freed and re-popped can have a fresh loader's
 * pin == 1 (the loader's get_free_frame path stores pin = 1 directly,
 * bypassing try_pin), and an unconditional store of 0 would clobber
 * that, leaving the loader's frame at pin == 0 -- a later bm_unfix then
 * underflows it to -1, which is indistinguishable from a reservation
 * and wedges the frame forever (a fixer spins try_pin on it).  The CAS
 * leaves a loader's pin untouched. */
static void
release_reservation(bm_frame_t *f)
{
	int e = -1;
	(void)xtc_atomic_cas_i32(&f->pin, &e, 0, xtc_mo_release,
	    xtc_mo_relaxed);
}

static void unpin_frame(bm_t *, bm_frame_t *);
static void finish_doomed_drop(bm_t *, bm_frame_t *);
static void quar_set_remove(bm_t *, bm_pid_t);

/* ---- free list ---- */
static void
free_push(bm_t *bm, bm_frame_t *f)
{
	/* Mark FREE before clearing the reservation, so an eviction sweep
	 * that is mid-scan sees a non-COOL state and never reserves a frame
	 * that is on its way to the free list. */
	xtc_atomic_store_u8(&f->state, BM_FREE, xtc_mo_release);
	/* Terminate the hash link so a lock-free fast-path walker that
	 * loaded a stale pointer to this frame (from a chain it was unlinked
	 * from) cannot wander into an unrelated bucket chain: a freed frame
	 * ends any lost-race walk cleanly at NULL.  (Safe either way -- the
	 * walker rechecks pid after pinning -- but this keeps a wandering
	 * walk bounded rather than relying on chains never forming a cycle
	 * across recycling.) */
	xtc_atomic_store_ptr(&f->hnext, NULL, xtc_mo_release);
	/* Leave the frame UNPINNABLE (pin = -1, the eviction-reservation
	 * sentinel) while it sits on the free list, NOT pin = 0.  A lock-free
	 * fast-path reader (ht_lookup_pin_fast / bm_fix_pid_nopin) that loaded
	 * a stale pointer to this just-unlinked frame must NOT be able to
	 * try_pin it: with pin = 0 the reader's CAS(0->1) would succeed, the
	 * pid recheck could pass (pid not yet overwritten), and the loader
	 * that then reuses this free frame would overwrite pid+content under
	 * the reader -> a content mismatch (observed 1-in-N under the higher
	 * eviction churn of sampled eviction; latent with the CLOCK path too).
	 * pin = -1 makes try_pin fail (frame reads as "reserved"), so the
	 * racing reader cleanly takes it as a miss.  The loader clears the
	 * sentinel by storing pin = 1 when it reuses the frame (get_free_frame
	 * caller). */
	xtc_atomic_store_i32(&f->pin, -1, xtc_mo_release);
	(void)pthread_mutex_lock(&bm->free_mu);
	f->next_free = bm->free_head;
	bm->free_head = f;
	(void)pthread_mutex_unlock(&bm->free_mu);
	xtc_atomic_fetch_add_u32(&bm->free_n, 1, xtc_mo_relaxed);
}
static bm_frame_t *
free_pop(bm_t *bm)
{
	bm_frame_t *f;
	(void)pthread_mutex_lock(&bm->free_mu);
	f = bm->free_head;
	if (f != NULL) bm->free_head = f->next_free;
	(void)pthread_mutex_unlock(&bm->free_mu);
	if (f != NULL)
		xtc_atomic_fetch_sub_u32(&bm->free_n, 1, xtc_mo_relaxed);
	return f;
}

/* ---- double-write buffer: torn-page protection ----
 *
 * Every page write goes first to a slot in a separate double-write
 * file (a full page image plus a [pid, seq] header) which is fsync'd,
 * and only THEN to the page's final location in the main file.  The
 * ring holds the last dw_slots writes.  On reopen the ring is replayed
 * in sequence order onto the main file: a final write the crash left
 * torn is overwritten by its durable, complete double-write copy, and
 * because writes apply oldest-to-newest the latest image of each page
 * wins.  Re-applying an untorn final is a harmless idempotent rewrite.
 * This is InnoDB's double-write; recovery unconditionally re-applies
 * the (known-complete) ring rather than detecting which finals tore, so
 * no in-page checksum is needed.
 */
#define BM_DW_SLOTS 64
#define BM_DW_HDR   16            /* [pid:8][seq:8] per slot */

/* Log `page` (destined for `pid`) to the next double-write slot and make
 * it durable.  Called by flush_frame BEFORE the final write.  Returns 0,
 * or -1 if the slot write or its fdatasync failed -- the caller must then
 * NOT write the home page (it would be unprotected against a torn write)
 * and keeps the page dirty for a later attempt. */
static int
dw_protect(bm_t *bm, bm_pid_t pid, const void *page)
{
	uint8_t hdr[BM_DW_HDR];
	xtc_aio_req_t r[3];
	uint64_t seq;
	uint32_t slot;
	off_t off;
	int i;

	if (bm->dw_fd < 0 || bm->dw_off)
		return 0;                     /* double-write disabled */
	xtc_atomic_fetch_add_u64(&bm->s_dw_writes, 1, xtc_mo_relaxed);
	pthread_mutex_lock(&bm->dw_mu);
	slot = bm->dw_next;
	bm->dw_next = (slot + 1u) % bm->dw_slots;
	pthread_mutex_unlock(&bm->dw_mu);   /* mutex NOT held across the I/O */
	seq = xtc_atomic_fetch_add_u64(&bm->dw_seq, 1, xtc_mo_relaxed) + 1;
	memcpy(hdr, &pid, 8);
	memcpy(hdr + 8, &seq, 8);
	off = (off_t)slot * (off_t)(BM_DW_HDR + bm->page_size);
	/* Full-page log to the slot, durable BEFORE the final write: header,
	 * page and fdatasync as one linked xtc_aio_submitn, so the sync runs
	 * only after both writes landed whole and the flusher parks once
	 * (one io_uring submit; one blocking-pool job on a readiness-only
	 * backend) instead of three times. */
	memset(r, 0, sizeof r);
	for (i = 0; i < 3; i++) {
		r[i].size = sizeof r[i];
		r[i].fd = bm->dw_fd;
		r[i].op = XTC_AIO_OP_WRITE;
		r[i].flags = XTC_AIO_LINK;
	}
	r[0].buf = hdr;
	r[0].len = BM_DW_HDR;
	r[0].off = (int64_t)off;
	r[1].buf = (void *)(uintptr_t)page;
	r[1].len = bm->page_size;
	r[1].off = (int64_t)off + BM_DW_HDR;
	r[2].op = XTC_AIO_OP_FDATASYNC;
	r[2].flags = 0;
	if (xtc_aio_submitn(r, 3, 0) != XTC_OK || r[2].res != 0)
		return -1;
	return 0;
}

/* On reopen, replay the double-write ring onto the main file in sequence
 * order, repairing any torn final write, then clear the ring.  Only page
 * file pages are ever in it (other files' frames are read-only).  Single-
 * threaded: runs in bm_create before any proc is spawned. */
static void
dw_recover(bm_t *bm)
{
	struct dw_ent { bm_pid_t pid; uint64_t seq; uint32_t slot; } ent[BM_DW_SLOTS];
	uint32_t i, j, n = 0;
	uint8_t *pg;
	size_t slotsz = BM_DW_HDR + bm->page_size;

	if (bm->dw_fd < 0)
		return;
	if ((pg = xtc_malloc(bm->page_size)) == NULL)
		return;
	for (i = 0; i < bm->dw_slots; i++) {
		uint8_t hdr[BM_DW_HDR];
		bm_pid_t pid; uint64_t seq;
		if (pread(bm->dw_fd, hdr, BM_DW_HDR,
		    (off_t)i * (off_t)slotsz) != BM_DW_HDR)
			continue;
		memcpy(&pid, hdr, 8); memcpy(&seq, hdr + 8, 8);
		if (pid == BM_PID_NONE || seq == 0)
			continue;             /* empty slot */
		ent[n].pid = pid; ent[n].seq = seq; ent[n].slot = i; n++;
	}
	for (i = 1; i < n; i++) {        /* insertion sort by seq ascending */
		struct dw_ent tmp = ent[i];
		for (j = i; j > 0 && ent[j - 1].seq > tmp.seq; j--)
			ent[j] = ent[j - 1];
		ent[j] = tmp;
	}
	for (i = 0; i < n; i++) {
		if (pread(bm->dw_fd, pg, bm->page_size,
		    (off_t)ent[i].slot * (off_t)slotsz + BM_DW_HDR)
		    != (ssize_t)bm->page_size)
			continue;
		if (BM_PID_FILE(ent[i].pid) != 0)
			continue;             /* never written; not ours */
		if (pwrite(bm->fd, pg, bm->page_size,
		    (off_t)ent[i].pid * (off_t)bm->page_size)
		    == (ssize_t)bm->page_size)
			xtc_atomic_fetch_add_u64(&bm->s_dw_repaired, 1,
			    xtc_mo_relaxed);
	}
	if (n > 0)
		(void)fdatasync(bm->fd);
	if (ftruncate(bm->dw_fd, 0) != 0)
		{ /* best-effort: a stale ring is re-applied idempotently next time */ }
	xtc_free(pg);
}

/* Write a dirty page out, off the loop.  Returns 1 if it is clean
 * afterward.  Snapshots the page under a NON-BLOCKING shared latch so
 * it never writes a torn image while a writer mutates the page, and
 * never blocks on the latch (so it cannot deadlock with the B-tree's
 * latch coupling on the eviction path).  No latch is held across the
 * I/O -- the consistent snapshot is. */
#ifndef BM_FLUSH_TEST_HOOK
#define BM_FLUSH_TEST_HOOK(bm, frame) ((void)0)
#endif

static int flush_frame_claimed(bm_t *bm, bm_frame_t *f);

/*
 * The claim (pin + io_busy) through the release runs under the
 * cancellation mask.  Its writes (dw_protect, do_io) are xtc_aio waits,
 * where a kill is delivered; a page provider, trickler or checkpoint
 * proc killed there unwound with the frame still claimed, so no later
 * flush could write it and sx_storage_close failed its checkpoint
 * (test_storage_sup under load: 10-12 of 15 runs, on 2.0.0 too).  A
 * kill now lands at the mask's end, after the release.
 */
static int
flush_frame(bm_t *bm, bm_frame_t *f)
{
	int masked = xtc_mask_enter() == XTC_OK, rc;
	rc = flush_frame_claimed(bm, f);
	if (masked)
		(void)xtc_mask_leave();   /* may deliver a latched kill */
	return rc;
}

static int
flush_frame_claimed(bm_t *bm, bm_frame_t *f)
{
	int expect = 0, clean = 0;
	void *snap;

	if (!xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire))
		return 1;
	/* Pin BEFORE claiming I/O: eviction and deferred page deletion use
	 * this same ownership gate. io_busy alone cannot prevent reuse. */
	/* A write failed before: no more write-backs (wb_fail). */
	if (xtc_atomic_load_i32(&bm->wfail, xtc_mo_acquire))
		return 0;
	if (!try_pin(f))
		return 0;
	if (!xtc_atomic_cas_i32(&f->io_busy, &expect, 1, xtc_mo_seq_cst,
	        xtc_mo_seq_cst)) {
		unpin_frame(bm, f);
		return 0;                       /* another writer owns it */
	}
	/* Try-shared the content latch: excludes an exclusive writer
	 * (torn-free) but never blocks (deadlock-free).  A writer holding
	 * the page -> skip; it is flushed on a later pass. */
	if (xtc_arwlock_rdlock(f->latch, 0) != XTC_OK)
		goto release;
	if (!xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire)) {
		xtc_arwlock_unlock(f->latch);
		clean = 1;                      /* raced with another flush */
		goto release;
	}
	if ((snap = xtc_aligned_alloc(4096, bm->page_size)) == NULL) {
		xtc_arwlock_unlock(f->latch);
		goto release;
	}
	memcpy(snap, f->page, bm->page_size);
	if (bm->cksum_off >= 0)
		ck_seal(bm, snap, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst),
		    (uint32_t)bm->cksum_off);
	/* Write-ahead rule: never write a dirty page to disk until the log
	 * is durable through that page's LSN.  If it is not yet, abort this
	 * flush (the page stays dirty) and let a later pass retry once the
	 * log has caught up. */
	if (bm->lsn_off >= 0 && bm->wal_flush != NULL &&
	    xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst) != 0) {
		uint64_t plsn;
		memcpy(&plsn, (uint8_t *)snap + bm->lsn_off, sizeof plsn);
		if (bm->wal_flush(bm->wal_ctx, plsn) != XTC_OK) {
			xtc_aligned_free(snap);
			xtc_arwlock_unlock(f->latch);
			goto release;
		}
	}
	/* Clear dirty UNDER the latch: a later writer re-acquires the
	 * exclusive latch and re-dirties on bm_unfix, so its change is not
	 * lost -- the next flush captures it.  The snapshot we write is a
	 * consistent image as of this point. */
	xtc_atomic_store_i32(&f->dirty, 0, xtc_mo_release);
	xtc_arwlock_unlock(f->latch);
	BM_FLUSH_TEST_HOOK(bm, f);
	/* Full-page log, durable, BEFORE the final write.  If the slot
	 * cannot be made durable the home write is skipped (it would be
	 * unprotected) and the page stays dirty. */
	clean = dw_protect(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst),
	            snap) == 0 &&
	    do_io(bm, snap, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst), 1) ==
	        0;
	xtc_aligned_free(snap);
	if (!clean) {
		xtc_atomic_store_i32(&f->dirty, 1, xtc_mo_release);
		wb_fail(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst));
	}
	else
		xtc_atomic_fetch_add_u64(&bm->s_flushed, 1, xtc_mo_relaxed);
release:
	xtc_atomic_store_i32(&f->io_busy, 0, xtc_mo_release);
	unpin_frame(bm, f);
	return clean;
}

/* ---- page table ---- */
#ifndef BM_PUBLISH_TEST_HOOK
#define BM_PUBLISH_TEST_HOOK(bm, frame) ((void)0)
#endif

/* The stripe lock guarding hash bucket `b`. */
static inline pthread_mutex_t *
ht_lock(bm_t *bm, uint32_t b)
{
	return &bm->ht_locks[b & (BM_HT_STRIPES - 1)].m;
}
/*
 * Publish a freshly allocated frame for f->pid, deduping under the
 * bucket lock: if some frame already maps f->pid, do NOT publish a
 * second one (two frames for one pid is the reclamation-race
 * corruption this whole interlock exists to prevent).  Returns the
 * existing frame (pinned) if one was found, in which case the caller
 * reuses it and returns the just-allocated f to the pool; returns NULL
 * (the common, expected case under the quarantine invariant) when f was
 * published cleanly.  This is a belt-and-suspenders guard: the
 * old-owner completion gate and retained retirement membership ensure
 * a reissued pid has no old resident, so the dup branch should never fire -- but if it ever
 * did, deduping here keeps the table single-valued instead of aliasing.
 */
static bm_frame_t *
ht_insert_alloc(bm_t *bm, bm_frame_t *f)
{
	uint32_t b = bm_bucket(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst));
	pthread_mutex_t *lk = ht_lock(bm, b);
	bm_frame_t *e;

	(void)pthread_mutex_lock(lk);
	for (e = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_seq_cst);
	     e != NULL; e = xtc_atomic_load_ptr(&e->hnext, xtc_mo_seq_cst)) {
		if (xtc_atomic_load_u64(&e->pid, xtc_mo_seq_cst) !=
		    xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst))
			continue;
		if (!try_pin(e))
			break;            /* reserved for eviction: treat as none */
		if (xtc_atomic_load_u8(&e->state, xtc_mo_acquire) == BM_COOL)
			xtc_atomic_store_u8(&e->state, BM_HOT, xtc_mo_release);
		(void)pthread_mutex_unlock(lk);
		return e;                 /* dup found: reuse, do not publish f */
	}
	/* Publish: f->pid/f->hnext must be fully written before any
	 * lock-free reader can observe f via the bucket head -- the release
	 * store on the head is what provides that ordering (paired with the
	 * fast path's acquire load in ht_lookup_pin_fast). */
	xtc_atomic_store_ptr(&f->hnext,
	    xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_relaxed),
	    xtc_mo_seq_cst);
	xtc_atomic_store_ptr(&bm->buckets[b], f, xtc_mo_release);
	BM_PUBLISH_TEST_HOOK(bm, f);
	bm->ht_locks[b & (BM_HT_STRIPES - 1)].generation++;
	/* A reusable pid remains retired until its new initialized frame
	 * is visible. Never admit a load of its obsolete disk image. */
	(void)pthread_mutex_lock(&bm->pid_mu);
	quar_set_remove(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst));
	(void)pthread_mutex_unlock(&bm->pid_mu);
	(void)pthread_mutex_unlock(lk);
	return NULL;
}
static void
ht_remove(bm_t *bm, bm_frame_t *f)
{
	uint32_t b = bm_bucket(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst));
	pthread_mutex_t *lk = ht_lock(bm, b);
	bm_frame_t *cur, *prev = NULL;
	(void)pthread_mutex_lock(lk);
	/*
	 * The **pp idiom doesn't typecheck against an _Atomic(bm_frame_t *)
	 * link (an atomic field's address is not a plain bm_frame_t **), so
	 * unlink with explicit prev/cur tracking instead.  Removal is a
	 * release store too: once a lock-free reader's acquire load of the
	 * head/hnext chain can no longer reach f, no later fast-path walk
	 * observes it (an in-flight walk that already loaded f is still
	 * safe -- f is never freed, and the pid recheck after pinning
	 * catches a since-reissued frame; see ht_lookup_pin_fast). */
	cur = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_relaxed);
	while (cur != NULL) {
		bm_frame_t *next =
		    xtc_atomic_load_ptr(&cur->hnext, xtc_mo_relaxed);
		if (cur == f) {
			if (prev == NULL)
				xtc_atomic_store_ptr(&bm->buckets[b], next,
				    xtc_mo_release);
			else
				xtc_atomic_store_ptr(&prev->hnext, next,
				    xtc_mo_release);
			break;
		}
		prev = cur;
		cur = next;
	}
	bm->ht_locks[b & (BM_HT_STRIPES - 1)].generation++;
	(void)pthread_mutex_unlock(lk);
}
/* Look up pid; if resident, pin it and return the frame (caller holds
 * the pin).  Returns NULL on a miss.  Capture the mapping generation
 * under the SAME lock as the miss, before any page-in can park. */
static bm_frame_t *
ht_lookup_pin(bm_t *bm, bm_pid_t pid, uint64_t *generation)
{
	uint32_t b = bm_bucket(bm, pid);
	pthread_mutex_t *lk = ht_lock(bm, b);
	bm_frame_t *f;
	(void)pthread_mutex_lock(lk);
	if (generation != NULL)
		*generation = bm->ht_locks[b & (BM_HT_STRIPES - 1)].generation;
	for (f = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_seq_cst);
	     f != NULL; f = xtc_atomic_load_ptr(&f->hnext, xtc_mo_seq_cst)) {
		if (xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst) == pid) {
			if (!try_pin(f))
				break;            /* reserved for eviction: treat as a miss */
			if (xtc_atomic_load_u8(&f->state, xtc_mo_acquire) ==
			    BM_COOL)
				xtc_atomic_store_u8(&f->state, BM_HOT,
				    xtc_mo_release);
			(void)pthread_mutex_unlock(lk);
			return f;
		}
	}
	(void)pthread_mutex_unlock(lk);
	return NULL;
}

/*
 * Lock-free HIT fast path: walk the bucket chain WITHOUT the stripe
 * mutex, using acquire loads on the atomic bucket head / hnext links
 * (published with a release store by the insert/remove paths below),
 * try_pin (already a lock-free CAS), then RE-VALIDATE pid after
 * pinning.
 *
 * Why the recheck is required and sufficient: a frame is never freed
 * (only recycled across the fixed-size pool), so a concurrent walker
 * can safely dereference ANY frame reachable from a head/hnext load,
 * even one just unlinked -- the only hazard is pinning a frame that,
 * between our pid compare and our successful pin, got reissued to a
 * DIFFERENT pid (unlinked, evicted, and re-published for someone
 * else's fix, all while we were mid-CAS).  Re-checking pid after the
 * pin closes that window: if it no longer matches, we unpin and treat
 * this as a miss, exactly like the OLC read path re-validates a page's
 * version after an optimistic read.  A false miss here just falls back
 * to the mutex-holding ht_lookup_pin, which is always correct; this
 * fast path is a pure latency/scalability optimization, never a
 * correctness dependency.
 *
 * Returns the pinned frame on a genuine hit, or NULL (miss OR a raced
 * reissue -- indistinguishable to the caller, which is fine: NULL just
 * means "take the slow path").
 */
static bm_frame_t *
ht_lookup_pin_fast(bm_t *bm, bm_pid_t pid)
{
	uint32_t b = bm_bucket(bm, pid);
	bm_frame_t *f = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_acquire);

	while (f != NULL) {
		if (xtc_atomic_load_u64(&f->pid, xtc_mo_acquire) == pid) {
			if (!try_pin(f)) {
				/* Reserved for eviction right now: fall back to the
				 * mutex path rather than treat this as a hard miss --
				 * ht_lookup_pin's identical break-on-reserved behavior
				 * is what production already relies on here. */
				return NULL;
			}
			/* Re-validate: did this frame get reissued to a DIFFERENT
			 * pid between our compare and our pin winning? */
			if (xtc_atomic_load_u64(&f->pid, xtc_mo_acquire) !=
			    pid) {
				unpin_frame(bm, f);
				return NULL;    /* raced a reissue; caller retries slow */
			}
			if (xtc_atomic_load_u8(&f->state, xtc_mo_acquire) ==
			    BM_COOL)
				xtc_atomic_store_u8(&f->state, BM_HOT,
				    xtc_mo_release);
			return f;
		}
		f = xtc_atomic_load_ptr(&f->hnext, xtc_mo_acquire);
	}
	return NULL;   /* not resident (or a lock-free walk that lost a race) */
}

/*
 * bm_fix_pid_nopin -- resolve a resident pid to its frame with NO pin
 * and NO shared-line write (Invariant 1).  Same lock-free chain walk as
 * ht_lookup_pin_fast, but WITHOUT try_pin: the caller validates safety
 * by re-checking pid + the OLC version after reading, not by holding a
 * pin.  Frames are never freed, so the returned pointer is always safe
 * to dereference; the worst case is a stale/reissued frame, caught by
 * the caller's post-read revalidation.  Returns NULL on a miss (caller
 * falls back to the pinned path).
 */
bm_frame_t *
bm_fix_pid_nopin(bm_t *bm, bm_pid_t pid)
{
	uint32_t b;
	bm_frame_t *f;

	if (bm == NULL || pid == BM_PID_NONE)
		return NULL;
	b = bm_bucket(bm, pid);
	f = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_acquire);
	while (f != NULL) {
		if (xtc_atomic_load_u64(&f->pid, xtc_mo_acquire) == pid) {
			/* Do NOT touch state (no COOL->HOT flip): that would be a
			 * shared write on the hit path, defeating the purpose.  A
			 * pin-free reader does not rescue a COOL page; the pinned
			 * path (or a subsequent real fix) does.  Residency for the
			 * duration of this read is guaranteed by revalidation, not
			 * by keeping the page HOT. */
			return f;
		}
		f = xtc_atomic_load_ptr(&f->hnext, xtc_mo_acquire);
	}
	return NULL;
}

#ifdef BM_CLASSIFY
/* ---- sharing-degree classifier (stage 5) ---- */

static inline uint64_t
bm_cls_hash(bm_pid_t x)
{
	x ^= x >> 30; x *= 0xBF58476D1CE4E5B9ull;
	x ^= x >> 27; x *= 0x94D049BB133111EBull;
	x ^= x >> 31;
	return x;
}

static inline int
bm_cls_domain_of_cpu(int cpu)
{
	int n = xtc_numa_node_of_cpu(cpu);
	if (n < 0) n = 0;
	return n % BM_CLS_MAXDOM;
}

/* THE access-hook body: record one page access into THIS carrier's
 * private sketch.  Core-private stores only -- no coherence traffic
 * (Invariant 1).  Called from bm_fix_pid via the BM_ACCESS_PROBE seam. */
static void
bm_cls_record(bm_t *bm, bm_pid_t pid)
{
	int cpu = sched_getcpu();
	bm_cls_sketch_t *s;
	uint64_t h, tick;
	int w;

	if (cpu < 0) cpu = 0;
	if (cpu >= bm->cls_ncores) cpu %= (bm->cls_ncores > 0 ? bm->cls_ncores : 1);
	s = bm->cls_sketch[cpu];
	if (s == NULL) return;

	tick = xtc_atomic_load_u64(&bm->cls_gen_tick, xtc_mo_relaxed);
	if (tick != s->last_tick) {
		s->last_tick = tick;
		s->cur_gen = (s->cur_gen + 1) & (BM_CLS_GENS - 1);
		memset(s->cm[s->cur_gen], 0, BM_CLS_SLOTS);
		memset(s->dk, 0, sizeof(s->dk));
	}

	h = bm_cls_hash(pid);
	{
		uint32_t b = (uint32_t)(h >> 20) & ((1u << BM_CLS_DK_BITS) - 1);
		uint64_t *dw = &s->dk[b >> 6];
		uint64_t m = 1ull << (b & 63);
		if (*dw & m) {                 /* seen before this gen: count it */
			for (w = 0; w < BM_CLS_WAYS; w++) {
				uint32_t i = (uint32_t)(h >> (w * 13)) & (BM_CLS_SLOTS - 1);
				uint8_t *p = &s->cm[s->cur_gen][i];
				if (*p < 255) (*p)++;
			}
		} else {
			*dw |= m;              /* first sight: doorkeeper only (scan filter) */
		}
	}
}

static const uint8_t bm_cls_decay[BM_CLS_GENS] = { 8, 4, 2, 1 };

static void
bm_cls_aggregate(bm_t *bm)
{
	int d, c;
	uint32_t i, age;
	for (d = 0; d < bm->cls_ndom; d++)
		if (bm->cls_agg[d] != NULL)
			memset(bm->cls_agg[d], 0, sizeof(uint32_t) * BM_CLS_SLOTS);
	for (c = 0; c < bm->cls_ncores; c++) {
		bm_cls_sketch_t *s = bm->cls_sketch[c];
		uint32_t *agg;
		if (s == NULL) continue;
		d = bm->cls_core_dom[c];
		agg = bm->cls_agg[d];
		if (agg == NULL) continue;
		for (age = 0; age < BM_CLS_GENS; age++) {
			uint32_t gi = (s->cur_gen - age) & (BM_CLS_GENS - 1);
			uint8_t wgt = bm_cls_decay[age];
			const uint8_t *cm = s->cm[gi];
			for (i = 0; i < BM_CLS_SLOTS; i++)
				agg[i] += (uint32_t)cm[i] * wgt;
		}
	}
}

static uint32_t
bm_cls_estimate(bm_t *bm, int d, uint64_t h)
{
	uint32_t m = 0xFFFFFFFFu;
	int w;
	const uint32_t *agg = bm->cls_agg[d];
	if (agg == NULL) return 0;
	for (w = 0; w < BM_CLS_WAYS; w++) {
		uint32_t v = agg[(uint32_t)(h >> (w * 13)) & (BM_CLS_SLOTS - 1)];
		if (v < m) m = v;
	}
	return m;
}

static uint8_t
bm_cls_classify(bm_t *bm, bm_pid_t pid)
{
	uint64_t h = bm_cls_hash(pid);
	uint32_t f = 0;
	int deg = 0, d;
	for (d = 0; d < bm->cls_ndom; d++) {
		uint32_t e = bm_cls_estimate(bm, d, h);
		f += e;
		if (e >= BM_CLS_SHARE_MIN_FREQ) deg++;
	}
	if (f == 0) return BM_CLS_TRANSIENT;
	if (deg >= BM_CLS_SHARED_DEG_MIN && f >= BM_CLS_SHARED_FREQ_MIN)
		return BM_CLS_SHARED_HOT;
	if (f >= BM_CLS_LOCAL_FREQ_MIN) return BM_CLS_LOCAL_HOT;
	return BM_CLS_COLD;
}

static void
bm_cls_tick(bm_t *bm)
{
	uint32_t i;
	if (bm->cls_ncores == 0) return;
	bm_cls_aggregate(bm);
	for (i = 0; i < bm->n_frames; i++) {
		bm_frame_t *f = &bm->frames[i];
		uint8_t st = xtc_atomic_load_u8(&f->state, xtc_mo_acquire);
		if (st != BM_HOT && st != BM_COOL) continue;
		xtc_atomic_store_u8(&f->cls_cache,
		    bm_cls_classify(bm,
		        xtc_atomic_load_u64(&f->pid, xtc_mo_relaxed)),
		    xtc_mo_relaxed);
	}
	xtc_atomic_fetch_add_u64(&bm->cls_gen_tick, 1, xtc_mo_relaxed);
}

static void
bm_cls_ensure(bm_t *bm)
{
	int cpu = sched_getcpu();
	if (cpu < 0) cpu = 0;
	if (cpu >= bm->cls_ncores) return;
	if (bm->cls_sketch[cpu] == NULL) {
		bm_cls_sketch_t *s = calloc(1, sizeof(*s));
		if (s == NULL) return;
		bm->cls_sketch[cpu] = s;   /* benign racy install (single per cpu) */
		bm->cls_core_dom[cpu] = (uint8_t)bm_cls_domain_of_cpu(cpu);
	}
}
#endif /* BM_CLASSIFY */

/*
 * Stage 2 (numa-buffer-pool-design.md section 8.2): SAMPLED power-of-D
 * victim selection, an alternative to the CLOCK sweep in evict_one,
 * opt-in under -DBM_SAMPLED_EVICT.  Instead of a round-robin cursor, it
 * draws D_SAMPLE random frames, scores each (lower = evict first) using
 * the live per-frame signals (recency `ref`, `dirty`, HOT vs COOL), and
 * reclaims the single worst reclaimable one -- power-of-d-choices, which
 * approximates LRU/LFU without a global ordered list or a shared cursor
 * write.  The class/freq/peer score terms from the design's table plug
 * in here once the sharing-degree classifier (stages 5+) tags frames;
 * until then the recency + dirty + state signals are what the pool
 * actually has.  The reserve -> ht_remove -> free_push interlock is
 * IDENTICAL to evict_one's (unchanged correctness).
 */
/* Test-only interleaving seam; production builds compile it away. */
#ifndef BM_EVICT_TEST_HOOK
#define BM_EVICT_TEST_HOOK(bm, frame, phase) ((void)0)
#endif

#ifdef BM_SAMPLED_EVICT
#define BM_D_SAMPLE 16u
#define BM_EVICT_SEED_DEFAULT 0x9E3779B97F4A7C15ull

/* Lower score = better victim.  Weights follow the design's section-13
 * ratios, scaled to the signals available pre-classifier. */
static int64_t
sample_score(bm_t *bm, bm_frame_t *f)
{
	int64_t s = 0;
	uint8_t st = xtc_atomic_load_u8(&f->state, xtc_mo_relaxed);
	(void)bm;
	if (st == BM_HOT)   s += 1000;   /* HOT: keep over COOL (W_LOCAL-ish) */
	if (xtc_atomic_load_i32(&f->ref, xtc_mo_relaxed))
		s += 1000;                   /* recently used: strongly prefer to keep */
	if (xtc_atomic_load_i32(&f->dirty, xtc_mo_relaxed))
		s += 200;                    /* prefer clean victims (W_DIRTY) */
#ifdef BM_CLASSIFY
	/* Stage 5: sharing-degree class dominates the score (design 8.2 /
	 * section-13 weights).  A SHARED_HOT page (the index root, read by
	 * every domain) is effectively pinned; LOCAL_HOT is protected; a
	 * TRANSIENT (scan) page is evicted first.  cls_cache is refreshed on
	 * the classify tick; 0 (BM_CLS_TRANSIENT) until first classified. */
	switch (xtc_atomic_load_u8(&f->cls_cache, xtc_mo_relaxed)) {
	case BM_CLS_SHARED_HOT: s += 1000000; break;
	case BM_CLS_LOCAL_HOT:  s += 1000;    break;
	case BM_CLS_TRANSIENT:  s -= 500;     break;
	case BM_CLS_COLD:       default:      break;
	}
#endif
	return s;
}

/* One frame's eligibility as a sampled victim: COOL (never HOT here),
 * unpinned, not in I/O, and clean (the trickler handles dirty pages).
 * If it qualifies and scores below *best_score, it becomes the best so
 * far, with its pid recorded for the revalidation under reservation. */
static void
sample_consider(bm_t *bm, bm_frame_t *f, bm_frame_t **best,
    int64_t *best_score, bm_pid_t *best_pid)
{
	int64_t sc;

	if (xtc_atomic_load_u8(&f->state, xtc_mo_acquire) != BM_COOL)
		return;
	if (xtc_atomic_load_i32(&f->pin, xtc_mo_acquire) != 0)
		return;
	if (xtc_atomic_load_i32(&f->io_busy, xtc_mo_acquire))
		return;
	if (xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire))
		return;
	sc = sample_score(bm, f);
	if (sc < *best_score) {
		*best_score = sc;
		*best = f;
		*best_pid = xtc_atomic_load_u64(&f->pid, xtc_mo_acquire);
	}
}

static int
sample_evict_one(bm_t *bm)
{
	uint64_t rng = xtc_atomic_load_u64(&bm->evict_rng, xtc_mo_relaxed);
	int tries;

	/*
	 * Scan resistance (design stage 4 intent): a demand-loaded page is
	 * admitted probationally as COOL (the load path), and eviction must
	 * preferentially reclaim those COOL pages, NEVER cooling the HOT
	 * working set while any COOL victim exists -- else a scan trashes the
	 * hot set.  Random sampling alone cannot guarantee "find the sparse
	 * COOL victim" in a small pool, so escalation to cooling a HOT frame
	 * only happens after a bounded DETERMINISTIC sweep confirms there is
	 * genuinely no reclaimable COOL frame (same guarantee the CLOCK path
	 * gives via its full-sweep-before-force_cool).
	 */
	for (tries = 0; tries < (int)(bm->n_frames + 64u); tries++) {
		bm_frame_t *best = NULL;
		int64_t best_score = INT64_MAX;
		bm_pid_t best_pid = BM_PID_NONE;
		unsigned d;

		/* Sample D COOL candidates; score; pick the worst clean one. */
		for (d = 0; d < BM_D_SAMPLE; d++) {
			uint32_t i;
			rng = rng * 6364136223846793005ull + 1442695040888963407ull;
			i = (uint32_t)((rng >> 33) % bm->n_frames);
			sample_consider(bm, &bm->frames[i], &best, &best_score,
			    &best_pid);
		}
		/* The sample can miss a sparse COOL victim (one COOL frame in
		 * four is missed by all 16 draws about 1% of the time).  Before
		 * cooling the hot set, sweep every frame once, so HOT is cooled
		 * only when no clean COOL victim exists anywhere. */
		if (best == NULL) {
			uint32_t j;
			for (j = 0; j < bm->n_frames; j++)
				sample_consider(bm, &bm->frames[j], &best,
				    &best_score, &best_pid);
		}
		if (best != NULL) {
			if (xtc_atomic_exchange_i32(&best->ref, 0,
			        xtc_mo_relaxed))
				continue;    /* recently used COOL page: spare one round */
			BM_EVICT_TEST_HOOK(bm, best, 2);
			if (!try_reserve(best))
				continue;
			if (xtc_atomic_load_i32(&best->doomed,
			        xtc_mo_acquire)) {
				release_reservation(best);
				finish_doomed_drop(bm, best);
				continue;
			}
			/* Between sampling `best` and reserving it, it could have been
			 * evicted and RELOADED as a different pid (now COOL again).
			 * try_reserve only checks pin==0, so also confirm both the
			 * state AND the pid are unchanged -- else we would evict a
			 * freshly-loaded, valid, different page out from under its
			 * reader (the 1-in-N content mismatch this closes). */
			if (xtc_atomic_load_u8(&best->state, xtc_mo_acquire) !=
			        BM_COOL ||
			    xtc_atomic_load_u64(&best->pid, xtc_mo_acquire) !=
			        best_pid ||
			    xtc_atomic_load_i32(&best->dirty, xtc_mo_acquire) ||
			    xtc_atomic_load_i32(&best->io_busy,
			        xtc_mo_acquire)) {
				release_reservation(best);
				continue;
			}
			ht_remove(bm, best);
			xtc_atomic_fetch_sub_u64(&bm->resident, 1,
			    xtc_mo_relaxed);
			xtc_atomic_fetch_add_u64(&bm->s_evicted, 1,
			    xtc_mo_relaxed);
			free_push(bm, best);
			xtc_atomic_store_u64(&bm->evict_rng, rng,
			    xtc_mo_relaxed);
			return 1;
		}

		/* No clean COOL victim in this sample.  Before escalating, do a
		 * bounded DETERMINISTIC pass to MAKE a future clean COOL victim,
		 * cooling exactly one eligible HOT frame (honoring its ref bit).
		 * We never flush inline here -- flushing a frame a concurrent
		 * fixer might re-dirty is a data race; dirty COOL pages are left
		 * for the background trickler, exactly as the CLOCK path's
		 * prefer-clean default does.  HOT is cooled only when the whole
		 * sweep finds no reclaimable clean COOL page, so scan resistance
		 * holds (a scan's probationary COOL pages are always preferred). */
		{
			uint32_t j;
			int made_progress = 0;
			/* First: cool an eligible HOT frame (honoring ref) to make a
			 * future clean COOL victim -- scan resistance holds because a
			 * scan's probationary COOL pages are always preferred above. */
			for (j = 0; j < bm->n_frames; j++) {
				bm_frame_t *f = &bm->frames[j];
				if (xtc_atomic_load_u8(&f->state,
				        xtc_mo_acquire) != BM_HOT)
					continue;
				if (xtc_atomic_load_i32(&f->pin,
				        xtc_mo_acquire) != 0)
					continue;
				if (xtc_atomic_exchange_i32(&f->ref, 0,
				        xtc_mo_relaxed))
					continue;   /* recently used: second chance */
				xtc_atomic_store_u8(&f->state, BM_COOL,
				    xtc_mo_release);
				xtc_atomic_fetch_add_u64(&bm->s_cooled, 1,
				    xtc_mo_relaxed);
				made_progress = 1;
				break;
			}
			/* If no HOT frame was coolable, the only victims are dirty COOL
			 * pages -- flush one so it becomes a clean victim next round.
			 * flush_frame is race-safe (CAS io_busy + try-shared latch), so
			 * it never flushes a frame a writer is mutating.  This is the
			 * no-trickler progress guarantee, matching evict_one's
			 * prefer_clean=0 fallback. */
			if (!made_progress) {
				for (j = 0; j < bm->n_frames; j++) {
					bm_frame_t *f = &bm->frames[j];
					if (xtc_atomic_load_u8(&f->state,
					        xtc_mo_acquire) != BM_COOL)
						continue;
					if (xtc_atomic_load_i32(&f->pin,
					        xtc_mo_acquire) != 0)
						continue;
					if (!xtc_atomic_load_i32(&f->dirty,
					        xtc_mo_acquire))
						continue;
					if (flush_frame(bm, f)) {
						xtc_atomic_fetch_add_u64(
						    &bm->s_evict_flush, 1,
						    xtc_mo_relaxed);
						made_progress = 1;
						break;
					}
				}
			}
			if (!made_progress) {
				xtc_atomic_store_u64(&bm->evict_rng, rng,
				    xtc_mo_relaxed);
				return 0;   /* nothing reclaimable (all pinned / in flight) */
			}
		}
	}
	xtc_atomic_store_u64(&bm->evict_rng, rng, xtc_mo_relaxed);
	return 0;
}
#endif /* BM_SAMPLED_EVICT */

/* Account one evict_one call that reclaimed a frame after visiting `adv`
 * frames (forced != 0: the sweep bound took it).  Feeds the eviction-cost
 * stats in bm_stats_t: amplification (advances / allocs) and the tail
 * (adv_max, the worst single call). */
static void
evict_note(bm_t *bm, uint64_t adv, int forced)
{
	uint64_t cur;
	xtc_atomic_fetch_add_u64(&bm->s_allocs, 1, xtc_mo_relaxed);
	xtc_atomic_fetch_add_u64(&bm->s_advances, adv, xtc_mo_relaxed);
	if (forced)
		xtc_atomic_fetch_add_u64(&bm->s_forced, 1, xtc_mo_relaxed);
	cur = xtc_atomic_load_u64(&bm->s_adv_max, xtc_mo_relaxed);
	while (adv > cur &&
	    !xtc_atomic_cas_weak_u64(&bm->s_adv_max, &cur, adv, xtc_mo_relaxed,
	        xtc_mo_relaxed))
		;
}

/* Try to drive one unpinned frame all the way to FREE.  Returns 1 if a
 * frame was reclaimed.  Swip-mode frames evict by CAS-ing the parent
 * Swip to EVICTED; page-table (pid-mode) frames evict by removing the
 * hash entry.  Dirty pages are written before eviction either way. */
static int
evict_one(bm_t *bm)
{
	uint32_t i, scanned;
	uint64_t adv = 0;        /* frames this call visited (the cost) */
	uint32_t wasted = 0;     /* non-productive advances: HOT->COOL demotions
	                          * and ref-bit second chances */
	int claim = 0;           /* bound reached: take the next eligible frame */
	/*
	 * Prefer to reclaim an already-COOL frame; cool a HOT frame only
	 * when a full sweep finds no COOL victim (force_cool).  With
	 * probationary admission a scan supplies plenty of COOL pages, so
	 * the hot set is never cooled to make room for it.  Legacy policy
	 * (scan_resist off) cools eagerly on the first sweep.
	 */
	int force_cool = !bm->scan_resist;
	/*
	 * Decouple the foreground from synchronous writeback: prefer to
	 * reclaim an ALREADY-CLEAN victim and leave dirty pages for the
	 * background trickler, so a fix that misses is not blocked behind a
	 * device write.  Only when a full sweep finds no clean victim do we
	 * fall back to flushing a dirty one (to guarantee progress).
	 */
	int prefer_clean = 1;

	for (;;) {
	  for (scanned = 0; scanned < bm->n_frames * 2u; scanned++) {
		  i = xtc_atomic_fetch_add_u32(&bm->clock, 1, xtc_mo_relaxed) %
		      bm->n_frames;
		  bm_frame_t *f = &bm->frames[i];
		  uint8_t st = xtc_atomic_load_u8(&f->state, xtc_mo_acquire);

		  adv++;
		  /*
		   * The sweep bound (PostgreSQL bounded clock sweep).  Demoting
		   * a HOT frame and sparing a referenced COOL one both count as
		   * progress, so in a hot pool -- every page re-touched faster
		   * than the hand comes round -- this call could otherwise
		   * circle the pool several times.  Having made claim_threshold
		   * non-productive advances, it has established by observation
		   * that the pool is hotter than the hand can grind down: from
		   * here it claims the next unpinned, idle frame whatever its
		   * HOT/ref state, writing it out first if it is dirty.  Pinned
		   * and in-I/O frames are still skipped and the reservation +
		   * re-validate below is unchanged, so the reclaim protocol is
		   * the same one every other eviction uses.
		   */
		  if (!claim && bm->claim_threshold != 0 &&
		      wasted >= bm->claim_threshold)
			  claim = 1;

		  if (xtc_atomic_load_i32(&f->pin, xtc_mo_acquire) != 0)
			  continue;

		  BM_EVICT_TEST_HOOK(bm, f, 0);
		  /* Cooling is a state flip; the page table keeps naming the
		   * page until it is reclaimed. */
		  if (st == BM_HOT) {
			  if (!force_cool && !claim) {
				  wasted++; /* passed over: not a victim */
				  continue; /* prefer COOL victims */
			  }
			  xtc_atomic_store_u8(&f->state, BM_COOL,
			      xtc_mo_release);
			  xtc_atomic_fetch_add_u64(&bm->s_cooled, 1,
			      xtc_mo_relaxed);
			  st = BM_COOL;
			  wasted++; /* a demotion: counted whether or not the
				     * checks below then reclaim this frame */
		  }
		if (st != BM_COOL) continue;
#if XTC_DST_BUG(XTC_DST_BUG_EVICTNOWB)
		/* planted: every 4th dirty victim is dropped unwritten */
		if (xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire) &&
		    xtc_atomic_load_i32(&f->io_busy, xtc_mo_acquire) == 0) {
			static unsigned bug_n;
			if (xtc_atomic_fetch_add_u32(&bug_n, 1,
				xtc_mo_seq_cst) %
				4 ==
			    3)
				xtc_atomic_store_i32(&f->dirty, 0,
				    xtc_mo_release);
		}
#endif
		if (xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire) && claim) {
			/*
			 * Bound reached and the claimed frame is dirty: write
			 * THIS one out and take it, as PostgreSQL's bound does
			 * (the victim is flushed by the allocating backend).  That
			 * is one foreground write, where the unbounded fallback
			 * (prefer_clean = 0) sweeps again and flushes every dirty
			 * frame it passes.  flush_frame returns 0 if a writer or
			 * another flusher holds the page; move on then.
			 */
			if (!flush_frame(bm, f))
				continue;
			xtc_atomic_fetch_add_u64(&bm->s_evict_flush, 1,
			    xtc_mo_relaxed);
		}
		if (xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire)) {
			if (!prefer_clean) {
				(void)flush_frame(bm, f);  /* fallback write-out */
				xtc_atomic_fetch_add_u64(&bm->s_evict_flush, 1,
				    xtc_mo_relaxed);
			}
			continue;          /* else leave it for the trickler */
		}
		if (xtc_atomic_load_i32(&f->io_busy, xtc_mo_acquire))
			continue;
		if (xtc_atomic_exchange_i32(&f->ref, 0, xtc_mo_relaxed) &&
		    !claim) {
			wasted++;
			continue;            /* recently used: spare one sweep */
		}
		BM_EVICT_TEST_HOOK(bm, f, 1);
		if (!try_reserve(f))
			continue;            /* pinned: a fixer holds it */
		/* A drop already unlinked this frame. Its last-unpin finalizer
		 * may have lost the reservation to us; hand completion back. */
		if (xtc_atomic_load_i32(&f->doomed, xtc_mo_acquire)) {
			release_reservation(f);
			finish_doomed_drop(bm, f);
			continue;
		}
		/* Reserved (pin == -1): no fixer can pin it now.  Re-validate
		 * the state under the reservation: a stale COOL read above
		 * could have raced a concurrent free, leaving this frame on
		 * the free list.  ht_remove under the table lock excludes a
		 * concurrent ht_lookup_pin. */
		/* A fixer may dirty and unpin after our prechecks, including
		 * while a stale HOT observation is being demoted to COOL.
		 * Reservation acquires that unpin: recheck dirty/busy here,
		 * before removing the only resident copy of the update. */
		if (xtc_atomic_load_u8(&f->state, xtc_mo_acquire) != BM_COOL ||
		    xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire) ||
		    xtc_atomic_load_i32(&f->io_busy, xtc_mo_acquire)) {
			release_reservation(f);
			continue;
		}
		ht_remove(bm, f);
		xtc_atomic_fetch_sub_u64(&bm->resident, 1, xtc_mo_relaxed);
		xtc_atomic_fetch_add_u64(&bm->s_evicted, 1, xtc_mo_relaxed);
		free_push(bm, f);            /* free-list sentinel stays -1 */
		evict_note(bm, adv, claim);
		return 1;
	  }
	  if (!force_cool) { force_cool = 1; continue; }   /* cool HOT for victims */
	  if (prefer_clean) { prefer_clean = 0; continue; } /* no clean victim:
	                                                     * allow a dirty flush */
	  return 0;          /* nothing reclaimable (all pinned / in flight) */
	}
}

static bm_frame_t *
get_free_frame(bm_t *bm)
{
	bm_frame_t *f;
	int tries;
	/*
	 * A victim is unavailable only transiently: some fiber holds a pin,
	 * or a dirty COOL page is still being written back.  Yield first
	 * (cheap; lets a pin-holder run and unfix), then fall back to a
	 * short park so a CPU-starved box does not burn a core spinning
	 * while the writeback completes.  Eviction always eventually
	 * succeeds (no fiber holds two pins, so there is no circular wait),
	 * so we loop rather than fail -- callers treat a frame as a hard
	 * requirement.
	 */
	for (tries = 0; ; tries++) {
		if ((f = free_pop(bm)) != NULL)
			return f;
		/* After a failed write-back no dirty page is written again, so
		 * a pool full of dirty pages has no victim left: fail the
		 * allocation (the caller's statement fails; the owner has
		 * fail-stopped the store) instead of waiting for one.  A clean
		 * victim, or a pin released, is still found below for a while. */
		if (tries >= 64 && xtc_atomic_load_i32(&bm->wfail,
		    xtc_mo_acquire))
			return NULL;
#ifdef BM_SAMPLED_EVICT
		/* Sampled power-of-D eviction is the scan-resistant production
		 * policy; it deliberately preserves the hot set (COOL-first,
		 * ref-honoring).  In LEGACY mode (scan_resist off) the pool must
		 * keep its no-probation trashing semantics, so fall through to
		 * the CLOCK evictor there. */
		if (bm->scan_resist ? sample_evict_one(bm) : evict_one(bm))
#else
		if (evict_one(bm))
#endif
			continue;            /* made progress; take it next spin */
		if (tries < 16)
			xtc_yield();         /* fast: let a pin-holder release */
		else if (xtc_proc_sleep(100LL * 1000) != XTC_OK)
			xtc_yield();         /* off a loop: yield */
	}
}

/* ---- prefetch (read-ahead) ----
 *
 * bm_prefetch_pid enqueues a page id the caller expects to need soon;
 * it returns immediately (never blocks on I/O), so a scanning fiber
 * keeps working.  The page-provider drains the ring in the background
 * and warms each page into the pool (resident COOL -- probationary, so
 * a read-ahead that is never used is evicted from the cooling stage
 * without displacing the hot set).  Best-effort: a full ring drops the
 * request, and with no provider running the page simply faults in on
 * demand. */
#define PF_RING 256
int
bm_prefetch_pid(bm_t *bm, bm_pid_t pid)
{
	uint32_t next;
	if (bm == NULL || pid == BM_PID_NONE)
		return XTC_E_INVAL;
	(void)pthread_mutex_lock(&bm->pf_mu);
	next = (bm->pf_tail + 1) % PF_RING;
	if (next != bm->pf_head) {
		bm->pf_ring[bm->pf_tail] = pid;
		bm->pf_tail = next;
	}
	(void)pthread_mutex_unlock(&bm->pf_mu);
	return XTC_OK;
}

/* Warm up to `max` queued prefetch requests into the pool (provider). */
static void
pf_drain(bm_t *bm, int max)
{
	int i;
	for (i = 0; i < max; i++) {
		bm_pid_t pid;
		bm_frame_t *f;
		(void)pthread_mutex_lock(&bm->pf_mu);
		if (bm->pf_head == bm->pf_tail) {
			(void)pthread_mutex_unlock(&bm->pf_mu);
			break;
		}
		pid = bm->pf_ring[bm->pf_head];
		bm->pf_head = (bm->pf_head + 1) % PF_RING;
		(void)pthread_mutex_unlock(&bm->pf_mu);
		if (bm_fix_pid(bm, pid, &f) == XTC_OK) {
			bm_unfix(bm, f, 0);     /* resident, ready for the real fix */
			xtc_atomic_fetch_add_u64(&bm->s_prefetched, 1,
			    xtc_mo_relaxed);
		}
	}
}

/* ---- the frames' memory ---- */

/* Release the frames' memory, whichever way pool_map got it. */
static void
pool_unmap(bm_t *bm)
{
	int r;

	for (r = 0; r < bm->pool_n; r++)
		xtc_mem_unmap(bm->pool_reg[r], bm->pool_len[r]);
	bm->pool_n = 0;
	xtc_aligned_free(bm->pool);
	bm->pool = NULL;
}

/*
 * Map the frames' memory for opts->numa.  BM_NUMA_OFF: one aligned
 * allocation, as always.  BM_NUMA_LOCAL: one xtc_mem_map region on the
 * calling thread's node.  BM_NUMA_INTERLEAVE: one region per node (at
 * most BM_POOL_MAXREG), region r holding frames [r * n / nr, (r + 1) *
 * n / nr) on node r, so every node's memory holds an equal share of the
 * pool.  On a host with one node it is still two regions, both on that
 * node: the frame-to-region split then runs on every host, a CI runner
 * and a DST run included, and not only where it places anything.
 * XTC_OK or the error of the region that failed (nothing is left
 * mapped).
 */
static int
pool_map(bm_t *bm, const bm_opts_t *opts)
{
	/* No XTC_MEM_POPULATE: the binding places a page whoever faults it,
	 * so the pool costs nothing up front, as the default one does. */
	unsigned flags = opts->huge ? XTC_MEM_HUGE : 0;
	int nr = 1, nodes = 1, r, rc;

	bm->pool_n = 0;
	if (opts->numa == BM_NUMA_OFF) {
		bm->pool = xtc_aligned_alloc(4096,
		    (size_t)bm->n_frames * bm->page_size);
		return bm->pool != NULL ? XTC_OK : XTC_E_NOMEM;
	}
	if (opts->numa == BM_NUMA_INTERLEAVE) {
		nodes = xtc_numa_nnodes();
		nr = nodes > 2 ? nodes : 2;
	}
	if (nr > (int)BM_POOL_MAXREG)
		nr = (int)BM_POOL_MAXREG;
	if ((uint32_t)nr > bm->n_frames)
		nr = (int)bm->n_frames;
	for (r = 0; r < nr; r++) {
		uint32_t lo = (uint32_t)((uint64_t)bm->n_frames * r / nr);
		uint32_t hi = (uint32_t)((uint64_t)bm->n_frames * (r + 1) / nr);
		void *m = NULL;

		bm->pool_len[r] = (size_t)(hi - lo) * bm->page_size;
		rc = xtc_mem_map(bm->pool_len[r],
		    nodes > 1 ? r % nodes : XTC_MEM_NODE_LOCAL, flags, &m);
		if (rc != XTC_OK) {
			pool_unmap(bm);
			return rc;
		}
		bm->pool_reg[r] = m;
		bm->pool_n = r + 1;
	}
	return XTC_OK;
}

/* The first frame of region r (pool_map's split). */
static uint32_t
pool_lo(const bm_t *bm, int r)
{
	return (uint32_t)((uint64_t)bm->n_frames * (uint64_t)r /
	    (uint64_t)bm->pool_n);
}

/* The page of frame i.  i * pool_n / n_frames is never past i's
 * region, so stepping forward from it finds the region. */
static unsigned char *
pool_page(const bm_t *bm, uint32_t i)
{
	int r;

	if (bm->pool_n == 0)
		return bm->pool + (size_t)i * bm->page_size;
	r = (int)((uint64_t)i * (uint64_t)bm->pool_n / bm->n_frames);
	while (r + 1 < bm->pool_n && i >= pool_lo(bm, r + 1))
		r++;
#if XTC_DST_BUG(XTC_DST_BUG_POOLALIAS)
	return bm->pool_reg[0] + (size_t)(i - pool_lo(bm, r)) * bm->page_size;
#else
	return bm->pool_reg[r] + (size_t)(i - pool_lo(bm, r)) * bm->page_size;
#endif
}

/* ---- public API ---- */
static void freelist_load(bm_t *bm, bm_pid_t npid);

int
bm_create(const bm_opts_t *opts, bm_t **out)
{
	bm_t *bm;
	uint32_t i;
	int rc;
#ifdef BM_SAMPLED_EVICT
	uint64_t evict_seed;
#endif

	if (opts == NULL || out == NULL || opts->page_size < 64 ||
	    opts->n_frames < 2)
		return XTC_E_INVAL;
	if ((bm = xtc_calloc(1, sizeof *bm)) == NULL)
		return XTC_E_NOMEM;
	bm->page_size = opts->page_size;
	bm->n_frames = opts->n_frames;
	bm->cool_target = opts->n_frames * (opts->cool_pct ? opts->cool_pct : 10)
	    / 100u;
	if (bm->cool_target < 1) bm->cool_target = 1;
	bm->scan_resist = opts->scan_resist ? 1 : 0;
	bm->claim_threshold = opts->claim_threshold;   /* 0 = unbounded */
#ifdef BM_SAMPLED_EVICT
	/* The sampled-eviction PRNG seed: the caller's, else a draw from the
	 * run's seeded stream under the simulator (so a run replays), else a
	 * fixed constant (so every run of a program evicts alike).  Drawn
	 * only in this build, so the CLOCK build's xtc_rand stream is
	 * unchanged. */
	if (opts->evict_seed != 0)
		evict_seed = opts->evict_seed;
	else if (xtc_sim_is_active())
		evict_seed = xtc_rand_u64();
	else
		evict_seed = BM_EVICT_SEED_DEFAULT;
	xtc_atomic_store_u64(&bm->evict_rng, evict_seed, xtc_mo_relaxed);
#endif
#ifdef BM_CLASSIFY
	{
		int nc = xtc_ncpus();
		int dd, nd = 0, cc;
		if (nc < 1) nc = 1;
		if (nc > BM_CLS_MAXCORES) nc = BM_CLS_MAXCORES;
		bm->cls_ncores = nc;
		/* domain count = distinct NUMA nodes over the cpus, capped. */
		for (cc = 0; cc < nc; cc++) {
			int d = bm_cls_domain_of_cpu(cc);
			if (d + 1 > nd) nd = d + 1;
		}
		if (nd < 1) nd = 1;
		if (nd > BM_CLS_MAXDOM) nd = BM_CLS_MAXDOM;
		bm->cls_ndom = nd;
		for (dd = 0; dd < nd; dd++)
			bm->cls_agg[dd] = calloc(BM_CLS_SLOTS, sizeof(uint32_t));
	}
#endif
	bm->lsn_off = opts->lsn_off;       /* -1 disables page-LSN handling */
	bm->cksum_off = -1;                /* -1: no page checksum */
	if (opts->cksum_off >= 0 && opts->cksum != NULL &&
	    (uint32_t)opts->cksum_off + 8u <= opts->page_size &&
	    opts->page_size >= BM_SUPER_CK_MIN) {
		bm->cksum_off = opts->cksum_off;
		bm->cksum = opts->cksum;
	}
	xtc_atomic_store_u64(&bm->cur_lsn, 0, xtc_mo_relaxed);
	bm->wal_flush = NULL;
	bm->wal_ctx = NULL;
	(void)pthread_mutex_init(&bm->free_mu, NULL);
	(void)pthread_mutex_init(&bm->pf_mu, NULL);
	(void)pthread_mutex_init(&bm->pid_mu, NULL);
	(void)pthread_mutex_init(&bm->xf_mu, NULL);

	bm->fd = open(opts->path ? opts->path : "/tmp/sqlxtc-bm.tmp", O_CLOEXEC |
	    (opts->reopen ? (O_RDWR | O_CREAT) : (O_RDWR | O_CREAT | O_TRUNC)), 0644);
	if (bm->fd < 0) { xtc_free(bm); return XTC_E_INVAL; }
	/* Held for the late writes of a killed process (wal.c, "Late
	 * writes"): sx_storage_open waits for its exclusive lock. */
	(void)flock(bm->fd, LOCK_SH | LOCK_NB);

	bm->direct = opts->direct ? 1 : 0;
	bm->adaptive_writeback = opts->adaptive_writeback ? 1 : 0;
	/* Pages and offsets are page_size-aligned, so the main store meets
	 * the direct-I/O contract; the double-write file stays buffered (its
	 * records carry unaligned headers).  A file system without direct
	 * I/O leaves the store buffered. */
	if (bm->direct)
		(void)xtc_fs_set_direct(bm->fd, 1);

	/* Double-write area: a sibling "<path>.dwb" file.  Off unless
	 * requested (it costs an fsync per flush). */
	bm->dw_fd = -1;
	bm->dw_slots = BM_DW_SLOTS;
	bm->dw_next = 0;
	xtc_atomic_store_u64(&bm->dw_seq, 0, xtc_mo_seq_cst);
	xtc_atomic_store_u64(&bm->s_dw_repaired, 0, xtc_mo_seq_cst);
	(void)pthread_mutex_init(&bm->dw_mu, NULL);
	if (opts->double_write) {
		char dwpath[1024];
		const char *base = opts->path ? opts->path : "/tmp/sqlxtc-bm.tmp";
		if (snprintf(dwpath, sizeof dwpath, "%s.dwb", base) < (int)sizeof dwpath) {
			bm->dw_fd = open(dwpath,
			    opts->reopen ? (O_RDWR | O_CREAT) : (O_RDWR | O_CREAT | O_TRUNC),
			    0644);
			/* On reopen, repair the main file from the ring before the
			 * B-tree reads any page. */
			if (bm->dw_fd >= 0 && opts->reopen)
				dw_recover(bm);
		}
	}

	/* bm_frame is _Alignas(BM_CACHELINE) (descriptor split, Invariant 2),
	 * so the array base must be cache-line aligned or element 0 is
	 * misaligned (UBSan trap; also defeats the split).  xtc_aligned_alloc
	 * does not zero, so memset the array (the atomic fields rely on a
	 * zero initial state -- BM_FREE == 0, pin 0, etc.).  Pair with
	 * xtc_aligned_free everywhere. */
	if ((bm->frames = xtc_aligned_alloc(BM_CACHELINE,
	    (size_t)bm->n_frames * sizeof *bm->frames)) == NULL)
		{ close(bm->fd); xtc_free(bm); return XTC_E_NOMEM; }
	memset(bm->frames, 0, (size_t)bm->n_frames * sizeof *bm->frames);
	if ((rc = pool_map(bm, opts)) != XTC_OK) {
		xtc_aligned_free(bm->frames); close(bm->fd); xtc_free(bm); return rc;
	}
	for (i = 0; i < bm->n_frames; i++) {
		bm->frames[i].page = pool_page(bm, i);
		if ((rc = xtc_arwlock_create(&bm->frames[i].latch)) != XTC_OK) {
			pool_unmap(bm); xtc_aligned_free(bm->frames);
			close(bm->fd); xtc_free(bm); return rc;
		}
		free_push(bm, &bm->frames[i]);
	}
	/* page table: next pow2 >= 2*n_frames */
	bm->nbucket = 16;
	while (bm->nbucket < bm->n_frames * 2u) bm->nbucket <<= 1;
	if ((bm->ht_locks = xtc_calloc(BM_HT_STRIPES, sizeof *bm->ht_locks))
	    == NULL) {
		pool_unmap(bm); xtc_aligned_free(bm->frames);
		close(bm->fd); xtc_free(bm); return XTC_E_NOMEM;
	}
	for (i = 0; i < (int)BM_HT_STRIPES; i++)
		(void)pthread_mutex_init(&bm->ht_locks[i].m, NULL);
	if ((bm->buckets = xtc_calloc(bm->nbucket, sizeof *bm->buckets))
	    == NULL) {
		xtc_free(bm->ht_locks);
		pool_unmap(bm); xtc_aligned_free(bm->frames);
		close(bm->fd); xtc_free(bm); return XTC_E_NOMEM;
	}
	bm->next_pid = 1;          /* pid 0 reserved as "none" / superblock */
	bm->free_pids = NULL;      /* page-id reclaim freelist (grown on demand) */
	bm->free_pids_n = 0;
	bm->free_pids_cap = 0;
	xtc_atomic_store_u64(&bm->s_freed, 0, xtc_mo_relaxed);
	xtc_atomic_store_u64(&bm->s_reissued, 0, xtc_mo_relaxed);
	xtc_atomic_store_i32(&bm->pre_busy, 0, xtc_mo_relaxed);
#if defined(__linux__)
	xtc_atomic_store_i32(&bm->pre_on, 1, xtc_mo_relaxed);
#else
	xtc_atomic_store_i32(&bm->pre_on, 0, xtc_mo_relaxed);
#endif
	if (opts->reopen) {
		/* Resume page-id allocation past the file's existing pages
		 * (page 0 is the superblock; data pages are 1..N-1).  A tail a
		 * crash left preallocated is skipped: never-written ids. */
		off_t end = lseek(bm->fd, 0, SEEK_END);
		if (end > 0) {
			bm_pid_t n = (bm_pid_t)(end / (off_t)bm->page_size);
			xtc_atomic_store_u64(&bm->wr_end, (uint64_t)end,
			    xtc_mo_relaxed);
			xtc_atomic_store_u64(&bm->pre_end, (uint64_t)end,
			    xtc_mo_relaxed);
			if (n > bm->next_pid) bm->next_pid = n;
			/* The page ids a clean close left free (fl_save). */
			freelist_load(bm, n);
		}
	}
	*out = bm;
	return XTC_OK;
}

int
bm_truncate(bm_t *bm)
{
	int rc;

	if (bm == NULL)
		return XTC_E_INVAL;
	(void)pthread_mutex_lock(&bm->pid_mu);
	bm->next_pid = 1;
	bm->free_pids_n = 0;
	bm->quar_pids_n = 0;
	if (bm->quar_set != NULL)
		memset(bm->quar_set, 0, bm->quar_set_cap * sizeof *bm->quar_set);
	bm->quar_set_n = 0;
	bm->s_fl_loaded = 0;
	bm->s_fl_pages = 0;
	(void)pthread_mutex_unlock(&bm->pid_mu);
	xtc_atomic_store_u64(&bm->wr_end, 0, xtc_mo_relaxed);
	xtc_atomic_store_u64(&bm->pre_end, 0, xtc_mo_relaxed);
	/* A superblock the owner read and refused is gone with the file. */
	xtc_atomic_store_u64(&bm->s_cksum_bad, 0, xtc_mo_relaxed);
	xtc_atomic_store_u64(&bm->cksum_bad_pid, 0, xtc_mo_relaxed);
	while ((rc = ftruncate(bm->fd, 0)) != 0 && errno == EINTR)
		;
	return rc == 0 ? XTC_OK : XTC_E_IO;
}

void
bm_destroy(bm_t *bm)
{
	if (bm == NULL) return;
	bm_provider_stop(bm);
	bm_trickler_stop(bm);
	if (bm->fd >= 0) {
		pf_trim(bm);
		close(bm->fd);
	}
	if (bm->dw_fd >= 0) close(bm->dw_fd);
	(void)pthread_mutex_destroy(&bm->dw_mu);
	if (bm->xfd != NULL) {
		uint32_t i;
		for (i = 1; i <= 0xFFFFu; i++)
			if (bm->xfd[i] > 0)
				close(bm->xfd[i] - 1);
		xtc_free(bm->xfd);
	}
	(void)pthread_mutex_destroy(&bm->xf_mu);
	if (bm->frames != NULL) {
		uint32_t i;
		for (i = 0; i < bm->n_frames; i++)
			xtc_arwlock_destroy(bm->frames[i].latch);
	}
	(void)pthread_mutex_destroy(&bm->free_mu);
	(void)pthread_mutex_destroy(&bm->pf_mu);
	(void)pthread_mutex_destroy(&bm->pid_mu);
	{
		uint32_t i;
		for (i = 0; i < BM_HT_STRIPES; i++)
			(void)pthread_mutex_destroy(&bm->ht_locks[i].m);
	}
	xtc_free(bm->ht_locks);
	xtc_free(bm->buckets);
	xtc_free(bm->free_pids);
	xtc_free(bm->quar_pids);
	xtc_free(bm->quar_set);
#ifdef BM_CLASSIFY
	{
		int k;
		for (k = 0; k < bm->cls_ncores; k++)
			free(bm->cls_sketch[k]);
		for (k = 0; k < bm->cls_ndom; k++)
			free(bm->cls_agg[k]);
	}
#endif
	pool_unmap(bm);
	xtc_aligned_free(bm->frames);
	xtc_free(bm);
}

/* ---- extra files (bm_file_attach) ---- */

static int drop_resident(bm_t *bm, bm_pid_t pid);

/* An attached file's open or close, run off the loop (xtc_blocking_run;
 * inline off a loop) so a fiber parks instead of blocking its thread. */
struct bm_xf_job {
	const char *path;           /* open: the file; NULL: close fd */
	int         fd;
	int         err;            /* the open's errno */
};

static int
bm_xf_io(void *arg)
{
	struct bm_xf_job *j = arg;

	if (j->path == NULL)
		return close(j->fd);
	j->fd = open(j->path, O_RDONLY);
	j->err = j->fd < 0 ? errno : 0;
	return j->fd < 0 ? -1 : 0;
}

static int
bm_xf_run(struct bm_xf_job *j)
{
	int rc, res = -1;

	while ((rc = xtc_blocking_run(bm_xf_io, j, &res)) == XTC_E_AGAIN)
		xtc_yield();
	return rc == XTC_OK ? res : -1;
}

int
bm_file_attach(bm_t *bm, uint16_t file, const char *path)
{
	struct bm_xf_job j;
	int32_t *x;
	int rc = XTC_OK;

	if (bm == NULL || file == 0 || path == NULL)
		return XTC_E_INVAL;
	j.path = path;
	j.fd = -1;
	j.err = 0;
	if (bm_xf_run(&j) != 0)              /* does not open */
		return j.err != 0 ? XTC_E_SYS(j.err) : XTC_E_IO;
	(void)pthread_mutex_lock(&bm->xf_mu);
	x = bm->xfd;
	if (x == NULL) {
		/* One slot per possible file number: 256 KiB, once. */
		if ((x = xtc_calloc(0x10000u, sizeof *x)) == NULL) {
			(void)pthread_mutex_unlock(&bm->xf_mu);
			j.path = NULL;
			(void)bm_xf_run(&j);
			return XTC_E_NOMEM;
		}
		xtc_atomic_store_ptr(&bm->xfd, x, xtc_mo_release);
	}
	if (xtc_atomic_load_i32(&x[file], xtc_mo_relaxed) != 0) {
		rc = XTC_E_INVAL;            /* already attached */
	} else {
		xtc_atomic_store_i32(&x[file], j.fd + 1, xtc_mo_release);
		j.fd = -1;
	}
	(void)pthread_mutex_unlock(&bm->xf_mu);
	if (j.fd >= 0) {
		j.path = NULL;
		(void)bm_xf_run(&j);
	}
	return rc;
}

int
bm_file_detach(bm_t *bm, uint16_t file)
{
	struct bm_xf_job j;
	uint32_t i;
	int32_t v;

	if (bm == NULL || file == 0 || bm->xfd == NULL)
		return XTC_E_INVAL;
	(void)pthread_mutex_lock(&bm->xf_mu);
	v = xtc_atomic_load_i32(&bm->xfd[file], xtc_mo_relaxed);
	if (v == 0) {
		(void)pthread_mutex_unlock(&bm->xf_mu);
		return XTC_E_INVAL;
	}
	/* Unattached first, so a stray fix fails instead of loading. */
	xtc_atomic_store_i32(&bm->xfd[file], 0, xtc_mo_release);
	(void)pthread_mutex_unlock(&bm->xf_mu);
	/* Drop the file's resident frames unwritten: its pages are gone
	 * with it, and a frame left behind would answer for the same file
	 * number once another file is attached under it. */
	for (i = 0; i < bm->n_frames; i++) {
		bm_pid_t pid = xtc_atomic_load_u64(&bm->frames[i].pid,
		    xtc_mo_acquire);
		if (pid != BM_PID_NONE && BM_PID_FILE(pid) == file)
			(void)drop_resident(bm, pid);
	}
	j.path = NULL;
	j.fd = v - 1;
	(void)bm_xf_run(&j);
	return XTC_OK;
}

/* ---- quarantine membership set (the reclamation interlock) ----
 *
 * Open-addressing, power-of-two, linear-probe hash set keyed by pid,
 * guarded by pid_mu. Membership marks a pid retired until allocation
 * publishes its replacement, so bm_fix_pid must refuse to mint a
 * fresh frame from its dead on-disk image. Slot 0 means empty;
 * BM_PID_NONE is never a real data pid, so it is a safe empty marker.
 * All callers hold pid_mu. */
static int
quar_set_resize(bm_t *bm, uint32_t newcap)
{
	bm_pid_t *ns;
	uint32_t i;

	if ((ns = xtc_calloc(newcap, sizeof *ns)) == NULL)
		return XTC_E_NOMEM;
	for (i = 0; i < bm->quar_set_cap; i++) {
		bm_pid_t p = bm->quar_set[i];
		uint32_t h;
		if (p == BM_PID_NONE)
			continue;
		h = (uint32_t)(p & (newcap - 1));
		while (ns[h] != BM_PID_NONE)
			h = (h + 1) & (newcap - 1);
		ns[h] = p;
	}
	xtc_free(bm->quar_set);
	bm->quar_set = ns;
	bm->quar_set_cap = newcap;
	return XTC_OK;
}

/* Add `pid` to the quarantine set.  Returns XTC_OK or XTC_E_NOMEM (the
 * caller then leaks the page rather than mis-reclaiming it). */
static int
quar_set_add(bm_t *bm, bm_pid_t pid)
{
	uint32_t h;

	/* Keep the load factor under 1/2 so linear probing stays cheap. */
	if ((bm->quar_set_n + 1u) * 2u > bm->quar_set_cap) {
		uint32_t newcap = bm->quar_set_cap ? bm->quar_set_cap * 2u : 64u;
		if (quar_set_resize(bm, newcap) != XTC_OK)
			return XTC_E_NOMEM;
	}
	h = (uint32_t)(pid & (bm->quar_set_cap - 1));
	while (bm->quar_set[h] != BM_PID_NONE) {
		if (bm->quar_set[h] == pid)
			return XTC_OK;       /* already a member */
		h = (h + 1) & (bm->quar_set_cap - 1);
	}
	bm->quar_set[h] = pid;
	bm->quar_set_n++;
	return XTC_OK;
}

/* Test membership.  Caller holds pid_mu. */
static int
quar_set_has(bm_t *bm, bm_pid_t pid)
{
	uint32_t h;

	if (bm->quar_set_cap == 0 || bm->quar_set_n == 0)
		return 0;
	h = (uint32_t)(pid & (bm->quar_set_cap - 1));
	while (bm->quar_set[h] != BM_PID_NONE) {
		if (bm->quar_set[h] == pid)
			return 1;
		h = (h + 1) & (bm->quar_set_cap - 1);
	}
	return 0;
}

/* Remove a retired pid only after publishing its new incarnation.
 * Reinsert the following probe cluster so removing an entry does not
 * turn a collision into a false miss. Caller holds pid_mu. */
static void
quar_set_remove(bm_t *bm, bm_pid_t pid)
{
	uint32_t h, next, dst, mask;
	bm_pid_t p;

	if (bm->quar_set_n == 0)
		return;
	mask = bm->quar_set_cap - 1;
	h = (uint32_t)(pid & mask);
	while (bm->quar_set[h] != BM_PID_NONE && bm->quar_set[h] != pid)
		h = (h + 1) & mask;
	if (bm->quar_set[h] == BM_PID_NONE)
		return;
	bm->quar_set[h] = BM_PID_NONE;
	bm->quar_set_n--;
	for (next = (h + 1) & mask; bm->quar_set[next] != BM_PID_NONE;
	    next = (next + 1) & mask) {
		p = bm->quar_set[next];
		bm->quar_set[next] = BM_PID_NONE;
		dst = (uint32_t)(p & mask);
		while (bm->quar_set[dst] != BM_PID_NONE)
			dst = (dst + 1) & mask;
		bm->quar_set[dst] = p;
	}
}

/* True iff `pid` is retired (quarantined OR awaiting republication). */
static int
pid_is_quarantined(bm_t *bm, bm_pid_t pid)
{
	int r;
	(void)pthread_mutex_lock(&bm->pid_mu);
	r = quar_set_has(bm, pid);
	(void)pthread_mutex_unlock(&bm->pid_mu);
	return r;
}

static bm_pid_t
next_pid(bm_t *bm)
{
	bm_pid_t p;
	(void)pthread_mutex_lock(&bm->pid_mu);
	if (bm->free_pids_n > 0) {
		/* Reissue a reclaimed page id before growing the file. */
		p = bm->free_pids[--bm->free_pids_n];
		xtc_atomic_fetch_add_u64(&bm->s_reissued, 1, xtc_mo_relaxed);
	} else {
		p = bm->next_pid++;
	}
	(void)pthread_mutex_unlock(&bm->pid_mu);
	return p;
}

/* Finish reclaiming a doomed frame: it was removed from the page table
 * by drop_resident while a worker held a pin, so it could not be freed
 * then.  The LAST unpin (here, or the deferred path) reserves it and
 * returns it to the pool.  The frame was already removed from the table
 * and its resident count decremented at drop time, so this only flips
 * the pin reservation and pushes it onto the free list -- it must NOT
 * touch the table (a reissued pid may already name a DIFFERENT live
 * frame in the same bucket). */
static void
finish_doomed_drop(bm_t *bm, bm_frame_t *f)
{
	if (!try_reserve(f))
		return;               /* still pinned, or another path took it */
	/* A competing finalizer may have completed and recycled f while
	 * this caller was delayed. Never free that new incarnation. */
	if (!xtc_atomic_load_i32(&f->doomed, xtc_mo_acquire)) {
		release_reservation(f);
		return;
	}
	xtc_atomic_store_i32(&f->doomed, 0, xtc_mo_release);
	xtc_atomic_store_i32(&f->dirty, 0, xtc_mo_release);
	free_push(bm, f);             /* free-list sentinel stays -1 */
	xtc_atomic_fetch_sub_u64(&bm->pending_pid_drops, 1, xtc_mo_release);
}

/*
 * Drop a resident frame for `pid`, bypassing the writeback path: the
 * page is being reclaimed, so its contents are dead and must NOT be
 * flushed (a flush could resurrect stale bytes under a reissued id).
 * Removes the page-table entry under the bucket's stripe lock so no
 * new fixer can find it.
 *
 * Take a pin before unlinking and marking doomed. Releasing our pin
 * either completes the drop immediately or leaves it to the last
 * existing owner. No bucket lock spans a wait for another pin to drain;
 * an eviction reservation is retried outside the lock. The page is
 * gone from the table on return, so a subsequent fix sees a
 * miss -- and because the pid is now quarantined (the caller added it
 * before calling here), that miss returns XTC_E_AGAIN rather than
 * loading the dead image into a phantom frame.
 *
 * Returns 1 if a resident frame was found (dropped or doomed), 0 if the
 * page was not resident.
 */
static int
drop_resident(bm_t *bm, bm_pid_t pid)
{
	uint32_t b = bm_bucket(bm, pid);
	pthread_mutex_t *lk = ht_lock(bm, b);
	bm_frame_t *f, *cur, *prev;

retry:
	(void)pthread_mutex_lock(lk);
	/* Also invalidate an in-flight load when the freed pid has no
	 * resident frame. Quarantine may drain before that load returns. */
	bm->ht_locks[b & (BM_HT_STRIPES - 1)].generation++;
	for (f = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_seq_cst);
	     f != NULL; f = xtc_atomic_load_ptr(&f->hnext, xtc_mo_seq_cst))
		if (xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst) == pid)
			break;
	if (f == NULL) {
		(void)pthread_mutex_unlock(lk);
		return 0;
	}
	/* Acquire our own pin before unlinking. If an evictor owns the
	 * reservation, let it remove the frame and retry outside the lock.
	 * A reservation is NOT a live pin with a future last-unpin event. */
	if (!try_pin(f)) {
		(void)pthread_mutex_unlock(lk);
		xtc_yield();
		goto retry;
	}
	/* Dead page: never flush it (a flush under a reissued id would
	 * resurrect stale bytes). */
	xtc_atomic_store_i32(&f->dirty, 0, xtc_mo_release);
	/* Remove from the table under the bucket lock so no NEW fixer (which
	 * looks up under the same lock) can reach this frame again; release
	 * store so the lock-free fast path stops seeing it too (an in-flight
	 * fast-path walk that already reached f is caught by its post-pin
	 * pid recheck; see ht_lookup_pin_fast). */
	prev = NULL;
	cur = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_relaxed);
	while (cur != NULL) {
		bm_frame_t *next =
		    xtc_atomic_load_ptr(&cur->hnext, xtc_mo_relaxed);
		if (cur == f) {
			if (prev == NULL)
				xtc_atomic_store_ptr(&bm->buckets[b], next,
				    xtc_mo_release);
			else
				xtc_atomic_store_ptr(&prev->hnext, next,
				    xtc_mo_release);
			break;
		}
		prev = cur;
		cur = next;
	}
	xtc_atomic_fetch_sub_u64(&bm->resident, 1, xtc_mo_relaxed);
	/* Our pin closes the last-unpin window while installing doomed.
	 * Only the final unpin owns completion, never a delayed drop-side
	 * finalizer acting on a recycled incarnation. */
	xtc_atomic_fetch_add_u64(&bm->pending_pid_drops, 1, xtc_mo_relaxed);
	xtc_atomic_store_i32(&f->doomed, 1, xtc_mo_release);
	(void)pthread_mutex_unlock(lk);
	unpin_frame(bm, f);
	return 1;
}

/* Mark a frame dirty and, on the clean->dirty edge, stamp its page LSN
 * and recLSN.  Shared by bm_unfix (the normal release) and bm_predirty
 * (a latch-held early stamp so the SMO can log the exact bytes that will
 * be written).  Idempotent: the stamp happens only on the first
 * transition, so a re-mark of an already-dirty page keeps its recLSN. */
static void
mark_dirty_edge(bm_t *bm, bm_frame_t *frame)
{
	/* A frame of a file other than 0 (a run) is read-only: refuse the
	 * edge, so it is never double-written or written back. */
	if (BM_PID_FILE(xtc_atomic_load_u64(&frame->pid, xtc_mo_acquire)) !=
	    0) {
		xtc_atomic_fetch_add_u64(&bm->ro_dirty, 1, xtc_mo_relaxed);
		return;
	}
	/* Stamp the dirtying order on the clean -> dirty edge, so the
	 * trickler can write oldest dirt first (a recLSN proxy). */
	if (xtc_atomic_exchange_i32(&frame->dirty, 1, xtc_mo_acq_rel) == 0) {
		xtc_atomic_store_u64(&frame->dirty_seq,
		    xtc_atomic_fetch_add_u64(&bm->dirty_clock, 1,
		        xtc_mo_relaxed),
		    xtc_mo_seq_cst);
		/* ARIES page LSN: stamp the change's log LSN onto the page.
		 * The engine supplies it via bm_set_lsn before the mutation.
		 * Skip page 0 (the superblock is not a btnode). */
		if (bm->lsn_off >= 0 &&
		    xtc_atomic_load_u64(&frame->pid, xtc_mo_seq_cst) != 0) {
			uint64_t lsn =
			    xtc_atomic_load_u64(&bm->cur_lsn, xtc_mo_relaxed);
			memcpy((uint8_t *)frame->page + bm->lsn_off,
			    &lsn, sizeof lsn);
			/* recLSN: the LSN of the change that first dirtied
			 * this page; the log is durable-needed up to here. */
			xtc_atomic_store_u64(&frame->rec_lsn, lsn,
			    xtc_mo_relaxed);
		}
	}
}

/* Release ownership without recording an access (writeback is not a hit). */
#ifndef BM_UNPIN_TEST_HOOK
#define BM_UNPIN_TEST_HOOK(frame) ((void)0)
#endif
static void
unpin_frame(bm_t *bm, bm_frame_t *frame)
{
	int prev;

	prev = xtc_atomic_fetch_sub_i32(&frame->pin, 1, xtc_mo_acq_rel);
	BM_UNPIN_TEST_HOOK(frame);
	/* Deferred reclamation: if this was the LAST pin (prev == 1, so the
	 * count is now 0) and the frame was doomed by a concurrent
	 * bm_free_pid (page reclaimed while we held the pin), complete the
	 * pin-safe drop now -- the frame is already out of the page table,
	 * so this just returns it to the pool. finish_doomed_drop's
	 * reservation arbitrates against an evictor handing off a doomed
	 * frame; drop_resident releases its own pin through this path. */
	if (prev == 1 && xtc_atomic_load_i32(&frame->doomed, xtc_mo_acquire))
		finish_doomed_drop(bm, frame);
}

void
bm_unfix(bm_t *bm, bm_frame_t *frame, int mark_dirty)
{
	if (frame == NULL) return;
	if (mark_dirty)
		mark_dirty_edge(bm, frame);
	xtc_atomic_store_i32(&frame->ref, 1, xtc_mo_relaxed);
	unpin_frame(bm, frame);
}

void
bm_unlatch_dirty(bm_t *bm, bm_frame_t *frame, int mark_dirty)
{
	if (frame == NULL) return;
	/* The edge under the latch: it stamps the page LSN into the page,
	 * and the latch is what keeps another writer from stamping the same
	 * field at the same moment. */
	if (mark_dirty)
		mark_dirty_edge(bm, frame);
	bm_unlatch(frame);
	xtc_atomic_store_i32(&frame->ref, 1, xtc_mo_relaxed);
	unpin_frame(bm, frame);
}

void
bm_predirty(bm_t *bm, bm_frame_t *frame)
{
	bm_pid_t pid;

	if (bm == NULL || frame == NULL)
		return;
	/*
	 * A structure modification is about to log this page's after-image
	 * (physiological redo), so the image must carry the SMO's LSN.
	 * Unlike the clean->dirty edge -- which stamps only the FIRST
	 * dirtying change's LSN (the recLSN) -- stamp cur_lsn UNCONDITIONALLY
	 * here: an SMO page is typically already dirty (just allocated, or
	 * modified by the triggering insert), and its page LSN must advance
	 * to the latest change folded into the image, or recovery's page-LSN
	 * gate would refuse a newer image.  Then take the normal dirty edge
	 * so recLSN/dirty bookkeeping is set if this is the first touch.
	 * A run frame (file != 0) is read-only: its bytes are not stamped,
	 * and the edge only counts the refusal.
	 */
	pid = xtc_atomic_load_u64(&frame->pid, xtc_mo_seq_cst);
	if (bm->lsn_off >= 0 && pid != 0 && BM_PID_FILE(pid) == 0) {
		uint64_t lsn =
		    xtc_atomic_load_u64(&bm->cur_lsn, xtc_mo_relaxed);
		memcpy((uint8_t *)frame->page + bm->lsn_off, &lsn, sizeof lsn);
	}
	mark_dirty_edge(bm, frame);
}

void
bm_set_lsn(bm_t *bm, uint64_t lsn)
{
	xtc_atomic_store_u64(&bm->cur_lsn, lsn, xtc_mo_relaxed);
}

uint64_t
bm_get_lsn(bm_t *bm)
{
	return bm == NULL ? 0 :
	                    xtc_atomic_load_u64(&bm->cur_lsn, xtc_mo_relaxed);
}

void
bm_set_double_write(bm_t *bm, int on)
{
	if (bm != NULL)
		bm->dw_off = on ? 0 : 1;
}

void
bm_set_wal_flush(bm_t *bm, int (*flush)(void *ctx, uint64_t lsn), void *ctx)
{
	bm->wal_flush = flush;
	bm->wal_ctx = ctx;
}

int
bm_apply_page_image(bm_t *bm, bm_pid_t pid, const void *image, uint32_t image_len)
{
	bm_frame_t *f;
	uint64_t on_disk, in_image;
	int rc;

	if (bm == NULL || image == NULL || bm->lsn_off < 0 ||
	    image_len != bm->page_size)
		return XTC_E_INVAL;
	if ((rc = bm_fix_pid(bm, pid, &f)) != XTC_OK)
		return rc;
	bm_latch_exclusive(f);
	memcpy(&on_disk, (uint8_t *)bm_page(f) + bm->lsn_off, sizeof on_disk);
	memcpy(&in_image, (const uint8_t *)image + bm->lsn_off, sizeof in_image);
	if (in_image > on_disk) {
		memcpy(bm_page(f), image, bm->page_size);   /* redo this page */
		/* The dirty edge stamps page_lsn = cur_lsn; point it at the
		 * image's own LSN so the stamp preserves it. */
		xtc_atomic_store_u64(&bm->cur_lsn, in_image, xtc_mo_relaxed);
		bm_unlatch_dirty(bm, f, 1);                  /* dirty: write it back */
		return 1;
	}
	bm_unlatch(f);
	bm_unfix(bm, f, 0);                                  /* already current */
	return 0;
}

int
bm_apply_page_image_at(bm_t *bm, bm_pid_t pid, const void *image,
    uint32_t image_len, uint64_t apply_lsn)
{
	bm_frame_t *f;
	uint64_t on_disk;
	int rc;

	if (bm == NULL || image == NULL || bm->lsn_off < 0 ||
	    image_len != bm->page_size)
		return XTC_E_INVAL;
	if ((rc = bm_fix_pid(bm, pid, &f)) != XTC_OK)
		return rc;
	bm_latch_exclusive(f);
	memcpy(&on_disk, (uint8_t *)bm_page(f) + bm->lsn_off, sizeof on_disk);
	if (apply_lsn > on_disk) {
		memcpy(bm_page(f), image, bm->page_size);   /* redo this page */
		/* Stamp the page LSN field = the record's LSN so a re-run gates
		 * to a no-op and the write-ahead hook flushes through a real,
		 * durable WAL LSN.  Also point cur_lsn there so the dirty edge
		 * preserves it. */
		memcpy((uint8_t *)bm_page(f) + bm->lsn_off, &apply_lsn,
		    sizeof apply_lsn);
		xtc_atomic_store_u64(&bm->cur_lsn, apply_lsn, xtc_mo_relaxed);
		bm_unlatch_dirty(bm, f, 1);                  /* dirty: write it back */
		return 1;
	}
	bm_unlatch(f);
	bm_unfix(bm, f, 0);                                  /* already current */
	return 0;
}

void
bm_stamp_lsn(bm_t *bm, void *page, uint64_t lsn)
{
	if (bm == NULL || page == NULL || bm->lsn_off < 0)
		return;
	memcpy((uint8_t *)page + bm->lsn_off, &lsn, sizeof lsn);
}

uint64_t
bm_min_rec_lsn(bm_t *bm)
{
	uint64_t m = 0;
	int seen = 0;
	uint32_t i;

	if (bm == NULL)
		return 0;
	/* The oldest recLSN among dirty pages: the log before it describes
	 * only changes already on the data file, so it can be truncated.
	 * 0 means no page is dirty (no constraint from the pool). */
	for (i = 0; i < bm->n_frames; i++) {
		bm_frame_t *f = &bm->frames[i];
		if (xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire)) {
			uint64_t r =
			    xtc_atomic_load_u64(&f->rec_lsn, xtc_mo_relaxed);
			if (!seen || r < m) { m = r; seen = 1; }
		}
	}
	return seen ? m : 0;
}

int
bm_alloc_pid(bm_t *bm, bm_frame_t **out_frame, bm_pid_t *out_pid)
{
	bm_frame_t *f, *dup;
	if (bm == NULL || out_frame == NULL) return XTC_E_INVAL;
	if ((f = get_free_frame(bm)) == NULL) return XTC_E_RESOURCE;
	/* A new page in this frame: bump the version (+2, stays even) before
	 * the pid and the zeroed bytes, as the load path does, so a pin-free
	 * reader (bm_fix_pid_nopin + bm_read_valid) that sampled it before
	 * the reuse fails validation.  The pid can be the SAME one (the
	 * freelist reissues it into the same frame), so the pid recheck
	 * alone does not catch it (test_bm_reuse_version). */
	xtc_atomic_fetch_add_u64(&f->version, 2, xtc_mo_release);
	xtc_atomic_store_u64(&f->pid, next_pid(bm), xtc_mo_release);
	xtc_atomic_store_i32(&f->dirty, 1, xtc_mo_relaxed);
	xtc_atomic_store_i32(&f->io_busy, 0, xtc_mo_relaxed);
	xtc_atomic_store_i32(&f->doomed, 0, xtc_mo_relaxed);
	memset(f->page, 0, bm->page_size);
	xtc_atomic_store_u8(&f->state, BM_HOT, xtc_mo_release);
	/* Keep the free-list sentinel until initialization is complete. */
	xtc_atomic_store_i32(&f->pin, 1, xtc_mo_release);
	/*
	 * Publish with dedup under the bucket lock.  Under the quarantine
	 * invariant the reissued pid has no resident frame, so the common
	 * path publishes f cleanly (dup == NULL).  If a frame somehow still
	 * maps the pid, reuse it instead of publishing a second -- reinit it
	 * as the fresh page and return f to the pool.  This keeps the page
	 * table strictly single-valued: no pid ever names two frames.
	 */
	dup = ht_insert_alloc(bm, f);
	if (dup != NULL) {
		/* Reinitialised in place: a new version for a pin-free reader
		 * (it is pinned, so +2 keeps it even and never looks like a
		 * writer's odd hold). */
		xtc_atomic_fetch_add_u64(&dup->version, 2, xtc_mo_release);
		xtc_atomic_store_i32(&dup->dirty, 1, xtc_mo_relaxed);
		xtc_atomic_store_i32(&dup->doomed, 0, xtc_mo_relaxed);
		memset(dup->page, 0, bm->page_size);
		xtc_atomic_store_u8(&dup->state, BM_HOT, xtc_mo_release);
		free_push(bm, f);          /* spare frame back to the pool */
		if (out_pid)
			*out_pid =
			    xtc_atomic_load_u64(&dup->pid, xtc_mo_seq_cst);
		*out_frame = dup;
		return XTC_OK;
	}
	xtc_atomic_fetch_add_u64(&bm->resident, 1, xtc_mo_relaxed);
	if (out_pid)
		*out_pid = xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst);
	*out_frame = f;
	return XTC_OK;
}

int
bm_free_pid(bm_t *bm, bm_pid_t pid)
{
	uint32_t cap;
	int rc = XTC_OK;
	void *nb;

	if (bm == NULL || pid == BM_PID_NONE || BM_PID_FILE(pid) != 0)
		return XTC_E_INVAL;     /* only the page file reissues ids */
	/*
	 * Quarantine the id BEFORE dropping its frame.  The membership set
	 * is the reclamation interlock: once `pid` is a member, a fix that
	 * MISSES the table refuses to mint a fresh frame from the dead
	 * on-disk image (it returns XTC_E_AGAIN) -- so the window between
	 * removing the frame from the table (in drop_resident) and a racing
	 * chaser's fix cannot produce a phantom frame.  Record it on the
	 * quar_pids list too, so the next epoch drains it to the reusable
	 * freelist.
	 */
	xtc_atomic_fetch_add_u64(&bm->pending_pid_drops, 1, xtc_mo_acq_rel);
	(void)pthread_mutex_lock(&bm->pid_mu);
	if ((rc = quar_set_add(bm, pid)) != XTC_OK) {
		(void)pthread_mutex_unlock(&bm->pid_mu);
		xtc_atomic_fetch_sub_u64(&bm->pending_pid_drops, 1,
		    xtc_mo_release);
		return rc;            /* page leaked, never double-allocated */
	}
	if (bm->quar_pids_n == bm->quar_pids_cap) {
		cap = bm->quar_pids_cap ? bm->quar_pids_cap * 2u : 64u;
		nb = xtc_realloc(bm->quar_pids,
		    (size_t)cap * sizeof *bm->quar_pids);
		if (nb == NULL) {
			(void)pthread_mutex_unlock(&bm->pid_mu);
			xtc_atomic_fetch_sub_u64(&bm->pending_pid_drops, 1,
			    xtc_mo_release);
			return XTC_E_NOMEM;   /* page leaked, never double-allocated */
		}
		bm->quar_pids = nb;
		bm->quar_pids_cap = cap;
	}
	bm->quar_pids[bm->quar_pids_n++] = pid;   /* parked, not yet reusable */
	(void)pthread_mutex_unlock(&bm->pid_mu);

	/*
	 * Now drop any resident copy: a stale resident frame for `pid` must
	 * not survive to be re-fixed once the id is reissued.  The caller
	 * has unlinked the page, so no live pointer reaches it; a worker
	 * that holds a pin from a read begun before the unlink keeps a valid
	 * pre-merge image and finishes shortly, at which point its last
	 * unpin completes the pin-safe deferred drop.
	 */
	(void)drop_resident(bm, pid);
	xtc_atomic_fetch_sub_u64(&bm->pending_pid_drops, 1, xtc_mo_release);

	xtc_atomic_fetch_add_u64(&bm->s_freed, 1, xtc_mo_relaxed);
	return XTC_OK;
}

/*
 * Move quarantined pids to the reusable stack once old frame owners have
 * completed. Called at the start of a merge under the SMO lock. This is
 * an allocation boundary, NOT permission to reload their old disk images:
 * retired membership survives until replacement-frame publication.
 */
void
bm_reclaim_quarantine(bm_t *bm)
{
	bm_pid_t *grow;
	uint32_t cap, need, i;

	if (bm == NULL)
		return;
	(void)pthread_mutex_lock(&bm->pid_mu);
	/* Defer the whole epoch while any old frame owner remains; per-pid
	 * deferral would only be needed if this measurably delays reuse.
	 * Pins include writeback: reusing its pid early lets an old disk
	 * write overwrite the new incarnation even with distinct frames. */
	if (bm->quar_pids_n == 0 ||
	    xtc_atomic_load_u64(&bm->pending_pid_drops, xtc_mo_acquire) != 0) {
		(void)pthread_mutex_unlock(&bm->pid_mu);
		return;
	}
	need = bm->free_pids_n + bm->quar_pids_n;
	if (need > bm->free_pids_cap) {
		cap = bm->free_pids_cap ? bm->free_pids_cap : 64u;
		while (cap < need)
			cap *= 2u;
		grow = xtc_realloc(bm->free_pids,
		    (size_t)cap * sizeof *bm->free_pids);
		if (grow == NULL) {
			/* Out of memory: leave them quarantined (still safe;
			 * the pages stay leaked until a later drain). */
			(void)pthread_mutex_unlock(&bm->pid_mu);
			return;
		}
		bm->free_pids = grow;
		bm->free_pids_cap = cap;
	}
	grow = bm->free_pids;
	for (i = 0; i < bm->quar_pids_n; i++)
		grow[bm->free_pids_n++] = bm->quar_pids[i];
	bm->quar_pids_n = 0;
	/* Reissuable does not mean live. Keep membership until allocation
	 * publishes the initialized replacement; otherwise a stale descent
	 * can reload the pre-merge disk image and delete an obsolete copy. */
	(void)pthread_mutex_unlock(&bm->pid_mu);
}

int
bm_fix_pid(bm_t *bm, bm_pid_t pid, bm_frame_t **out_frame)
{
	bm_frame_t *f;
	uint64_t generation;
	int ck_bad;
	if (bm == NULL || out_frame == NULL || pid == BM_PID_NONE)
		return XTC_E_INVAL;
	if (BM_PID_FILE(pid) != 0 && bm_file_fd(bm, pid) < 0)
		return XTC_E_INVAL;          /* a file that is not attached */
#ifdef BM_CLASSIFY
	/* Stage 5: feed the sharing-degree classifier at the single access
	 * choke point -- core-private sketch writes only (Invariant 1). */
	bm_cls_ensure(bm);
	bm_cls_record(bm, pid);
#endif
#ifdef BM_ACCESS_PROBE
	/* Research spike (numa-buffer-pool-design.md sharing-degree premise):
	 * observe every page access at the single choke point.  Zero-cost
	 * and absent unless the probe build defines BM_ACCESS_PROBE; a weak
	 * hook the probe program supplies.  Not part of the shipped bufmgr. */
	extern void bm_access_probe(bm_pid_t pid) __attribute__((weak));
	if (bm_access_probe)
		bm_access_probe(pid);
#endif
	for (;;) {
		/* Lock-free hit path first (no bucket-stripe mutex): this is
		 * what removes the read-scaling ceiling item 1a measured --
		 * re-pinning an already-resident (especially hot/root) frame
		 * no longer serializes every reader on that page's bucket
		 * stripe.  Falls back to the mutex-holding slow path on a
		 * genuine miss OR a raced reissue (rare; always correct
		 * either way -- see ht_lookup_pin_fast's comment). */
		if ((f = ht_lookup_pin_fast(bm, pid)) != NULL) {
			xs_ctr_add(&bm->s_hits, 1);
			*out_frame = f;
			return XTC_OK;
		}
		if ((f = ht_lookup_pin(bm, pid, &generation)) != NULL) {
			xs_ctr_add(&bm->s_hits, 1);
			*out_frame = f;
			return XTC_OK;
		}
		/* A retired pid must not reload its dead disk image, even after
		 * quarantine drains. Retry until the caller re-descends or an
		 * allocator publishes a fully initialized replacement. */
		if (pid_is_quarantined(bm, pid))
			return XTC_E_AGAIN;
		/* Load into a free frame, then publish in the table.
		 * A concurrent loader of the same pid is resolved by re-checking
		 * the table after acquiring a frame. */
		f = get_free_frame(bm);
		if (f == NULL) return XTC_E_RESOURCE;
		/* Keep free_push's pin=-1 sentinel throughout private I/O.
		 * A stale fast-path walker may still hold this frame pointer;
		 * it must not pin a same-pid reload before it is published. */
		xtc_atomic_store_u8(&f->state, BM_LOADED, xtc_mo_relaxed);
		/* Bump the frame version across a (re)load so the OLC seqlock
		 * ALSO detects a content reissue, not just an in-place write.
		 * This is what lets a PIN-FREE epoch reader
		 * (bm_fix_pid_nopin / bt_lookup_optimistic) validate safety by
		 * version alone: a frame evicted out from under it and reloaded
		 * as a different pid changes version, so bm_read_valid fails and
		 * the reader retries.  +2 keeps it even (stable) for the next
		 * reader.  Rare path (a miss), so this write to the read-mostly
		 * line is not on the hot hit path. */
		xtc_atomic_fetch_add_u64(&f->version, 2, xtc_mo_release);
		xtc_atomic_store_u64(&f->pid, pid, xtc_mo_release);
		xtc_atomic_store_i32(&f->dirty, 0, xtc_mo_relaxed);
		xtc_atomic_store_i32(&f->doomed, 0, xtc_mo_relaxed);
		xtc_atomic_store_i32(&f->io_busy, 0, xtc_mo_relaxed);
		/* A page that cannot be read is damage, as a bad checksum is:
		 * the owner must stop trusting the base (ck_fail). */
		if (do_io(bm, f->page, pid, 0) != 0) {
			free_push(bm, f);
			ck_fail(bm, pid);
			return XTC_E_IO;
		}
		/* Checked now, acted on only after the race checks below: a
		 * read that overlapped a concurrent write-back of this pid can
		 * be torn, and the generation check retries it. */
		ck_bad = bm->cksum_off >= 0 &&
		    !ck_ok(bm, f->page, pid, (uint32_t)bm->cksum_off);
		/* Publish: under the bucket's stripe lock, re-check no one beat us. */
		{
			uint32_t b = bm_bucket(bm, pid);
			pthread_mutex_t *lk = ht_lock(bm, b);
			bm_frame_t *e;
			(void)pthread_mutex_lock(lk);
			for (e = xtc_atomic_load_ptr(&bm->buckets[b],
			         xtc_mo_seq_cst);
			     e != NULL;
			     e = xtc_atomic_load_ptr(&e->hnext, xtc_mo_seq_cst))
				if (xtc_atomic_load_u64(&e->pid,
				        xtc_mo_seq_cst) == pid)
					break;
			if (e != NULL) {
				/* Lost the race; use the resident frame if we can pin it
				 * (it may be reserved for eviction -- then retry as a
				 * miss). */
				int pinned = try_pin(e);
				if (pinned &&
				    xtc_atomic_load_u8(&e->state,
				        xtc_mo_acquire) == BM_COOL)
					xtc_atomic_store_u8(&e->state, BM_HOT,
					    xtc_mo_release);
				(void)pthread_mutex_unlock(lk);
				free_push(bm, f);
				if (!pinned)
					continue;            /* being evicted: retry the lookup */
				*out_frame = e;
				xs_ctr_add(&bm->s_hits, 1);
				return XTC_OK;
			}
			/* Re-check quarantine UNDER the bucket lock: a concurrent
			 * bm_free_pid may have quarantined and dropped this pid while
			 * we were loading from disk.  Publishing now would recreate
			 * exactly the phantom frame the interlock prevents.  pid_mu
			 * nests inside the bucket lock safely (bm_free_pid releases
			 * pid_mu before taking any bucket lock, so the two never nest
			 * the other way). */
			if (pid_is_quarantined(bm, pid)) {
				(void)pthread_mutex_unlock(lk);
				free_push(bm, f);
				return XTC_E_AGAIN;
			}
			/* A competing loader may have published, modified, flushed
			 * and evicted this pid during our I/O. Absence now does NOT
			 * make our private disk image current. Mapping changes in
			 * the same stripe conservatively invalidate it (including
			 * unrelated pids); return its frame before retrying, as in
			 * the existing raced-publication path above. No stripe
			 * mutex spans I/O or a yield. */
			if (generation !=
			    bm->ht_locks[b & (BM_HT_STRIPES - 1)].generation) {
				(void)pthread_mutex_unlock(lk);
				free_push(bm, f);
				xtc_yield();
				continue;
			}
			/* The image on disk is damaged: never publish it. */
			if (ck_bad) {
				(void)pthread_mutex_unlock(lk);
				free_push(bm, f);
				ck_fail(bm, pid);
				return XTC_E_IO;
			}
			/* Establish ownership/state before bucket publication. */
			xtc_atomic_store_u8(&f->state,
			    bm->scan_resist ? BM_COOL : BM_HOT, xtc_mo_relaxed);
			xtc_atomic_store_i32(&f->pin, 1, xtc_mo_release);
			/* Publish: f->pid was stored before this (see above), and
			 * the release store on the bucket head orders it before any
			 * lock-free reader can observe f (ht_lookup_pin_fast). */
			xtc_atomic_store_ptr(&f->hnext,
			    xtc_atomic_load_ptr(&bm->buckets[b],
			        xtc_mo_relaxed),
			    xtc_mo_seq_cst);
			xtc_atomic_store_ptr(&bm->buckets[b], f,
			    xtc_mo_release);
			BM_PUBLISH_TEST_HOOK(bm, f);
			bm->ht_locks[b & (BM_HT_STRIPES - 1)].generation++;
			/* Do not overwrite pin after publication: a lock-free fixer
			 * may already have incremented it. */
			(void)pthread_mutex_unlock(lk);
		}
		xtc_atomic_fetch_add_u64(&bm->resident, 1, xtc_mo_relaxed);
		xtc_atomic_fetch_add_u64(&bm->s_loads, 1, xtc_mo_relaxed);
		*out_frame = f;
		return XTC_OK;
	}
}

void *
bm_page(bm_frame_t *frame) { return frame ? frame->page : NULL; }

bm_pid_t
bm_frame_pid(const bm_frame_t *frame)
{
	return frame ? xtc_atomic_load_u64(&frame->pid, xtc_mo_seq_cst) :
	               BM_PID_NONE;
}

/*
 * Debug probe (the reclamation-race oracle).  Scans every page-table
 * bucket and returns the number of pids that map MORE than one resident
 * frame -- which must always be zero: a single pid naming two frames is
 * exactly the reclamation race the interlock prevents (a fix would then
 * hand divergent page copies to different callers).  Takes each stripe
 * lock in turn (every bucket guarded by its stripe), so it observes a
 * consistent per-bucket view; cross-bucket it is a best-effort scan,
 * but a pid hashes to exactly one bucket, so a duplicate is always
 * visible within the one bucket it would land in.  Intended only for
 * tests (assert the return is 0); cheap enough to call between rounds.
 */
uint32_t
bm_dbg_dup_pid(bm_t *bm)
{
	uint32_t b, dups = 0;

	if (bm == NULL)
		return 0;
	for (b = 0; b < bm->nbucket; b++) {
		pthread_mutex_t *lk = ht_lock(bm, b);
		bm_frame_t *f, *g;

		(void)pthread_mutex_lock(lk);
		for (f = xtc_atomic_load_ptr(&bm->buckets[b], xtc_mo_seq_cst);
		     f != NULL;
		     f = xtc_atomic_load_ptr(&f->hnext, xtc_mo_seq_cst)) {
			int seen = 0;
			for (g = xtc_atomic_load_ptr(&bm->buckets[b],
			         xtc_mo_seq_cst);
			     g != f;
			     g = xtc_atomic_load_ptr(&g->hnext, xtc_mo_seq_cst))
				if (xtc_atomic_load_u64(&g->pid,
				        xtc_mo_seq_cst) ==
				    xtc_atomic_load_u64(&f->pid,
				        xtc_mo_seq_cst)) {
					seen = 1;
					break;
				}
			if (!seen) {
				/* count occurrences of f->pid in this bucket */
				int n = 0;
				for (g = xtc_atomic_load_ptr(&bm->buckets[b],
				         xtc_mo_seq_cst);
				     g != NULL;
				     g = xtc_atomic_load_ptr(&g->hnext,
				         xtc_mo_seq_cst))
					if (xtc_atomic_load_u64(&g->pid,
					        xtc_mo_seq_cst) ==
					    xtc_atomic_load_u64(&f->pid,
					        xtc_mo_seq_cst))
						n++;
				if (n > 1)
					dups++;
			}
		}
		(void)pthread_mutex_unlock(lk);
	}
	return dups;
}

void bm_latch_shared(bm_frame_t *f)    { if (f) (void)xtc_arwlock_rdlock(f->latch, -1); }
void bm_latch_exclusive(bm_frame_t *f)
{
	if (f) {
		(void)xtc_arwlock_wrlock(f->latch, -1);
		/* Enter the write section: make the version ODD so a
		 * concurrent optimistic reader that samples it now retries. */
		xtc_atomic_fetch_add_u64(&f->version, 1, xtc_mo_release);
	}
}
void bm_unlatch(bm_frame_t *f)
{
	if (!f) return;
	/* If this was an EXCLUSIVE hold the version is odd; bump it back to
	 * even (write section complete) with release ordering so an
	 * optimistic reader that then samples an even version is guaranteed
	 * to see all the page writes.  A shared-latch release finds it even
	 * already -- no-op.  (Only the holder unlatches, so this read of
	 * version is not racing another writer on this frame.) */
	if ((xtc_atomic_load_u64(&f->version, xtc_mo_relaxed) & 1u) != 0)
		xtc_atomic_fetch_add_u64(&f->version, 1, xtc_mo_release);
	(void)xtc_arwlock_unlock(f->latch);
}

/* ---- OLC (optimistic latch coupling) read-side helpers ----
 *
 * A reader that only READS a resident, pinned page can avoid the shared
 * content latch (whose acquire/release is a contended write to the
 * latch word -- the read-scalability wall measured by
 * bench_btree_concurrent).  Instead it brackets the read with the
 * frame's version seqlock:
 *
 *   uint64_t v;
 *   if (!bm_read_begin(f, &v)) { take the shared latch (writer active) }
 *   ... read page bytes into a LOCAL copy ...
 *   if (!bm_read_valid(f, v)) { retry / fall back to the shared latch }
 *
 * bm_read_begin fails (returns 0) when a writer currently holds the
 * frame (odd version); the caller then falls back to the blocking
 * shared latch rather than spin.  bm_read_valid returns 1 iff the
 * version is unchanged since bm_read_begin -- i.e. no writer mutated
 * the page during the read, so the bytes the reader saw are a
 * consistent snapshot.  The reader MUST still hold a pin on the frame
 * across the read (so it cannot be evicted); OLC removes only the
 * content latch, not the pin. */
int
bm_read_begin(const bm_frame_t *f, uint64_t *out_v)
{
	uint64_t v;
	if (f == NULL) return 0;
	v = xtc_atomic_load_u64(&((bm_frame_t *)f)->version, xtc_mo_acquire);
	if ((v & 1u) != 0)
		return 0;               /* a writer holds it: caller latches */
	*out_v = v;
	return 1;
}

int
bm_read_valid(const bm_frame_t *f, uint64_t v)
{
	if (f == NULL) return 0;
	/* acquire so the version re-read is ordered after the page reads. */
	return xtc_atomic_load_u64(&((bm_frame_t *)f)->version,
	           xtc_mo_acquire) == v;
}

/* ---- page-provider process ---- */
struct pp_arg { bm_t *bm; int64_t interval; };

/* Frames the page provider visits per tick (see pp_proc). */
#define PP_SLICE 8192u

/*
 * One page-provider tick.  It visits at most PP_SLICE frames, resuming
 * at *cursor, so its cost is O(PP_SLICE), not O(n_frames).  The
 * provider shares loop 0 with the WAL group-commit writer: a 1 GiB pool
 * (262144 frames) walked whole every 1 ms took 47% of that loop and
 * doubled commit latency at one connection.  The clean-COOL count over
 * the slice is scaled to the pool -- an estimate, which only steers how
 * many HOT frames pass 2 cools.  Returns the frames visited (a test
 * hook: the bound is the contract).
 */
static uint32_t
pp_tick(bm_t *bm, uint32_t *cursor)
{
	uint32_t i, k, slice, cool_clean = 0, need, visited = 0;
	pf_drain(bm, 32);     /* warm queued read-ahead pages first */
	slice = bm->n_frames < PP_SLICE ? bm->n_frames : PP_SLICE;
	/* A miss takes the free list first, so while it holds the target no
	 * cool or clean frame can be needed: cool nothing, write nothing.
	 * Passes 1-2 used to run regardless, and with a pool larger than the
	 * store (no eviction at all) they cycled every page through cool ->
	 * buffered write -> re-dirty, 7k-42k writes a second that the
	 * kernel's 30 s dirty expiry flushed in one ~550 MB burst the log's
	 * O_DSYNC commits queued behind (test_pp_idle_writes). */
	if (xtc_atomic_load_u32(&bm->free_n, xtc_mo_relaxed) >= bm->cool_target)
		goto classify;
	/* Pass 1: flush dirty COOL frames (so reclaiming them later is a
	 * cheap state flip) and count the clean cool supply. */
	for (k = 0; k < slice; k++) {
		bm_frame_t *f;
		uint8_t st;
		i = *cursor;
		*cursor = *cursor + 1 < bm->n_frames ? *cursor + 1 : 0;
		f = &bm->frames[i];
		visited++;
		st = xtc_atomic_load_u8(&f->state, xtc_mo_acquire);
		if (xtc_atomic_load_i32(&f->pin, xtc_mo_acquire) != 0)
			continue;
		if (st != BM_COOL)
			continue;
		if (xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire))
			(void)flush_frame(bm, f);   /* proactive write-out */
		else
			cool_clean++;
	}
	if (slice < bm->n_frames)      /* scale the slice count up */
		cool_clean = (uint32_t)((uint64_t)cool_clean * bm->n_frames /
		    slice);
	/* Pass 2: top the cool stage up toward the target by cooling HOT
	 * frames -- but only the shortfall.  An abundant supply of
	 * probationary/scan COOL pages keeps need == 0, so a scan does not
	 * provoke cooling of the hot working set.  It continues from the
	 * same cursor, also bounded by PP_SLICE. */
	need = cool_clean < bm->cool_target ? bm->cool_target - cool_clean : 0;
	for (k = 0; k < slice && need > 0; k++) {
		bm_frame_t *f;
		uint8_t st;
		i = *cursor;
		*cursor = *cursor + 1 < bm->n_frames ? *cursor + 1 : 0;
		f = &bm->frames[i];
		visited++;
		st = xtc_atomic_load_u8(&f->state, xtc_mo_acquire);
		if (xtc_atomic_load_i32(&f->pin, xtc_mo_acquire) != 0)
			continue;
		if (st != BM_HOT)
			continue;
		/* Cooling is a state flip; the page table keeps naming the
		 * page until it is reclaimed. */
		xtc_atomic_store_u8(&f->state, BM_COOL, xtc_mo_release);
		xtc_atomic_fetch_add_u64(&bm->s_cooled, 1, xtc_mo_relaxed);
		need--;
	}
	/* Pass 3: top the free list up toward the cool target, bounded by
	 * PP_SLICE evictions like passes 1-2.  Unbounded, it never ended
	 * while fixers took frames as fast as it freed them (three scans on
	 * the other loops of a 4-loop server): the provider then held its
	 * loop for the whole scan, and a drain parked on that loop waited
	 * behind it, so SIGTERM did not stop the server
	 * (test_sqlxtc_stop).  A miss evicts for itself when the list is
	 * empty, so a tick that falls short costs nothing but a refill. */
	for (k = 0; k < slice && xtc_atomic_load_u32(&bm->free_n,
	    xtc_mo_relaxed) < bm->cool_target; k++) {
#ifdef BM_SAMPLED_EVICT
		if (!(bm->scan_resist ? sample_evict_one(bm) : evict_one(bm))) break;
#else
		if (!evict_one(bm)) break;
#endif
	}
classify:
#ifdef BM_CLASSIFY
	/* Stage 5: aggregate the per-carrier sketches and re-tag every
	 * resident frame's class on the provider cadence. */
	bm_cls_tick(bm);
#endif
	return visited;
}

/*
 * Idle backoff for the provider and the trickler.  Both used to wake at
 * a fixed cadence (1 ms, 5 ms) and walk a slice whether or not there was
 * work, so an idle server with a 1048576-frame pool spent 15% of a core
 * on loop 0 doing nothing.  Once a whole pool's worth of consecutive
 * passes (ceil(n_frames / slice)) found nothing to do, each further idle
 * pass doubles the sleep, up to BG_IDLE_MAX_NS; the first pass that sees
 * work returns to the base interval.  The proc still visits every frame,
 * only slower, and demand eviction never depended on it.  The sleep is a
 * timed xtc_recv so a stop message ends it at once (bg_wake).
 */
#define BG_IDLE_MAX_NS (64LL * 1000 * 1000)

static int64_t
bg_idle_sleep(int64_t base, uint32_t idle, uint32_t cover)
{
	int64_t s = base;
	uint32_t k;
	for (k = cover; k < idle && s < BG_IDLE_MAX_NS; k++)
		s *= 2;
	return s > BG_IDLE_MAX_NS && base <= BG_IDLE_MAX_NS ? BG_IDLE_MAX_NS : s;
}

/* Park for ns or until a message arrives; 0 = keep running. */
static int
bg_park(int64_t ns)
{
	void *m = NULL;
	size_t n = 0;
	int rc = xtc_recv(&m, &n, ns);
	if (rc == XTC_OK)
		xtc_free(m);
	return rc == XTC_OK || rc == XTC_E_TIMEDOUT ? 0 : -1;
}

/* At-exit hook: clear a background proc's alive flag on EVERY exit
 * path.  Cleared only on a normal return, a proc that was killed
 * (xtc_exit_pid) or exited from a callee left it set, and its stop
 * function then polled for its whole bound (about 20 s) at shutdown.
 * Registered first thing in a fresh proc, so it cannot hit the
 * per-proc hook limit. */
static void
bg_dead(void *alive)
{
	xtc_atomic_store_i32((int *)alive, 0, xtc_mo_release);
}

/* Wake a backed-off proc so it sees its stop flag now.  From a proc only:
 * off a loop the proc's loop is not running and the caller does not wait. */
static void
bg_wake(int *alive, xtc_pid_t pid)
{
	if (!xtc_pid_is_none(xtc_self()) &&
	    xtc_atomic_load_i32(alive, xtc_mo_acquire))
		(void)xtc_send(pid, "s", 1);
}

#ifndef BM_PP_TICK_TEST_HOOK
#define BM_PP_TICK_TEST_HOOK(bm) ((void)0)
#endif

/* Counters that move whenever the pool is used (a fix, load, dirtying,
 * allocation, eviction, flush, cooling or prefetch); the same snapshot
 * across a pass and its sleep means nobody touched the pool.  Compared
 * field by field, not summed: a load moves s_loads up and free_n down. */
struct bg_act { uint64_t v[8]; };

static void
bg_activity(bm_t *bm, struct bg_act *a)
{
	a->v[0] = xs_ctr_sum(&bm->s_hits);     /* striped: summed once per pass */
	a->v[1] = xtc_atomic_load_u64(&bm->s_cooled, xtc_mo_relaxed);
	a->v[2] = xtc_atomic_load_u64(&bm->s_flushed, xtc_mo_relaxed);
	a->v[3] = xtc_atomic_load_u64(&bm->s_evicted, xtc_mo_relaxed);
	a->v[4] = xtc_atomic_load_u64(&bm->s_prefetched, xtc_mo_relaxed);
	a->v[5] = xtc_atomic_load_u64(&bm->s_loads, xtc_mo_relaxed);
	a->v[6] = xtc_atomic_load_u64(&bm->dirty_clock, xtc_mo_relaxed);
	a->v[7] = xtc_atomic_load_u32(&bm->free_n, xtc_mo_relaxed);
}

/* Refresh *a; 1 if it changed. */
static int
bg_moved(bm_t *bm, struct bg_act *a)
{
	struct bg_act now;
	int moved;
	bg_activity(bm, &now);
	moved = memcmp(&now, a, sizeof now) != 0;
	*a = now;
	return moved;
}

static void
pp_proc(void *arg)
{
	struct pp_arg *pa = arg;
	bm_t *bm = pa->bm;
	int64_t interval = pa->interval;
	uint32_t cursor = 0, idle = 0;
	uint32_t cover = (bm->n_frames + PP_SLICE - 1) / PP_SLICE;
	struct bg_act act;
	xtc_free(pa);
	(void)xtc_proc_at_exit(bg_dead, &bm->pp_alive);

	bg_activity(bm, &act);
	while (xtc_atomic_load_i32(&bm->pp_running, xtc_mo_acquire)) {
		(void)pp_tick(bm, &cursor);
		BM_PP_TICK_TEST_HOOK(bm);
		idle = bg_moved(bm, &act) ? 0 : idle + 1;
		if (bg_park(bg_idle_sleep(interval, idle, cover)) != 0)
			break;
		if (bg_moved(bm, &act))
			idle = 0;              /* the pool was used during the sleep */
	}
}

int
bm_provider_spawn(bm_t *bm, xtc_loop_t *loop, int64_t interval_ns,
                  xtc_pid_t *out_pid)
{
	struct pp_arg *pa;
	xtc_proc_opts_t opts = XTC_PROC_OPTS_INIT;
	int rc;
	if (bm == NULL || loop == NULL) return XTC_E_INVAL;
	if ((pa = xtc_calloc(1, sizeof *pa)) == NULL) return XTC_E_NOMEM;
	pa->bm = bm;
	pa->interval = interval_ns > 0 ? interval_ns : 5LL * 1000 * 1000;
	xtc_atomic_store_i32(&bm->pp_running, 1, xtc_mo_release);
	xtc_atomic_store_i32(&bm->pp_alive, 1, xtc_mo_release);
	opts.name = "bm-provider";
	rc = xtc_proc_spawn(loop, pp_proc, pa, &opts, &bm->pp_pid);
	if (rc != XTC_OK) {
		xtc_atomic_store_i32(&bm->pp_running, 0, xtc_mo_release);
		xtc_atomic_store_i32(&bm->pp_alive, 0, xtc_mo_release);
		xtc_free(pa);
		return rc;
	}
	if (out_pid) *out_pid = bm->pp_pid;
	return XTC_OK;
}

/* ---- trickler: paced, ordered dirty-page writeback ----
 *
 * A dedicated process that writes dirty pages out AHEAD of eviction so
 * that reclaiming a frame is a cheap state flip, never a synchronous
 * write on the fault path.  It uses the eviction algorithm's own view
 * of the pool to choose WHAT and in WHICH ORDER:
 *   1. COOL dirty pages first -- COOL is the cooling stage's "about to
 *      be evicted" mark, so cleaning them directly unblocks eviction.
 *   2. within each class, oldest-dirtied first (dirty_seq, a recLSN
 *      proxy) -- the ARIES order that lets the log truncate sooner,
 *      since the oldest dirty page pins the recovery start point.
 * It writes only a bounded batch per pass and sleeps between (the
 * "trickle"): writeback is smoothed over time instead of bursting, so
 * it does not spike I/O latency for foreground operations.
 *
 * WAL safety: in the log-before-apply commit protocol a page is
 * dirtied only after the commit that produced it is durable, so the
 * write-ahead rule (log durable past the page's changes before the
 * page is written) is already satisfied here; an explicit pageLSN
 * gate belongs with the physiological-logging stage. */
#define TR_BATCH 16
/*
 * One pass visits at most TR_SLICE frames, resuming where the last pass
 * stopped (as pp_tick does), so a pass costs O(TR_SLICE), not
 * O(n_frames).  It walked the whole pool every 5 ms on loop 0: at a
 * 4 GiB pool (1048576 frames) that was 40% of the in-process TPC-C
 * profile on a metal host.  The candidates and the dirty backlog come
 * from the slice (the backlog scaled to the pool, an estimate); the
 * oldest-dirtied order is within the slice.  Every frame is still
 * visited within ceil(n_frames / TR_SLICE) passes.
 */
#define TR_SLICE 16384u
static uint32_t
tr_slice_len(const bm_t *bm)
{
	return bm->n_frames < TR_SLICE ? bm->n_frames : TR_SLICE;
}
struct tr_cand { bm_frame_t *f; uint8_t cool; uint64_t seq; };
static int
tr_cmp(const void *a, const void *b)
{
	const struct tr_cand *x = a, *y = b;
	if (x->cool != y->cool) return (int)y->cool - (int)x->cool;  /* COOL first */
	if (x->seq < y->seq) return -1;
	if (x->seq > y->seq) return 1;
	return 0;
}
struct tr_arg { bm_t *bm; int64_t interval; };

/*
 * Keep the `k` best candidates (lowest under tr_cmp: COOL first, then
 * oldest-dirtied) of a stream in sel[0..*n), a max-heap on tr_cmp, so
 * sel[0] is the worst kept one.  O(log k) per offer and no copy of the
 * whole candidate set: the trickler used to qsort every dirty frame
 * (up to n_frames entries) each pass to take the first 16, which made
 * it the busiest fiber in the server with a large pool -- on loop 0,
 * next to the WAL group-commit writer.  The order of sel[] on return is
 * heap order; tr_flush_batch re-sorts the batch by page number anyway.
 */
static void
tr_heap_down(struct tr_cand *h, int n, int i)
{
	for (;;) {
		int l = 2 * i + 1, r = l + 1, m = i;
		struct tr_cand t;
		if (l < n && tr_cmp(&h[l], &h[m]) > 0) m = l;
		if (r < n && tr_cmp(&h[r], &h[m]) > 0) m = r;
		if (m == i) return;
		t = h[i]; h[i] = h[m]; h[m] = t;
		i = m;
	}
}

static void
tr_topk_offer(struct tr_cand *sel, int *n, int k, const struct tr_cand *c)
{
	int i;
	if (k <= 0) return;
	if (*n < k) {
		i = (*n)++;
		sel[i] = *c;
		while (i > 0 && tr_cmp(&sel[(i - 1) / 2], &sel[i]) < 0) {
			struct tr_cand t = sel[i];
			sel[i] = sel[(i - 1) / 2]; sel[(i - 1) / 2] = t;
			i = (i - 1) / 2;
		}
		return;
	}
	if (tr_cmp(c, &sel[0]) >= 0) return;   /* not better than the worst kept */
	sel[0] = *c;
	tr_heap_down(sel, *n, 0);
}

/* Elevator ordering: sort a selected batch by on-disk page number so the
 * device sees ascending offsets (sequential, mergeable) instead of
 * dirty-recency order. */
static int
tr_cmp_pid(const void *a, const void *b)
{
	const struct tr_cand *x = a, *y = b;
	if (xtc_atomic_load_u64(&x->f->pid, xtc_mo_seq_cst) <
	    xtc_atomic_load_u64(&y->f->pid, xtc_mo_seq_cst))
		return -1;
	if (xtc_atomic_load_u64(&x->f->pid, xtc_mo_seq_cst) >
	    xtc_atomic_load_u64(&y->f->pid, xtc_mo_seq_cst))
		return 1;
	return 0;
}

/* Claim a dirty frame for writeback and snapshot it into `dst` (which
 * the caller owns; for coalescing it is a slot in a larger gather
 * buffer).  Mirrors flush_frame's claim protocol -- pin, io_busy CAS, a
 * non-blocking shared latch, the write-ahead-log gate, and clearing
 * dirty under the latch -- but DEFERS the device write so the caller
 * can batch several pages into one pwrite.  Returns 1 when the page is
 * claimed (pin and io_busy are held; the caller MUST write it and release
 * via tr_release), 0 when it could not be claimed (nothing to do). */
static int
tr_prepare(bm_t *bm, bm_frame_t *f, void *dst)
{
	int expect = 0;

	if (!xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire) ||
	    xtc_atomic_load_i32(&bm->wfail, xtc_mo_acquire))
		return 0;
	if (!try_pin(f))
		return 0;
	if (!xtc_atomic_cas_i32(&f->io_busy, &expect, 1, xtc_mo_seq_cst,
	        xtc_mo_seq_cst)) {
		unpin_frame(bm, f);
		return 0;
	}
	if (xtc_arwlock_rdlock(f->latch, 0) != XTC_OK)
		goto release;
	if (!xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire)) {
		xtc_arwlock_unlock(f->latch);
		goto release;
	}
	memcpy(dst, f->page, bm->page_size);
	if (bm->cksum_off >= 0)
		ck_seal(bm, dst, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst),
		    (uint32_t)bm->cksum_off);
	if (bm->lsn_off >= 0 && bm->wal_flush != NULL &&
	    xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst) != 0) {
		uint64_t plsn;
		memcpy(&plsn, (uint8_t *)dst + bm->lsn_off, sizeof plsn);
		if (bm->wal_flush(bm->wal_ctx, plsn) != XTC_OK) {
			xtc_arwlock_unlock(f->latch);
			goto release;
		}
	}
	xtc_atomic_store_i32(&f->dirty, 0, xtc_mo_release);
	xtc_arwlock_unlock(f->latch);
	/* Double-write log (no-op if disabled).  If the slot is not durable
	 * the page must not be written home: re-dirty it and give it back. */
	if (dw_protect(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst), dst) !=
	    0) {
		xtc_atomic_store_i32(&f->dirty, 1, xtc_mo_release);
		wb_fail(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst));
		goto release;
	}
	return 1;
release:
	xtc_atomic_store_i32(&f->io_busy, 0, xtc_mo_release);
	unpin_frame(bm, f);
	return 0;
}

/* Release a claimed frame after its (coalesced) write completed.  On
 * write failure the page is re-dirtied and the failure latched
 * (wb_fail): no later pass writes it. */
static void
tr_release(bm_t *bm, bm_frame_t *f, int wrote_ok)
{
	if (!wrote_ok) {
		xtc_atomic_store_i32(&f->dirty, 1, xtc_mo_release);
		wb_fail(bm, xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst));
	}
	xtc_atomic_store_i32(&f->io_busy, 0, xtc_mo_release);
	unpin_frame(bm, f);
}

/* Write one coalesced run [base, run_len pages) at page pid0 and release
 * its frames.  Counts one pwrite call (for the coalescing ratio).
 * Returns pages durably written. */
static int
tr_emit_run(bm_t *bm, uint8_t *base, int run_len, bm_pid_t pid0,
            bm_frame_t **run_f)
{
	off_t off = (off_t)BM_PID_PAGE(pid0) * (off_t)bm->page_size;
	int len = run_len * (int)bm->page_size, k, ok, written = 0;
	int fd = bm_file_fd(bm, pid0);
	size_t n = 0;
	if (BM_PID_FILE(pid0) == 0)
		pf_extend(bm, (uint64_t)off + (uint64_t)len);
	ok = fd >= 0 && xtc_aio_pwrite(fd, base, (size_t)len, off, &n) ==
	    XTC_OK && n == (size_t)len;
	xtc_atomic_fetch_add_u64(&bm->s_tr_writes, 1, xtc_mo_relaxed);
	for (k = 0; k < run_len; k++) {
		tr_release(bm, run_f[k], ok);
		if (ok) {
			written++;
			xtc_atomic_fetch_add_u64(&bm->s_flushed, 1,
			    xtc_mo_relaxed);
		}
	}
	return written;
}

/* Flush a priority-selected batch with elevator scheduling + write
 * coalescing.  `sel[0..nsel)` are the chosen victims (any order on
 * entry); they are sorted by page number, claimed/snapshotted into the
 * contiguous gather buffer `wbuf` (>= nsel pages), and runs of
 * consecutive page numbers are written with a single multi-page pwrite.
 * `run_f` is caller scratch for >= nsel frame pointers.  Returns the
 * number of pages durably written. */
static int
tr_flush_batch(bm_t *bm, struct tr_cand *sel, int nsel, uint8_t *wbuf,
               bm_frame_t **run_f)
{
	uint32_t psz = bm->page_size;
	int slot = 0, run_len = 0, written = 0, j;
	bm_pid_t run_pid0 = 0, prev_pid = 0;
	/* Claimed frames are released by tr_emit_run after the pwrite, a
	 * kill point: mask so a killed trickler cannot leave them claimed
	 * (see flush_frame). */
	int masked = xtc_mask_enter() == XTC_OK;

	qsort(sel, (size_t)nsel, sizeof *sel, tr_cmp_pid);   /* elevator */

	for (j = 0; j < nsel; j++) {
		bm_frame_t *f = sel[j].f;
		if (!tr_prepare(bm, f, wbuf + (size_t)slot * psz))
			continue;
		if (run_len > 0 &&
		    xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst) ==
		        prev_pid + 1 &&
		    BM_PID_PAGE(prev_pid + 1) != 0) {   /* not across files */
			run_f[run_len++] = f;        /* extend the contiguous run */
		} else {
			if (run_len > 0)             /* emit the finished run */
				written += tr_emit_run(bm,
				    wbuf + (size_t)(slot - run_len) * psz,
				    run_len, run_pid0, run_f);
			run_pid0 = xtc_atomic_load_u64(&f->pid,
			    xtc_mo_seq_cst); /* start a new run at this slot */
			run_f[0] = f;
			run_len = 1;
		}
		prev_pid = xtc_atomic_load_u64(&f->pid, xtc_mo_seq_cst);
		slot++;
	}
	if (run_len > 0)                             /* emit the trailing run */
		written += tr_emit_run(bm,
		    wbuf + (size_t)(slot - run_len) * psz, run_len, run_pid0,
		    run_f);
	if (masked)
		(void)xtc_mask_leave();   /* may deliver a latched kill */
	return written;
}
static void
tr_proc(void *arg)
{
	struct tr_arg *ta = arg;
	bm_t *bm = ta->bm;
	int64_t iv = ta->interval;
	int64_t iv_default = ta->interval;   /* fixed pacing when backlog low */
	uint64_t prev_tr_writes = 0, prev_evicted = 0;
	double pp_ewma = 1.0;                 /* EWMA of trickler pages-per-write */
	double ev_ewma = 1.0;                 /* EWMA of evictions per pass */
	struct tr_cand *cand;
	uint32_t tr_cursor = 0;               /* rotating slice start */
	uint32_t idle = 0, cover = (bm->n_frames + TR_SLICE - 1) / TR_SLICE;
	struct bg_act act;
	xtc_dio_sched_t *tuner = NULL;
	int batch = TR_BATCH;
	int cap = bm->n_frames < 256 ? (int)bm->n_frames : 256;
	int max_batch = bm->adaptive_writeback ? (cap < 1 ? 1 : cap) : TR_BATCH;
	uint8_t *wbuf = NULL;
	bm_frame_t **run_f = NULL;
	xtc_free(ta);
	(void)xtc_proc_at_exit(bg_dead, &bm->tr_alive);
	if (max_batch < 1) max_batch = 1;
	if ((cand = xtc_calloc((size_t)max_batch, sizeof *cand)) == NULL)
		return;
	/* Gather buffer for coalesced multi-page writes (direct-I/O aligned)
	 * plus per-run frame scratch. */
	wbuf = xtc_aligned_alloc(4096, (size_t)max_batch * bm->page_size);
	run_f = xtc_calloc((size_t)max_batch, sizeof *run_f);
	if (wbuf == NULL || run_f == NULL) {
		xtc_aligned_free(wbuf);
		xtc_free(run_f);
		xtc_free(cand);
		return;
	}
	if (bm->adaptive_writeback) {
		xtc_dio_sched_spec_t spec;
		memset(&spec, 0, sizeof spec);
		spec.n_genes = 2;
		spec.min[0] = 1;
		spec.max[0] = cap < 1 ? 1 : cap;
		spec.init[0] = TR_BATCH > spec.max[0] ? spec.max[0] : TR_BATCH;
		spec.min[1] = 1;                 /* interval, ms */
		spec.max[1] = 50;
		spec.init[1] = (int)(iv / 1000000);
		if (spec.init[1] < 1)  spec.init[1] = 1;
		if (spec.init[1] > 50) spec.init[1] = 50;
		spec.population = 8;
		/* Two phenotypes (Moilanen): batch (gene 0) is tuned by
		 * throughput, interval (gene 1) by the dirty backlog, so the
		 * two objectives do not muddy each other's gradient. */
		spec.n_phenos = 2;
		spec.gene_pheno[0] = 0;     /* batch    -> throughput phenotype */
		spec.gene_pheno[1] = 1;     /* interval -> backlog phenotype */
		if (xtc_dio_sched_create(&spec, &tuner) == XTC_OK) {
			int g[XTC_DIO_SCHED_MAX_GENES];
			xtc_dio_sched_current(tuner, g);
			batch = g[0];
			iv = (int64_t)g[1] * 1000000;
		}
	}
	bg_activity(bm, &act);
	while (xtc_atomic_load_i32(&bm->tr_running, xtc_mo_acquire)) {
		uint32_t i, j, slice;
		int n = 0, w = 0, dirty_total = 0, k;
		struct tr_cand c;
		k = batch < max_batch ? batch : max_batch;   /* guard wbuf */
		slice = tr_slice_len(bm);
		for (j = 0; j < slice; j++) {
			bm_frame_t *f;
			uint8_t st;
			i = tr_cursor;
			tr_cursor = tr_cursor + 1 < bm->n_frames ? tr_cursor + 1 : 0;
			f = &bm->frames[i];
			if (!xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire))
				continue;
			dirty_total++;          /* writeback backlog (all dirty) */
			if (xtc_atomic_load_i32(&f->pin, xtc_mo_acquire) != 0)
				continue;
			if (xtc_atomic_load_i32(&f->io_busy, xtc_mo_acquire))
				continue;
			st = xtc_atomic_load_u8(&f->state, xtc_mo_acquire);
			if (st != BM_HOT && st != BM_COOL)
				continue;
			c.f = f;
			c.cool = (st == BM_COOL);
			c.seq =
			    xtc_atomic_load_u64(&f->dirty_seq, xtc_mo_relaxed);
			tr_topk_offer(cand, &n, k, &c);   /* priority select */
		}
		if (slice < bm->n_frames)          /* scale the slice up */
			dirty_total = (int)((uint64_t)dirty_total * bm->n_frames / slice);
		xtc_atomic_fetch_add_u64(&bm->s_tr_visited, slice,
		    xtc_mo_relaxed);
		xtc_atomic_store_u32(&bm->s_dirty_backlog,
		    (uint32_t)dirty_total, xtc_mo_relaxed);
		int64_t t0 = 0, t1 = 0;
		int nsel = n;
		t0 = xtc_clock_mono();
		/* Elevator-ordered, write-coalesced flush of the selected batch. */
		w = tr_flush_batch(bm, cand, nsel, wbuf, run_f);
		xtc_atomic_fetch_add_u64(&bm->s_trickled, w, xtc_mo_relaxed);
		t1 = xtc_clock_mono();
		/* Adaptive pacing, GATED by backlog.  When the trickler is
		 * comfortably keeping up (few dirty frames), the backlog-based
		 * fitness signal has no gradient, so letting the GA run just
		 * mis-tunes and steals CPU; fall back to fixed pacing.  Only
		 * when the backlog is non-trivial (>= 1/4 of the pool) do we
		 * feed the tuner and adopt its batch/interval. */
		/* Gate adaptive on whether it can actually help.  It helps only
		 * when (a) writes COALESCE -- a locality/sequential workload,
		 * detected by an EWMA of pages-per-write rising above 1 -- or
		 * (b) the working set fits and there is NO demand eviction, so
		 * aggressive trickling cuts fsync cost.  On a random,
		 * eviction-bound workload neither holds (pages_per_write ~= 1
		 * and evictions keep coming), so the GA is pure overhead: fall
		 * back to fixed pacing. */
		{
			uint64_t twr = xtc_atomic_load_u64(&bm->s_tr_writes,
			    xtc_mo_relaxed);
			uint64_t ev =
			    xtc_atomic_load_u64(&bm->s_evicted, xtc_mo_relaxed);
			uint64_t calls = twr - prev_tr_writes;
			uint64_t evd = ev - prev_evicted;
			int use_adaptive, fits;
			prev_tr_writes = twr;
			prev_evicted = ev;
			if (calls > 0) {
				double pp = (double)w / (double)calls;
				pp_ewma = 0.8 * pp_ewma + 0.2 * pp;
			}
			/* Smoothed eviction rate: "fits in RAM" (no demand
			 * eviction) is a sustained property, so average per-pass
			 * evictions instead of trusting a single twitchy sample.
			 * Require it near zero (not merely low): even a few
			 * adaptive passes in an eviction-bound run pick a
			 * whole-pool batch / long interval that wrecks pacing, so
			 * the gate must let essentially none through there.  The
			 * EWMA's inertia from 1.0 also suppresses warmup leakage. */
			ev_ewma = 0.9 * ev_ewma + 0.1 * (double)evd;
			fits = ev_ewma < 0.05;
			use_adaptive = (pp_ewma >= 1.5) || fits;
			xtc_atomic_fetch_add_u64(&bm->s_tr_passes, 1,
			    xtc_mo_relaxed);
			if (tuner != NULL && use_adaptive && w > 0) {
				int g[XTC_DIO_SCHED_MAX_GENES];
				double cycle = (double)((t1 - t0) + iv) / 1e9;
				double rate, dfrac, f[2];
				xtc_atomic_fetch_add_u64(&bm->s_tr_adaptive, 1,
				    xtc_mo_relaxed);
				if (cycle <= 0.0) cycle = 1e-9;
				rate = (double)w / cycle;        /* sustained pages/s */
				dfrac = bm->n_frames
				    ? (double)dirty_total / (double)bm->n_frames : 0.0;
				if (dfrac > 1.0) dfrac = 1.0;
				/* Phenotype 0 (batch): maximise throughput.
				 * Phenotype 1 (interval): maximise backlog quality. */
				f[0] = rate;
				f[1] = 1.0 - dfrac;
				xtc_dio_sched_report_multi(tuner, f, 2);
				xtc_dio_sched_current(tuner, g);
				batch = g[0];
				iv = (int64_t)g[1] * 1000000;
				if (iv <= 0) iv = 1000000;
			} else if (tuner != NULL) {     /* gated off: fixed pacing */
				batch = TR_BATCH > max_batch ? max_batch : TR_BATCH;
				iv = iv_default;
			}
		}
		/* Idle: nothing dirty in this slice and the pool untouched
		 * since the last pass (see bg_idle_sleep). */
		idle = (!bg_moved(bm, &act) && dirty_total == 0) ? idle + 1 : 0;
		if (bg_park(bg_idle_sleep(iv, idle, cover)) != 0)
			break;
		if (bg_moved(bm, &act))
			idle = 0;                  /* the pool was used during the sleep */
	}
	xtc_free(cand);
	xtc_aligned_free(wbuf);
	xtc_free(run_f);
	xtc_dio_sched_destroy(tuner);
}

int
bm_trickler_spawn(bm_t *bm, xtc_loop_t *loop, int64_t interval_ns,
                  xtc_pid_t *out_pid)
{
	struct tr_arg *ta;
	xtc_proc_opts_t opts = XTC_PROC_OPTS_INIT;
	int rc;
	if (bm == NULL || loop == NULL) return XTC_E_INVAL;
	if ((ta = xtc_calloc(1, sizeof *ta)) == NULL) return XTC_E_NOMEM;
	ta->bm = bm;
	ta->interval = interval_ns > 0 ? interval_ns : 2LL * 1000 * 1000;
	xtc_atomic_store_i32(&bm->tr_running, 1, xtc_mo_release);
	xtc_atomic_store_i32(&bm->tr_alive, 1, xtc_mo_release);
	opts.name = "bm-trickler";
	rc = xtc_proc_spawn(loop, tr_proc, ta, &opts, &bm->tr_pid);
	if (rc != XTC_OK) {
		xtc_atomic_store_i32(&bm->tr_running, 0, xtc_mo_release);
		xtc_atomic_store_i32(&bm->tr_alive, 0, xtc_mo_release);
		xtc_free(ta);
		return rc;
	}
	if (out_pid) *out_pid = bm->tr_pid;
	return XTC_OK;
}

void
bm_trickler_stop(bm_t *bm)
{
	int i;
	if (bm == NULL) return;
	xtc_atomic_store_i32(&bm->tr_running, 0, xtc_mo_release);
	bg_wake(&bm->tr_alive, bm->tr_pid);   /* it may be in a long idle sleep */
	for (i = 0;
	     i < 100000 && xtc_atomic_load_i32(&bm->tr_alive, xtc_mo_acquire);
	     i++)
		if (xtc_proc_sleep(200LL * 1000) != XTC_OK) break;
}

void
bm_provider_stop(bm_t *bm)
{
	int i;
	if (bm == NULL) return;
	xtc_atomic_store_i32(&bm->pp_running, 0, xtc_mo_release);
	bg_wake(&bm->pp_alive, bm->pp_pid);   /* it may be in a long idle sleep */
	/* Wait for the proc to observe the flag and exit before a caller
	 * (e.g. bm_destroy) frees the buffer manager out from under it.
	 * On a loop, parking lets the proc wake from its interval sleep,
	 * see the flag, and return.  Off a loop xtc_proc_sleep fails and
	 * the proc has already drained, so we stop immediately. */
	for (i = 0;
	     i < 100000 && xtc_atomic_load_i32(&bm->pp_alive, xtc_mo_acquire);
	     i++)
		if (xtc_proc_sleep(200LL * 1000) != XTC_OK) break;
}

void
bm_get_stats(bm_t *bm, bm_stats_t *out)
{
	if (bm == NULL || out == NULL) return;
	out->hits = xs_ctr_sum(&bm->s_hits);
	out->rescues = xtc_atomic_load_u64(&bm->s_rescues, xtc_mo_relaxed);
	out->loads = xtc_atomic_load_u64(&bm->s_loads, xtc_mo_relaxed);
	out->cooled = xtc_atomic_load_u64(&bm->s_cooled, xtc_mo_relaxed);
	out->flushed = xtc_atomic_load_u64(&bm->s_flushed, xtc_mo_relaxed);
	out->evicted = xtc_atomic_load_u64(&bm->s_evicted, xtc_mo_relaxed);
	out->resident = xtc_atomic_load_u64(&bm->resident, xtc_mo_relaxed);
	out->free_frames = xtc_atomic_load_u32(&bm->free_n, xtc_mo_relaxed);
	out->prefetched =
	    xtc_atomic_load_u64(&bm->s_prefetched, xtc_mo_relaxed);
	out->trickled = xtc_atomic_load_u64(&bm->s_trickled, xtc_mo_relaxed);
	out->tr_writes = xtc_atomic_load_u64(&bm->s_tr_writes, xtc_mo_relaxed);
	out->evict_flushes =
	    xtc_atomic_load_u64(&bm->s_evict_flush, xtc_mo_relaxed);
	out->dirty_backlog =
	    xtc_atomic_load_u32(&bm->s_dirty_backlog, xtc_mo_relaxed);
	out->tr_passes = xtc_atomic_load_u64(&bm->s_tr_passes, xtc_mo_relaxed);
	out->tr_visited =
	    xtc_atomic_load_u64(&bm->s_tr_visited, xtc_mo_relaxed);
	out->tr_adaptive =
	    xtc_atomic_load_u64(&bm->s_tr_adaptive, xtc_mo_relaxed);
	out->dw_repaired =
	    xtc_atomic_load_u64(&bm->s_dw_repaired, xtc_mo_relaxed);
	out->dw_writes = xtc_atomic_load_u64(&bm->s_dw_writes, xtc_mo_relaxed);
	out->freed = xtc_atomic_load_u64(&bm->s_freed, xtc_mo_relaxed);
	out->reissued = xtc_atomic_load_u64(&bm->s_reissued, xtc_mo_relaxed);
	out->free_pids = bm->free_pids_n;   /* approximate (read without the pid lock) */
	out->fl_loaded = bm->s_fl_loaded;
	out->fl_pages = bm->s_fl_pages;
	out->allocs = xtc_atomic_load_u64(&bm->s_allocs, xtc_mo_relaxed);
	out->advances = xtc_atomic_load_u64(&bm->s_advances, xtc_mo_relaxed);
	out->adv_max = xtc_atomic_load_u64(&bm->s_adv_max, xtc_mo_relaxed);
	out->forced_claims = xtc_atomic_load_u64(&bm->s_forced, xtc_mo_relaxed);
	out->cksum_failures =
	    xtc_atomic_load_u64(&bm->s_cksum_bad, xtc_mo_relaxed);
}

/* ---- persistence: superblock, sync, checkpoint ---- */

/*
 * The superblock is page 0, read and written as a whole page through an
 * aligned buffer: on a direct-I/O store (O_DIRECT) Linux refuses an
 * unaligned transfer, and the 40-byte pwrite from the caller's stack
 * buffer failed with EINVAL -- so the clean marker never reached the
 * file and every open of a direct store rebuilt from the log
 * (test_dio_restart).  Page 0 holds nothing else.
 */
int
bm_write_super(bm_t *bm, const void *buf, size_t len)
{
	return bm_write_super_clean(bm, buf, len, 0);
}

/*
 * Freed page ids across a clean close.  The id freelist (free_pids and
 * the quarantine) lives in memory; a clean close used to drop it, and the
 * next trusted open resumed allocation at the file's end, so every page
 * free at close was lost for good (a TPC-C W=10 load leaves about 72,000
 * of them -- 294 MB of a 1.5 GB file -- from its STEAL staging).
 *
 * A clean superblock write (bm_write_super_clean, clean != 0) stores the
 * list in some of the free pages themselves, a chain of pages
 *     [page LSN, all ones][magic:u32][count:u32][next:u64][pid:u64 x count]
 * and records the chain head, the number of ids and the page size in a
 * trailer at the end of page 0, in the same page write as the caller's
 * superblock -- after the chain pages are durable (written, fdatasync),
 * so a durable trailer always names a durable chain.  Every other
 * superblock write (bm_write_super, which the engine uses to mark the
 * base dirty right after a trusted open) writes a zero trailer, so a list
 * survives exactly while the base it describes is untouched: a store that
 * is opened, written and then crashes has no list, and a base trusted in
 * place after a crash cannot reissue a page the run reused.
 *
 * A reopen (bm_create, reopen != 0) loads the list into free_pids --
 * the chain pages too, which are free -- and clears nothing on disk: the
 * trailer is dropped by the next superblock write.  A malformed trailer
 * or chain (wrong magic or page size, an id outside the file or repeated,
 * a cycle) loads nothing: the pages stay leaked, never double-issued.
 */
#define BM_FL_MAGIC 0x58464C31u   /* "XFL1" */
#define BM_FL_TRAILER 32u          /* bytes at the end of page 0 */

static void
fl_put32(uint8_t *p, uint32_t v)
{
	int i;
	for (i = 0; i < 4; i++) p[i] = (uint8_t)(v >> (8 * i));
}

static void
fl_put64(uint8_t *p, uint64_t v)
{
	int i;
	for (i = 0; i < 8; i++) p[i] = (uint8_t)(v >> (8 * i));
}

static uint32_t
fl_get32(const uint8_t *p)
{
	uint32_t v = 0;
	int i;
	for (i = 3; i >= 0; i--) v = (v << 8) | p[i];
	return v;
}

static uint64_t
fl_get64(const uint8_t *p)
{
	uint64_t v = 0;
	int i;
	for (i = 7; i >= 0; i--) v = (v << 8) | p[i];
	return v;
}

/* Chain page: [page LSN slot:8][magic:4][count:4][next:8][pid:8 x count].
 * The LSN slot (bm opts lsn_off 0, the engine's layout) is all ones, so
 * a page-LSN-gated redo never writes an old image over a chain page. */
#define BM_FL_HDR 24u
static uint32_t
fl_per_page(const bm_t *bm)
{
	return (bm->page_size - BM_FL_HDR) / 8u;
}

static int
fl_cmp_asc(const void *a, const void *b)
{
	bm_pid_t x = *(const bm_pid_t *)a, y = *(const bm_pid_t *)b;
	return x < y ? -1 : x > y ? 1 : 0;
}

static int
fl_cmp_desc(const void *a, const void *b)
{
	return fl_cmp_asc(b, a);
}

/*
 * Write the freelist chain for a clean close and fill the page-0 trailer
 * `tr`.  The ids are free_pids plus the quarantine (no reader survives a
 * close).  They LEAVE the in-memory lists here, under the lock, whatever
 * the outcome: a saved id is never reissued by this process, so it is
 * still free in whatever base a later open finds, even if the caller
 * keeps writing after a "clean" superblock (a fuzzy checkpoint does).
 * Chain pages are taken from the list itself.  Returns XTC_OK with the
 * trailer set (zero: nothing to save), or an error with a zero trailer
 * (the ids are then leaked, never double-issued).
 */
static int
fl_save(bm_t *bm, uint8_t *tr)
{
	bm_pid_t *ids = NULL, head = BM_PID_NONE;
	uint32_t n, i, per = fl_per_page(bm), npages, k, take;
	uint8_t *pg = NULL;
	off_t end;
	int rc = XTC_OK;

	memset(tr, 0, BM_FL_TRAILER);
	(void)pthread_mutex_lock(&bm->pid_mu);
	n = bm->free_pids_n + bm->quar_pids_n;
	if (n > 0 && (ids = xtc_malloc((size_t)n * sizeof *ids)) != NULL) {
		/* Either list may be empty and never allocated (NULL): memcpy
		 * from NULL is undefined even for 0 bytes (UBSan). */
		if (bm->free_pids_n > 0)
			memcpy(ids, bm->free_pids,
			    (size_t)bm->free_pids_n * sizeof *ids);
		if (bm->quar_pids_n > 0)
			memcpy(ids + bm->free_pids_n, bm->quar_pids,
			    (size_t)bm->quar_pids_n * sizeof *ids);
	}
	bm->free_pids_n = 0;
	bm->quar_pids_n = 0;   /* still retired (quar_set): never fixed again */
	(void)pthread_mutex_unlock(&bm->pid_mu);
	if (n == 0)
		return XTC_OK;
	if (ids == NULL)
		return XTC_E_NOMEM;
	/* Keep the ids inside the file, lowest first.  An id at or past the
	 * end was issued but never written; a reopen resumes allocation at
	 * the end, so it would be issued twice if it were also on the list.
	 * The chain pages are the lowest ids, inside the file, so writing
	 * them does not grow it.  The end is the last page written, not the
	 * file's: a preallocated tail holds no page (pf_trim drops it). */
	end = lseek(bm->fd, 0, SEEK_END);
	if (end > 0 &&
	    (uint64_t)end > xtc_atomic_load_u64(&bm->wr_end, xtc_mo_relaxed))
		end = (off_t)xtc_atomic_load_u64(&bm->wr_end, xtc_mo_relaxed);
	qsort(ids, (size_t)n, sizeof *ids, fl_cmp_asc);
	while (n > 0 && (end <= 0 ||
	    (off_t)ids[n - 1] >= end / (off_t)bm->page_size))
		n--;
	if (n == 0) {
		xtc_free(ids);
		return XTC_OK;
	}
	/* npages chain pages hold the other n - npages ids. */
	npages = (n + per) / (per + 1u);
	if ((pg = xtc_aligned_alloc(4096, bm->page_size)) == NULL) {
		xtc_free(ids);
		return XTC_E_NOMEM;
	}
	/* The chain pages are ids[0 .. npages); page k lists its share of
	 * ids[npages ..) and links to page k + 1.  Written last-first, so
	 * each page's link is known when it is written. */
	for (k = npages; k-- > 0;) {
		uint32_t base = npages + k * per;
		take = n - base < per ? n - base : per;
		memset(pg, 0, bm->page_size);
		fl_put64(pg, UINT64_MAX);
		fl_put32(pg + 8, BM_FL_MAGIC);
		fl_put32(pg + 12, take);
		fl_put64(pg + 16, (uint64_t)head);
		for (i = 0; i < take; i++)
			fl_put64(pg + BM_FL_HDR + 8u * i, (uint64_t)ids[base + i]);
		if (pwrite(bm->fd, pg, bm->page_size,
		    (off_t)ids[k] * (off_t)bm->page_size) != (ssize_t)bm->page_size) {
			rc = XTC_E_IO;
			break;
		}
		head = ids[k];
	}
	if (rc == XTC_OK)
		rc = bm_sync(bm);             /* the chain is durable first */
	/* Give the listed pages' blocks back to the filesystem (the file's
	 * size is kept): a free page holds nothing, and a reissued one is
	 * written whole.  Runs of consecutive ids are one call each.  A
	 * failure (a filesystem without holes, a platform without the mode)
	 * changes nothing. */
	for (i = npages; rc == XTC_OK && i < n; i = k) {
		for (k = i + 1; k < n && ids[k] == ids[k - 1] + 1; k++)
			;
		(void)xtc_aio_fallocate(bm->fd,
		    (int64_t)ids[i] * (int64_t)bm->page_size,
		    (int64_t)(k - i) * (int64_t)bm->page_size,
		    XTC_AIO_FALLOC_PUNCH_HOLE);
	}
	if (rc == XTC_OK) {
		fl_put32(tr, BM_FL_MAGIC);
		fl_put32(tr + 4, bm->page_size);
		fl_put64(tr + 8, (uint64_t)head);
		fl_put64(tr + 16, (uint64_t)n);
		fl_put64(tr + 24, (uint64_t)npages);
	}
	xtc_aligned_free(pg);
	xtc_free(ids);
	return rc;
}

/*
 * Reopen: load the list a clean close saved (page 0's trailer) into
 * free_pids.  `npid` is the file's page count.  Any inconsistency loads
 * nothing.  Single-threaded (inside bm_create).
 */
static void
freelist_load(bm_t *bm, bm_pid_t npid)
{
	uint8_t *pg;
	bm_pid_t *ids = NULL, at;
	uint64_t n, npages, got = 0, pages = 0;
	uint32_t take, i;
	uint8_t *seen = NULL;
	const uint8_t *tr;

	if (bm->page_size < 256u || (pg = xtc_aligned_alloc(4096,
	    bm->page_size)) == NULL)
		return;
	if (pread(bm->fd, pg, bm->page_size, 0) != (ssize_t)bm->page_size)
		goto out;
	tr = pg + bm->page_size - BM_FL_TRAILER;
	if (fl_get32(tr) != BM_FL_MAGIC || fl_get32(tr + 4) != bm->page_size)
		goto out;
	at = (bm_pid_t)fl_get64(tr + 8);
	n = fl_get64(tr + 16);
	npages = fl_get64(tr + 24);
	if (n == 0 || n >= npid || npages == 0 || npages > n)
		goto out;
	if ((ids = xtc_malloc((size_t)n * sizeof *ids)) == NULL ||
	    (seen = xtc_calloc((size_t)(npid / 8u) + 1u, 1)) == NULL)
		goto out;
	while (at != BM_PID_NONE) {
		if (at >= npid || pages >= npages || (seen[at / 8] >> (at % 8)) & 1u)
			goto out;                  /* outside the file, or a cycle */
		seen[at / 8] |= (uint8_t)(1u << (at % 8));
		ids[got++] = at;
		pages++;
		if (pread(bm->fd, pg, bm->page_size, (off_t)at * (off_t)bm->page_size)
		    != (ssize_t)bm->page_size || fl_get32(pg + 8) != BM_FL_MAGIC)
			goto out;
		take = fl_get32(pg + 12);
		if (take > fl_per_page(bm) || got + take > n)
			goto out;
		for (i = 0; i < take; i++) {
			bm_pid_t p = (bm_pid_t)fl_get64(pg + BM_FL_HDR + 8u * i);
			if (p == BM_PID_NONE || p >= npid || (seen[p / 8] >> (p % 8)) & 1u)
				goto out;
			seen[p / 8] |= (uint8_t)(1u << (p % 8));
			ids[got++] = p;
		}
		at = (bm_pid_t)fl_get64(pg + 16);
	}
	if (got != n || pages != npages)
		goto out;
	/* Reissue lowest id first (next_pid pops the stack top), so the
	 * file's low pages are reused before its high ones. */
	qsort(ids, (size_t)n, sizeof *ids, fl_cmp_desc);
	bm->free_pids = ids;
	bm->free_pids_n = (uint32_t)n;
	bm->free_pids_cap = (uint32_t)n;
	ids = NULL;
	bm->s_fl_loaded = n;
	bm->s_fl_pages = (uint32_t)npages;
out:
	xtc_free(seen);
	xtc_free(ids);
	xtc_aligned_free(pg);
}

int
bm_write_super_clean(bm_t *bm, const void *buf, size_t len, int clean)
{
	uint8_t *pg;
	ssize_t n;
	if (bm == NULL || buf == NULL || len > bm->page_size)
		return XTC_E_INVAL;
	if ((pg = xtc_aligned_alloc(4096, bm->page_size)) == NULL)
		return XTC_E_NOMEM;
	if (bm->cksum_off >= 0 && len + BM_SUPER_CK_TAIL > bm->page_size) {
		xtc_aligned_free(pg);
		return XTC_E_INVAL;           /* would overlap the checksum slot */
	}
	memset(pg, 0, bm->page_size);
	memcpy(pg, buf, len);
	/* The trailer, when it fits past the caller's bytes (a 4 KiB page
	 * holds a 40-byte superblock and the 32-byte trailer). */
	if (clean && len + BM_FL_TRAILER <= bm->page_size)
		(void)fl_save(bm, pg + bm->page_size - BM_FL_TRAILER);
	if (bm->cksum_off >= 0)
		ck_seal(bm, pg, 0, bm->page_size - BM_SUPER_CK_TAIL);
	pf_extend(bm, bm->page_size);    /* page 0 is a page too (pf_trim) */
	n = pwrite(bm->fd, pg, bm->page_size, 0);
	xtc_aligned_free(pg);
	return (n == (ssize_t)bm->page_size) ? XTC_OK : XTC_E_IO;
}

int
bm_read_super(bm_t *bm, void *buf, size_t len)
{
	uint8_t *pg;
	ssize_t n;
	if (bm == NULL || buf == NULL || len > bm->page_size)
		return XTC_E_INVAL;
	if ((pg = xtc_aligned_alloc(4096, bm->page_size)) == NULL)
		return XTC_E_NOMEM;
	n = pread(bm->fd, pg, bm->page_size, 0);
	if (n < 0) {
		xtc_aligned_free(pg);
		return XTC_E_INTERNAL;
	}
	if ((size_t)n < bm->page_size)            /* short/empty: zero-fill */
		memset(pg + n, 0, bm->page_size - (size_t)n);
	/* A superblock that fails its checksum is refused like a page.  A
	 * store written without checksums fails here too (its magic would
	 * be refused by the B-tree anyway): the engine rebuilds it. */
	if (bm->cksum_off >= 0 && n > 0 &&
	    !ck_ok(bm, pg, 0, bm->page_size - BM_SUPER_CK_TAIL)) {
		xtc_aligned_free(pg);
		ck_fail(bm, 0);
		return XTC_E_IO;
	}
	memcpy(buf, pg, len);
	xtc_aligned_free(pg);
	return XTC_OK;
}

/* fdatasync the backing file via xtc_aio (native or offloaded), so the
 * loop is not blocked.  Data-only is correct here: page contents must
 * be durable, not file metadata. */
int
bm_sync(bm_t *bm)
{
	if (bm == NULL) return XTC_E_INVAL;
	return xtc_aio_fdatasync(bm->fd) == 0 ? XTC_OK : XTC_E_IO;
}

int
bm_checkpoint(bm_t *bm)
{
	uint32_t i;
	if (bm == NULL) return XTC_E_INVAL;
	/* Write back every dirty page (flush_frame snapshots under a
	 * try-shared latch, so this is torn-free even with writers), then
	 * fdatasync.  Unpinned dirty pages are flushed now; a page pinned
	 * by an active writer is left -- a quiesced checkpoint should run
	 * with no writes in flight, which the WAL-truncation caller
	 * arranges. */
	uint32_t left = 0;
	int rc;
	for (i = 0; i < bm->n_frames; i++) {
		bm_frame_t *f = &bm->frames[i];
		if (xtc_atomic_load_i32(&f->dirty, xtc_mo_acquire) &&
		    !flush_frame(bm, f))
			left++;
	}
	rc = bm_sync(bm);
	if (rc != XTC_OK)
		return rc;
	/* A frame that could not be written (I/O error, or skipped because
	 * it was pinned/latched) means the base is NOT complete: report it so
	 * a caller about to trust the base (a clean-shutdown marker, a log
	 * truncation) does not. */
	return left == 0 ? XTC_OK : XTC_E_AGAIN;
}
