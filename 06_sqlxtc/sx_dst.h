/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/sx_dst.h
 *	The engine's planted bugs, for libxtc's DST bug-detection gate
 *	(scripts/dst-bug-inject.sh in libxtc).  Each id guards one
 *	deliberate durability or safety defect behind XTC_DST_BUG(n)
 *	(xtc_sim.h), which is 1 only in a build made with
 *	-DXTC_DST_INJECT_BUG=n, so no normal build carries any of them.
 *	The ids are fixed by the gate's case table; they share libxtc's
 *	numbering only because the gate drives both with one flag.
 */

#ifndef SQLXTC_SX_DST_H
#define SQLXTC_SX_DST_H

#include "xtc_sim.h"

#define XTC_DST_BUG_NODURABLE  3   /* wal.c: skip fdatasync, still ack */
#define XTC_DST_BUG_WALKILL    17  /* wal.c: commit not masked against kills */
#define XTC_DST_BUG_IDXSKIP    18  /* xstore.c: an index rebuild skips one index */
#define XTC_DST_BUG_EVICTNOWB  19  /* bufmgr.c: evict a dirty page unwritten */
/* 20 (OCKDROP) is RETIRED: it planted into the one-file log's online
 * checkpoint, replaced by the row log's nursery flush and deleted.  88-90
 * guard the flush.  Never reuse the id. */
#define XTC_DST_BUG_PRUNEHZN   21  /* xstore.c: prune-on-write deletes the version at the horizon */
#define XTC_DST_BUG_SHIFTLO    22  /* btree.c: a resumed cursor skips the lo-fence re-check */
#define XTC_DST_BUG_GCBATCH    23  /* xstore.c: version GC forgets its row at a batch boundary */
#define XTC_DST_BUG_UNIQPROBE  72  /* xstore.c: a failed UNIQUE probe reads as "no duplicate" */
#define XTC_DST_BUG_LONGKEY    73  /* xstore.c: a key longer than a B-tree key is not indexed */
#define XTC_DST_BUG_IDREUSE    79  /* xstore.c: a new table / index takes a dropped one's id */
/* xstore.c: a UNIQUE candidate row that cannot be read reads as absent */
#define XTC_DST_BUG_UNIQREAD   80
#define XTC_DST_BUG_POINTEND   81  /* btree.c: a key prefix "ends" with its leaf, fence unchecked */
/* xstore.c: a failed base-scan read ends the scan as the table's end */
#define XTC_DST_BUG_SCANSHORT  82
#define XTC_DST_BUG_PKREAD     83  /* xstore.c: a row the INSERT key check cannot read is absent */
/* xstore.c: a row the write-write check cannot read has no newer version */
#define XTC_DST_BUG_WWREAD     84
/* xstore.c: a failed max-rowid descent reads as an empty table */
#define XTC_DST_BUG_MAXROWID   85
/* xstore.c: a failed step of the UNIQUE reap's reuse check reads "not reused" */
#define XTC_DST_BUG_REAPREAD   86
/* xstore.c: a multi-row autocommit statement commits each row on its own */
#define XTC_DST_BUG_STMTATOMIC 87
/* xstore.c: the flush boundary ignores the commits in flight (P8) */
#define XTC_DST_BUG_FLUSHBND   88
/* xstore.c: the flush releases WAL before its manifest is durable */
#define XTC_DST_BUG_MFSWITCH   89
/* xstore.c: the nursery replay starts at the segment after the boundary's */
#define XTC_DST_BUG_REPLAY     90
/* xstore.c: ALTER TABLE RENAME commits the table's catalog row before its
 * indexes' rows, in two commits */
#define XTC_DST_BUG_RENAME2    91
/* xstore.c: the WAL release after a flush is the WAL end, not the flush
 * boundary */
#define XTC_DST_BUG_RELEASEEND 112
/* xstore.c: two nursery flushes may run at once (no XS_LK_FLUSH) */
#define XTC_DST_BUG_FLUSHLOCK  113
/* xstore.c: the MVCC interim's apply does not move the superseded
 * version into the tree */
#define XTC_DST_BUG_SUPERSEDE  114
/* xstore.c: the interim GC keeps the row log's current version as the
 * survivor even above the horizon */
#define XTC_DST_BUG_GCCUR      115
/* rowlog.c: the scan iterator leaves a run's cursor on a rowid a newer
 * source won, so the scan returns the row twice */
#define XTC_DST_BUG_ITERDUP    116
/* xstore.c: the interim GC deletes the tree copy of a current tombstone
 * (a racing re-INSERT's), so the live version under it shows through */
#define XTC_DST_BUG_TOMBCOPY   117
/* xstore.c: the index reap's reuse check ignores the row's current version
 * (in the row log), so the entry of a value the row went back to is reaped */
#define XTC_DST_BUG_REUSECUR   118
/* rowlog.c: GC's forget acts on the tombstone it saw before its run read
 * (made with no stripe held), so a re-INSERT of the rowid in that window
 * is forgotten with it */
#define XTC_DST_BUG_FORGETRACE 144
/* xstore.c: a commit logs every buffered write of a row it wrote more
 * than once, and the replay installs a frame's records first to last, so
 * a reopen keeps the transaction's FIRST write of the row */
#define XTC_DST_BUG_FIRSTWINS  238
/* wal.c: the reader does not check a stamped frame's stamps, so a frame
 * of zeros torn in a middle sector checks and stays in the log */
#define XTC_DST_BUG_STAMPSKIP  224
/* wal.c: a big record's frame (the direct path) gets 0 for every stamp */
#define XTC_DST_BUG_STAMPBIG   225
/* wal.c: the torn-tail search looks for the next LSN where a plain frame
 * has it, so it never finds a stamped frame and every stop reads as torn */
#define XTC_DST_BUG_TORNPLAIN  226
/* wal.c: the open appends plain frames to a version 1 newest segment
 * instead of rolling to a stamped one */
#define XTC_DST_BUG_V1APPEND   227
/* xstore.c: the GC horizon scan skips the snapshot registry's overflow
 * list, so a connection that found every slot claimed reads unpinned */
#define XTC_DST_BUG_OVFSKIP    221
/* wal.c: the open does not read a whole stamped newest-segment frame that
 * fails its check as damage, so a flip in the newest durable frame cuts
 * the log before it */
#define XTC_DST_BUG_WHOLEOFF   222
/* wal.c: the torn-tail search looks only for the frame of LSN last + 2,
 * so when that frame is damaged too the stop reads as a tear */
#define XTC_DST_BUG_NEXTONLY   223
/* wal.c: a flush never marks its first frame as a flush boundary
 * (WAL_STAMP_SYNC), so a zeroed block in the log reads as a tear */
#define XTC_DST_BUG_SYNCOFF    228
/* bufmgr.c: an interleaved pool addresses every frame from the first
 * region, so the frames of the later regions share pages with the first
 * region's frames */
#define XTC_DST_BUG_POOLALIAS  269

#endif /* SQLXTC_SX_DST_H */
