/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License,
 * a copy of which is in the file LICENSE in the top-level directory
 * of this distribution.
 *
 * examples/07_kaka/group.h -- consumer-group offset coordinator.
 *
 *	A single coordinator process owns every consumer group's
 *	committed offsets.  Because exactly one process touches that
 *	state, the offset table needs no locks: commits and fetches are
 *	serialized by the coordinator's mailbox.  This is the actor /
 *	single-owner pattern -- the same one the partition proc uses for
 *	log ordering -- applied to group metadata.
 */

#ifndef KAKA_GROUP_H
#define KAKA_GROUP_H

#include <stdint.h>
#include "xtc_loop.h"
#include "xtc_proc.h"

/* Coordinator message opcodes. */
enum {
	GRP_COMMIT    = 1,   /* store a committed offset */
	GRP_FETCH     = 2,   /* read a committed offset */
	GRP_SHUTDOWN  = 3
};

#define KAKA_GROUP_NAME_MAX  32
#define KAKA_TOPIC_NAME_MAX  32

/* Request sent to the coordinator. */
struct grp_req {
	uint8_t    op;
	xtc_pid_t  reply;
	uint32_t   tag;
	char       group[KAKA_GROUP_NAME_MAX];
	char       topic[KAKA_TOPIC_NAME_MAX];
	uint32_t   partition;
	uint64_t   offset;       /* COMMIT: offset to store */
};

/* Reply from the coordinator. */
struct grp_reply {
	uint32_t   tag;
	int        ok;
	int        found;        /* FETCH: 1 if a committed offset exists */
	uint64_t   offset;       /* FETCH: the committed offset, else 0 */
};

/* Spawn the coordinator proc on `loop`; returns its pid via *out. */
int group_coordinator_spawn(xtc_loop_t *loop, xtc_pid_t *out);

/* Like group_coordinator_spawn, but durably persists committed offsets
 * under `dir` (a segmented plog) and replays them on startup.  Pass
 * dir == NULL for an in-memory-only coordinator. */
int group_coordinator_spawn_ex(xtc_loop_t *loop, const char *dir,
    xtc_pid_t *out);

/* In-process self-test: commit and fetch offsets across two groups
 * and assert isolation and last-write-wins.  Returns 0 on pass. */
int group_selftest(void);

/* In-process durability self-test: commit offsets under `dir`, let the
 * coordinator exit, then spawn a fresh coordinator over the same dir
 * and assert the offsets replayed (including last-write-wins).
 * Returns 0 on pass. */
int group_persist_selftest(const char *dir);

/* In-process group-commit self-test: commits of 32 known keys queued
 * together are all acked, none before an fdatasync has returned, on at
 * most 2 of them; each offset is its own; a FETCH queued between two
 * commits of one key sees the first; of two commits of one key in one
 * batch the later wins; a table filled past its capacity acks exactly
 * the keys that fit, and then still acks known keys queued among refused
 * new ones; the log is the size of the acked commits; and a second
 * coordinator started on the same directory serves, for every key, the
 * offset of its last acked commit, and does not know a refused key.
 * *syncs (if non-NULL) gets the fdatasyncs the first coordinator took.
 * Returns 0 on pass. */
int group_batch_selftest(const char *dir, int *syncs);

/* In-process self-test of a failed sync under a batch: four commits
 * queued together whose fdatasync fails are all refused, none becomes
 * visible, and a later commit is refused too (the offset log is
 * fail-stop).  Returns 0 on pass. */
int group_syncfail_selftest(const char *dir);

#endif /* KAKA_GROUP_H */
