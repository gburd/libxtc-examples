/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License,
 * a copy of which is in the file LICENSE in the top-level directory
 * of this distribution.
 *
 * examples/07_kaka/group.c -- consumer-group offset coordinator.
 *
 *	One coordinator proc owns the whole committed-offset table.
 *	All commits and fetches arrive as mailbox messages and are
 *	handled in arrival order, so the table is touched by a single
 *	thread of control and needs no lock.  COMMIT upserts the offset
 *	for a (group, topic, partition) key; FETCH returns it (or
 *	reports that none is committed yet).
 *
 *	Commits are group-committed, as a partition's produces are: the
 *	COMMITs queued behind the one in hand are appended with it, ONE
 *	fdatasync makes them all durable, and only then are they made
 *	visible and acked.
 */

#include "group.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include "xtc_atomic.h"
#include "xtc_proc.h"
#include "partition.h"        /* plog_* for durable offset commits */

#define GRP_MAX_ENTRIES  1024
/* The most COMMITs one fdatasync acks.  With more clients than this
 * committing at once, a commit waits for more than one sync (measured:
 * four at 256 clients).  A batch's requests live on the coordinator
 * proc's stack, 104 bytes each. */
#define GRP_BATCH        64

/* On-disk key layout for a committed offset: fixed group/topic name
 * fields plus the partition, so replay reconstructs the entry exactly
 * (no ambiguity from a delimiter inside a name).  Value is the 8-byte
 * offset, little-endian. */
#define GRP_KEY_LEN  (KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 4)
#define GRP_VAL_LEN  8

struct grp_entry {
	char      group[KAKA_GROUP_NAME_MAX];
	char      topic[KAKA_TOPIC_NAME_MAX];
	uint32_t  partition;
	uint64_t  offset;
	int       used;
};

struct coord_arg {
	int   has_dir;
	char  dir[200];
};

static int
grp_match(const struct grp_entry *e, const char *group, const char *topic,
    uint32_t partition)
{
	return e->used && e->partition == partition &&
	    strncmp(e->group, group, KAKA_GROUP_NAME_MAX) == 0 &&
	    strncmp(e->topic, topic, KAKA_TOPIC_NAME_MAX) == 0;
}

/* Upsert (group, topic, partition) -> offset.  Returns 0 on success,
 * -1 if the table is full. */
static int
grp_upsert(struct grp_entry *tab, const char *group, const char *topic,
    uint32_t partition, uint64_t offset)
{
	int i, slot = -1;

	for (i = 0; i < GRP_MAX_ENTRIES; i++)
		if (grp_match(&tab[i], group, topic, partition)) {
			slot = i; break;
		}
	if (slot < 0) {
		for (i = 0; i < GRP_MAX_ENTRIES; i++)
			if (!tab[i].used) { slot = i; break; }
		if (slot < 0)
			return -1;
		tab[slot].used = 1;
		memset(tab[slot].group, 0, KAKA_GROUP_NAME_MAX);
		memset(tab[slot].topic, 0, KAKA_TOPIC_NAME_MAX);
		strncpy(tab[slot].group, group, KAKA_GROUP_NAME_MAX - 1);
		strncpy(tab[slot].topic, topic, KAKA_TOPIC_NAME_MAX - 1);
		tab[slot].partition = partition;
	}
	tab[slot].offset = offset;       /* last write wins */
	return 0;
}

static int
grp_find(const struct grp_entry *tab, const char *group, const char *topic,
    uint32_t partition, uint64_t *offset)
{
	int i;
	for (i = 0; i < GRP_MAX_ENTRIES; i++)
		if (grp_match(&tab[i], group, topic, partition)) {
			if (offset != NULL) *offset = tab[i].offset;
			return 1;
		}
	return 0;
}

static int
grp_count(const struct grp_entry *tab)
{
	int i, n = 0;
	for (i = 0; i < GRP_MAX_ENTRIES; i++)
		n += tab[i].used;
	return n;
}

/* Append one committed offset to the durable log.  Returns 0, or -1 if
 * the log refused it.  Not durable until the log is synced. */
static int
grp_append(plog_t *log, const struct grp_req *req)
{
	uint8_t key[GRP_KEY_LEN];
	uint8_t val[GRP_VAL_LEN];
	kaka_record_t rec;
	uint64_t o = req->offset;
	int i;

	if (log == NULL)
		return 0;
	memset(key, 0, sizeof key);
	memcpy(key, req->group, KAKA_GROUP_NAME_MAX);
	memcpy(key + KAKA_GROUP_NAME_MAX, req->topic, KAKA_TOPIC_NAME_MAX);
	key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 0] =
	    (uint8_t)(req->partition & 0xff);
	key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 1] =
	    (uint8_t)((req->partition >> 8) & 0xff);
	key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 2] =
	    (uint8_t)((req->partition >> 16) & 0xff);
	key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 3] =
	    (uint8_t)((req->partition >> 24) & 0xff);
	for (i = 0; i < GRP_VAL_LEN; i++)
		val[i] = (uint8_t)((o >> (8 * i)) & 0xff);
	rec.key = key; rec.key_len = GRP_KEY_LEN;
	rec.value = val; rec.value_len = GRP_VAL_LEN;
	return plog_append(log, &rec) < 0 ? -1 : 0;
}

/* Replay the durable log into the in-memory table (commit order =
 * append order, so last write wins naturally). */
static void
grp_replay(plog_t *log, struct grp_entry *tab)
{
	uint64_t n, i;

	if (log == NULL)
		return;
	n = plog_count(log);
	for (i = 0; i < n; i++) {
		kaka_record_t rec;
		char group[KAKA_GROUP_NAME_MAX];
		char topic[KAKA_TOPIC_NAME_MAX];
		uint32_t partition;
		uint64_t offset = 0;
		int b;

		if (plog_read(log, i, &rec) != 1)
			continue;       /* plog_read returns 1 on success */
		if (rec.key_len != GRP_KEY_LEN || rec.value_len != GRP_VAL_LEN)
			continue;
		memset(group, 0, sizeof group);
		memset(topic, 0, sizeof topic);
		memcpy(group, rec.key, KAKA_GROUP_NAME_MAX);
		memcpy(topic, rec.key + KAKA_GROUP_NAME_MAX,
		    KAKA_TOPIC_NAME_MAX);
		group[KAKA_GROUP_NAME_MAX - 1] = '\0';
		topic[KAKA_TOPIC_NAME_MAX - 1] = '\0';
		partition =
		    (uint32_t)rec.key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX] |
		    ((uint32_t)rec.key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 1] << 8) |
		    ((uint32_t)rec.key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 2] << 16) |
		    ((uint32_t)rec.key[KAKA_GROUP_NAME_MAX + KAKA_TOPIC_NAME_MAX + 3] << 24);
		for (b = 0; b < GRP_VAL_LEN; b++)
			offset |= (uint64_t)rec.value[b] << (8 * b);
		(void)grp_upsert(tab, group, topic, partition, offset);
	}
}

/* Take the next request from the mailbox, waiting up to timeout_ns
 * (-1: for ever).  Returns 1, or 0 when none came. */
static int
grp_recv(struct grp_req *req, int64_t timeout_ns)
{
	void *msg;
	size_t mlen;

	for (;;) {
		if (xtc_recv(&msg, &mlen, timeout_ns) != XTC_OK || msg == NULL)
			return 0;
		if (mlen >= sizeof *req) {
			memcpy(req, msg, sizeof *req);
			xtc_free(msg);
			return 1;
		}
		xtc_free(msg);                  /* not a request: skip it */
	}
}

static void
coordinator_proc(void *arg)
{
	struct coord_arg *ca = arg;
	struct grp_req reqs[GRP_BATCH];
	struct grp_entry *tab;
	plog_t *log = NULL;
	int has_dir, held = 0;

	tab = calloc(GRP_MAX_ENTRIES, sizeof *tab);
	if (tab == NULL) {
		free(ca);
		return;
	}
	has_dir = ca != NULL && ca->has_dir;
	if (has_dir) {
		if (plog_create_ex(ca->dir, 0, &log) != 0)
			log = NULL;
		else
			grp_replay(log, tab);
	}
	free(ca);

	for (;;) {
		struct grp_reply rep;
		int nb = 1, room, i, ok;

		/* reqs[0] is the next request: the one the last batch read
		 * past its end, or a new one. */
		if (!held && !grp_recv(&reqs[0], -1))
			break;
		held = 0;
		memset(&rep, 0, sizeof rep);
		rep.tag = reqs[0].tag;

		if (reqs[0].op == GRP_SHUTDOWN) {
			rep.ok = 1;
			(void)xtc_send(reqs[0].reply, &rep, sizeof rep);
			break;
		}
		if (reqs[0].op == GRP_FETCH) {
			uint64_t off = 0;
			rep.ok = 1;
			rep.found = grp_find(tab, reqs[0].group, reqs[0].topic,
			    reqs[0].partition, &off);
			rep.offset = rep.found ? off : 0;
			(void)xtc_send(reqs[0].reply, &rep, sizeof rep);
			continue;
		}
		if (reqs[0].op != GRP_COMMIT) {
			(void)xtc_send(reqs[0].reply, &rep, sizeof rep);
			continue;
		}

		/* Gather the COMMITs already queued behind this one, stopping
		 * at the first request of another kind (it is answered after
		 * the batch, in its turn) and never taking more than the
		 * table has room for, so that no commit of a batch can be
		 * refused for a full table after it was made durable.
		 * shortcut: every commit counts as a new key, so a table
		 * within GRP_BATCH of full syncs smaller groups (each commit
		 * by itself when full); count the new keys, or batch only
		 * known ones, if a nearly full table must stay fast. */
		room = GRP_MAX_ENTRIES - grp_count(tab);
		while (nb < GRP_BATCH && nb < room && grp_recv(&reqs[nb], 0)) {
			if (reqs[nb].op != GRP_COMMIT) {
				held = 1;
				break;
			}
			nb++;
		}

		/* Durable first, then visible; the acks follow both.  A lone
		 * commit of a new key is refused when the table is full. */
		ok = !(has_dir && log == NULL) && !(room == 0 &&
		    !grp_find(tab, reqs[0].group, reqs[0].topic,
		    reqs[0].partition, NULL));
		for (i = 0; ok && i < nb; i++)
			ok = grp_append(log, &reqs[i]) == 0;
		if (ok && log != NULL)
			ok = plog_sync(log) == 0;
		for (i = 0; i < nb; i++) {
			memset(&rep, 0, sizeof rep);
			rep.tag = reqs[i].tag;
			rep.ok = ok && grp_upsert(tab, reqs[i].group,
			    reqs[i].topic, reqs[i].partition,
			    reqs[i].offset) == 0;
			if (rep.ok)
				rep.offset = reqs[i].offset;
			(void)xtc_send(reqs[i].reply, &rep, sizeof rep);
		}
		if (held)
			reqs[0] = reqs[nb];
	}

	if (log != NULL)
		plog_destroy(log);
	free(tab);
}

int
group_coordinator_spawn(xtc_loop_t *loop, xtc_pid_t *out)
{
	return group_coordinator_spawn_ex(loop, NULL, out);
}

int
group_coordinator_spawn_ex(xtc_loop_t *loop, const char *dir, xtc_pid_t *out)
{
	xtc_proc_opts_t opts = XTC_PROC_OPTS_INIT;
	struct coord_arg *ca;

	ca = calloc(1, sizeof *ca);
	if (ca == NULL)
		return XTC_E_NOMEM;
	if (dir != NULL && dir[0] != '\0') {
		ca->has_dir = 1;
		strncpy(ca->dir, dir, sizeof ca->dir - 1);
	}
	opts.name = "group-coordinator";
	if (xtc_proc_spawn(loop, coordinator_proc, ca, &opts, out) != XTC_OK) {
		free(ca);
		return XTC_E_INVAL;
	}
	return XTC_OK;
}

/* ---- in-process self-test ---- */

struct grp_test_state {
	int        result;
	xtc_pid_t  coord;
	int        acked;        /* commits acked (group_batch_selftest) */
};

static int
grp_call(xtc_pid_t coord, const struct grp_req *req, struct grp_reply *rep)
{
	void *msg;
	size_t mlen;

	if (xtc_send(coord, req, sizeof *req) != XTC_OK)
		return -1;
	if (xtc_recv(&msg, &mlen, 2000LL * 1000000) != XTC_OK || msg == NULL)
		return -1;
	if (mlen >= sizeof *rep)
		memcpy(rep, msg, sizeof *rep);
	xtc_free(msg);
	return 0;
}

static void
grp_test_client(void *arg)
{
	struct grp_test_state *st = arg;
	struct grp_req req;
	struct grp_reply rep;

	/* 1. FETCH before any commit: not found. */
	memset(&req, 0, sizeof req);
	req.op = GRP_FETCH; req.reply = xtc_self(); req.tag = 1;
	strcpy(req.group, "g1"); strcpy(req.topic, "t"); req.partition = 0;
	if (grp_call(st->coord, &req, &rep) != 0 || !rep.ok || rep.found) {
		st->result = 1; goto done;
	}

	/* 2. COMMIT g1/t/0 = 50, then FETCH returns 50. */
	req.op = GRP_COMMIT; req.tag = 2; req.offset = 50;
	if (grp_call(st->coord, &req, &rep) != 0 || !rep.ok) {
		st->result = 2; goto done;
	}
	req.op = GRP_FETCH; req.tag = 3; req.offset = 0;
	if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
	    rep.offset != 50) {
		st->result = 3; goto done;
	}

	/* 3. Last write wins: COMMIT 100, FETCH returns 100. */
	req.op = GRP_COMMIT; req.tag = 4; req.offset = 100;
	if (grp_call(st->coord, &req, &rep) != 0 || !rep.ok) {
		st->result = 4; goto done;
	}
	req.op = GRP_FETCH; req.tag = 5; req.offset = 0;
	if (grp_call(st->coord, &req, &rep) != 0 || rep.offset != 100) {
		st->result = 5; goto done;
	}

	/* 4. Group isolation: a different group sees no offset. */
	memset(req.group, 0, sizeof req.group); strcpy(req.group, "g2");
	req.op = GRP_FETCH; req.tag = 6;
	if (grp_call(st->coord, &req, &rep) != 0 || rep.found) {
		st->result = 6; goto done;
	}

	/* 5. Partition isolation: same group, partition 1, no offset. */
	strcpy(req.group, "g1"); req.partition = 1;
	req.op = GRP_FETCH; req.tag = 7;
	if (grp_call(st->coord, &req, &rep) != 0 || rep.found) {
		st->result = 7; goto done;
	}

	st->result = 0;
done:
	memset(&req, 0, sizeof req);
	req.op = GRP_SHUTDOWN; req.reply = xtc_self(); req.tag = 999;
	(void)grp_call(st->coord, &req, &rep);
}

int
group_selftest(void)
{
	xtc_loop_t *loop = NULL;
	struct grp_test_state st;
	xtc_proc_opts_t opts = XTC_PROC_OPTS_INIT;
	xtc_pid_t client;

	memset(&st, 0, sizeof st);
	if (xtc_loop_create(&loop) != XTC_OK)
		return -1;
	if (group_coordinator_spawn(loop, &st.coord) != XTC_OK)
		return -1;
	opts.name = "group-test-client";
	if (xtc_proc_spawn(loop, grp_test_client, &st, &opts, &client)
	    != XTC_OK)
		return -1;
	if (xtc_loop_run(loop) != XTC_OK)
		return -1;
	return st.result;
}

/* ---- durability self-test (two coordinator lifetimes) ---- */

struct grp_persist_state {
	int        result;
	int        mode;     /* 0 = commit phase, 1 = verify phase */
	xtc_pid_t  coord;
};

static void
grp_persist_client(void *arg)
{
	struct grp_persist_state *st = arg;
	struct grp_req req;
	struct grp_reply rep;

	memset(&req, 0, sizeof req);
	req.reply = xtc_self();
	strcpy(req.topic, "t");

	if (st->mode == 0) {
		/* Commit three offsets across two groups/partitions. */
		strcpy(req.group, "g1"); req.partition = 0;
		req.op = GRP_COMMIT; req.tag = 1; req.offset = 111;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.ok)
			{ st->result = 1; goto done; }
		req.partition = 1; req.tag = 2; req.offset = 222;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.ok)
			{ st->result = 2; goto done; }
		memset(req.group, 0, sizeof req.group); strcpy(req.group, "g2");
		req.partition = 0; req.tag = 3; req.offset = 333;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.ok)
			{ st->result = 3; goto done; }
		/* Re-commit g1/t/0 to a higher offset; replay must keep this. */
		strcpy(req.group, "g1"); req.partition = 0;
		req.tag = 4; req.offset = 150;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.ok)
			{ st->result = 4; goto done; }
		st->result = 0;
	} else {
		/* After replay, the committed offsets must be present. */
		strcpy(req.group, "g1"); req.partition = 0;
		req.op = GRP_FETCH; req.tag = 10;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
		    rep.offset != 150)            /* last write wins survived */
			{ st->result = 10; goto done; }
		req.partition = 1; req.tag = 11;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
		    rep.offset != 222)
			{ st->result = 11; goto done; }
		memset(req.group, 0, sizeof req.group); strcpy(req.group, "g2");
		req.partition = 0; req.tag = 12;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
		    rep.offset != 333)
			{ st->result = 12; goto done; }
		st->result = 0;
	}
done:
	memset(&req, 0, sizeof req);
	req.op = GRP_SHUTDOWN; req.reply = xtc_self(); req.tag = 999;
	(void)grp_call(st->coord, &req, &rep);
}

static int
grp_persist_phase(const char *dir, int mode)
{
	xtc_loop_t *loop = NULL;
	struct grp_persist_state st;
	xtc_proc_opts_t opts = XTC_PROC_OPTS_INIT;
	xtc_pid_t client;

	memset(&st, 0, sizeof st);
	st.mode = mode;
	if (xtc_loop_create(&loop) != XTC_OK)
		return -1;
	if (group_coordinator_spawn_ex(loop, dir, &st.coord) != XTC_OK)
		return -1;
	opts.name = "group-persist-client";
	if (xtc_proc_spawn(loop, grp_persist_client, &st, &opts, &client)
	    != XTC_OK)
		return -1;
	if (xtc_loop_run(loop) != XTC_OK)
		return -1;
	return st.result;
}

int
group_persist_selftest(const char *dir)
{
	int rc;

	rc = grp_persist_phase(dir, 0);   /* commit, then coordinator exits */
	if (rc != 0)
		return rc;
	/* A fresh coordinator over the same dir must replay the offsets. */
	return grp_persist_phase(dir, 1);
}

/* ---- group-commit self-test ---- */

#define GRP_BATCH_N     32
#define GRP_ORDER_LAST  12      /* the last offset committed for "order" */

static int g_grp_syncs;
static int g_grp_sync_fail;     /* 1: the next sync fails (once) */

/* Stands in for the data sync: it gives up the loop, as a sync does,
 * and counts once it is back, so a client that holds an ack can tell
 * whether the sync behind it is over.  No real fdatasync: the test
 * commits a thousand keys one at a time to fill the table.  It fails,
 * once, when g_grp_sync_fail is set. */
static int
grp_count_sync(int fd)
{
	(void)fd;
	xtc_yield();
	xtc_atomic_fetch_add_i32(&g_grp_syncs, 1, xtc_mo_seq_cst);
	if (xtc_atomic_exchange_i32(&g_grp_sync_fail, 0, xtc_mo_seq_cst))
		return -5;              /* -EIO */
	return 0;
}

/* Queue one COMMIT of (group, partition 0) = offset, tagged `tag`. */
static int
grp_queue(xtc_pid_t coord, const char *group, uint32_t tag, uint64_t offset)
{
	struct grp_req req;

	memset(&req, 0, sizeof req);
	req.op = GRP_COMMIT;
	req.reply = xtc_self();
	req.tag = tag;
	req.offset = offset;
	strcpy(req.topic, "t");
	strncpy(req.group, group, sizeof req.group - 1);
	return xtc_send(coord, &req, sizeof req) == XTC_OK ? 0 : -1;
}

/* Wait for the reply carrying `tag` (replies arrive in request order)
 * and check that the commit was acked (want 1) or refused (want 0). */
static int
grp_await(struct grp_test_state *st, uint32_t tag, int want)
{
	struct grp_reply rep;
	void *msg;
	size_t mlen;

	memset(&rep, 0, sizeof rep);
	if (xtc_recv(&msg, &mlen, 2000LL * 1000000) != XTC_OK || msg == NULL)
		return -1;
	if (mlen >= sizeof rep)
		memcpy(&rep, msg, sizeof rep);
	xtc_free(msg);
	if (mlen < sizeof rep || rep.tag != tag || rep.ok != want)
		return -1;
	st->acked += rep.ok;
	return 0;
}

static void
grp_batch_client(void *arg)
{
	struct grp_test_state *st = arg;
	struct grp_req req;
	struct grp_reply rep;
	char name[KAKA_GROUP_NAME_MAX];
	void *msg;
	size_t mlen;
	int i, s0, free_keys = GRP_MAX_ENTRIES - GRP_BATCH_N - 1;

	memset(&req, 0, sizeof req);
	req.reply = xtc_self();
	strcpy(req.topic, "t");

	/* 1. The first commit of GRP_BATCH_N keys, one at a time. */
	for (i = 0; i < GRP_BATCH_N; i++) {
		snprintf(name, sizeof name, "g%d", i);
		if (grp_queue(st->coord, name, 1, 1) != 0 ||
		    grp_await(st, 1, 1) != 0) { st->result = 1; goto done; }
	}

	/* 2. A commit of each of them, queued together before the
	 *    coordinator runs: all are acked, none before a sync has
	 *    returned, and they share syncs.  A FETCH round trip first:
	 *    its reply follows everything the coordinator did for the
	 *    commits above, so the sync count read after it is settled. */
	req.op = GRP_FETCH;
	strcpy(req.group, "g0");
	req.tag = 2;
	if (grp_call(st->coord, &req, &rep) != 0 || !rep.found) {
		st->result = 2; goto done;
	}
	s0 = xtc_atomic_load_i32(&g_grp_syncs, xtc_mo_seq_cst);
	for (i = 0; i < GRP_BATCH_N; i++) {
		snprintf(name, sizeof name, "g%d", i);
		if (grp_queue(st->coord, name, 10 + (uint32_t)i,
		    1000 + (uint64_t)i) != 0) { st->result = 2; goto done; }
	}
	for (i = 0; i < GRP_BATCH_N; i++) {
		if (grp_await(st, 10 + (uint32_t)i, 1) != 0) {
			st->result = 2; goto done;
		}
		if (xtc_atomic_load_i32(&g_grp_syncs, xtc_mo_seq_cst) == s0) {
			st->result = 9; goto done;      /* acked, not synced */
		}
	}
	if (xtc_atomic_load_i32(&g_grp_syncs, xtc_mo_seq_cst) - s0 > 2) {
		st->result = 3; goto done;
	}

	/* 3. Each offset is the one its own commit carried. */
	req.op = GRP_FETCH;
	for (i = 0; i < GRP_BATCH_N; i++) {
		snprintf(req.group, sizeof req.group, "g%d", i);
		req.tag = 100 + (uint32_t)i;
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
		    rep.offset != 1000 + (uint64_t)i) {
			st->result = 4; goto done;
		}
	}

	/* 4. Arrival order holds across a batch: COMMIT 5, FETCH, COMMIT 9
	 *    queued together; the FETCH sees 5, a later one sees 9. */
	memset(req.group, 0, sizeof req.group);
	strcpy(req.group, "order");
	req.tag = 202;
	if (grp_queue(st->coord, "order", 201, 5) != 0 ||
	    xtc_send(st->coord, &req, sizeof req) != XTC_OK ||
	    grp_queue(st->coord, "order", 203, 9) != 0 ||
	    grp_await(st, 201, 1) != 0) { st->result = 5; goto done; }
	if (xtc_recv(&msg, &mlen, 2000LL * 1000000) != XTC_OK || msg == NULL ||
	    mlen < sizeof rep) { st->result = 6; goto done; }
	memcpy(&rep, msg, sizeof rep);
	xtc_free(msg);
	if (rep.tag != 202 || !rep.found || rep.offset != 5) {
		st->result = 6; goto done;
	}
	if (grp_await(st, 203, 1) != 0) { st->result = 7; goto done; }
	req.tag = 204;
	if (grp_call(st->coord, &req, &rep) != 0 || rep.offset != 9) {
		st->result = 8; goto done;
	}

	/* Two commits of one key in ONE batch (nothing between them): the
	 * later one wins, now and after a restart, which replays the log
	 * in the order it was written. */
	if (grp_queue(st->coord, "order", 205, 11) != 0 ||
	    grp_queue(st->coord, "order", 206, GRP_ORDER_LAST) != 0 ||
	    grp_await(st, 205, 1) != 0 || grp_await(st, 206, 1) != 0) {
		st->result = 16; goto done;
	}
	req.tag = 207;
	if (grp_call(st->coord, &req, &rep) != 0 ||
	    rep.offset != GRP_ORDER_LAST) { st->result = 16; goto done; }

	/* 5. Fill the table: of commits for more new keys than it has room
	 *    for, queued together, exactly the ones that fit are acked. */
	for (i = 0; i < free_keys + 3; i++) {
		snprintf(name, sizeof name, "f%d", i);
		if (grp_queue(st->coord, name, 1000 + (uint32_t)i, 1) != 0) {
			st->result = 10; goto done;
		}
	}
	for (i = 0; i < free_keys + 3; i++)
		if (grp_await(st, 1000 + (uint32_t)i, i < free_keys) != 0) {
			st->result = 11; goto done;
		}

	/* 6. On the full table, a new key, eight known keys and another
	 *    new key queued together: the new ones are refused, the known
	 *    ones acked. */
	if (grp_queue(st->coord, "x1", 300, 1) != 0) {
		st->result = 12; goto done;
	}
	for (i = 0; i < 8; i++) {
		snprintf(name, sizeof name, "g%d", i);
		if (grp_queue(st->coord, name, 301 + (uint32_t)i, 7) != 0) {
			st->result = 12; goto done;
		}
	}
	if (grp_queue(st->coord, "x2", 309, 1) != 0 ||
	    grp_await(st, 300, 0) != 0) { st->result = 12; goto done; }
	for (i = 0; i < 8; i++)
		if (grp_await(st, 301 + (uint32_t)i, 1) != 0) {
			st->result = 13; goto done;
		}
	if (grp_await(st, 309, 0) != 0) { st->result = 14; goto done; }
	st->result = 0;
done:
	memset(&req, 0, sizeof req);
	req.op = GRP_SHUTDOWN; req.reply = xtc_self(); req.tag = 999;
	(void)grp_call(st->coord, &req, &rep);
}

/* A restarted coordinator replays the log: every key must hold the
 * offset of its last acked commit, and a refused key must not be there.
 * (The live table cannot show what the log holds: the coordinator
 * updates it from the requests, not from what it appended.) */
static void
grp_reread_client(void *arg)
{
	struct grp_test_state *st = arg;
	struct grp_req req;
	struct grp_reply rep;
	int i, free_keys = GRP_MAX_ENTRIES - GRP_BATCH_N - 1;

	memset(&req, 0, sizeof req);
	req.op = GRP_FETCH;
	req.reply = xtc_self();
	strcpy(req.topic, "t");
	/* The 32 keys of the batch: the first eight were committed again
	 * on the full table. */
	st->result = 17;
	for (i = 0; i < GRP_BATCH_N; i++) {
		snprintf(req.group, sizeof req.group, "g%d", i);
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
		    rep.offset != (i < 8 ? 7 : 1000 + (uint64_t)i))
			goto done;
	}
	/* The key committed twice in one batch. */
	st->result = 18;
	strcpy(req.group, "order");
	if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
	    rep.offset != GRP_ORDER_LAST)
		goto done;
	/* The keys that filled the table, and the ones it refused. */
	st->result = 19;
	for (i = 0; i < free_keys + 3; i++) {
		snprintf(req.group, sizeof req.group, "f%d", i);
		if (grp_call(st->coord, &req, &rep) != 0 ||
		    rep.found != (i < free_keys) ||
		    (rep.found && rep.offset != 1))
			goto done;
	}
	strcpy(req.group, "x1");
	if (grp_call(st->coord, &req, &rep) != 0 || rep.found)
		goto done;
	st->result = 0;
done:
	memset(&req, 0, sizeof req);
	req.op = GRP_SHUTDOWN; req.reply = xtc_self(); req.tag = 999;
	(void)grp_call(st->coord, &req, &rep);
}

/* A failed sync under a batch: no commit of the batch is acked, none
 * becomes visible, and (the log is fail-stop after it) a later commit
 * is refused too.  What a RESTART then serves is not checked: the
 * refused commits were written before the sync that failed, so they
 * may be in the file and be replayed (as PROTOCOL.md says of a STORAGE
 * error: "may be partly on disk; it is not acked"). */
static void
grp_syncfail_client(void *arg)
{
	struct grp_test_state *st = arg;
	struct grp_req req;
	struct grp_reply rep;
	char name[KAKA_GROUP_NAME_MAX];
	int i;

	memset(&req, 0, sizeof req);
	req.op = GRP_FETCH;
	req.reply = xtc_self();
	strcpy(req.topic, "t");

	/* Four keys, committed and synced, one at a time. */
	for (i = 0; i < 4; i++) {
		snprintf(name, sizeof name, "s%d", i);
		if (grp_queue(st->coord, name, 1, 10) != 0 ||
		    grp_await(st, 1, 1) != 0) { st->result = 20; goto done; }
	}
	/* A commit of each, queued together; their sync fails. */
	xtc_atomic_store_i32(&g_grp_sync_fail, 1, xtc_mo_seq_cst);
	for (i = 0; i < 4; i++) {
		snprintf(name, sizeof name, "s%d", i);
		if (grp_queue(st->coord, name, 30 + (uint32_t)i, 20) != 0) {
			st->result = 20; goto done;
		}
	}
	for (i = 0; i < 4; i++)
		if (grp_await(st, 30 + (uint32_t)i, 0) != 0) {
			st->result = 21; goto done;
		}
	if (xtc_atomic_load_i32(&g_grp_sync_fail, xtc_mo_seq_cst)) {
		st->result = 22; goto done;             /* no sync ran */
	}
	/* The sync works again, the log does not: still refused. */
	if (grp_queue(st->coord, "s0", 40, 30) != 0 ||
	    grp_await(st, 40, 0) != 0) { st->result = 23; goto done; }
	/* Every key still shows its last ACKED offset. */
	for (i = 0; i < 4; i++) {
		snprintf(req.group, sizeof req.group, "s%d", i);
		if (grp_call(st->coord, &req, &rep) != 0 || !rep.found ||
		    rep.offset != 10) { st->result = 24; goto done; }
	}
	st->result = 0;
done:
	memset(&req, 0, sizeof req);
	req.op = GRP_SHUTDOWN; req.reply = xtc_self(); req.tag = 999;
	(void)grp_call(st->coord, &req, &rep);
}

/* Run `client` against a new coordinator on `dir` until both are done;
 * returns the client's result, or -1. */
static int
grp_run(const char *dir, xtc_proc_fn client, struct grp_test_state *st)
{
	xtc_loop_t *loop = NULL;
	xtc_proc_opts_t opts = XTC_PROC_OPTS_INIT;
	xtc_pid_t pid;

	opts.name = "group-batch-client";
	if (xtc_loop_create(&loop) != XTC_OK ||
	    group_coordinator_spawn_ex(loop, dir, &st->coord) != XTC_OK ||
	    xtc_proc_spawn(loop, client, st, &opts, &pid) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK)
		return -1;
	return st->result;
}

int
group_batch_selftest(const char *dir, int *syncs)
{
	struct grp_test_state st;
	struct stat sb;
	char path[300];
	int rc;

	memset(&st, 0, sizeof st);
	xtc_atomic_store_i32(&g_grp_syncs, 0, xtc_mo_seq_cst);
	plog_set_sync_hook(grp_count_sync);
	rc = grp_run(dir, grp_batch_client, &st);
	plog_set_sync_hook(NULL);
	if (syncs != NULL)
		*syncs = xtc_atomic_load_i32(&g_grp_syncs, xtc_mo_seq_cst);
	if (rc != 0)
		return rc;
	/* The log holds no refused commit: its size is that of the acked
	 * ones.  A record is a 20-byte header, the key and the value
	 * (partition.c), and this many fit the first segment. */
	snprintf(path, sizeof path, "%s/%020d.log", dir, 0);
	if (stat(path, &sb) != 0 || sb.st_size !=
	    (off_t)st.acked * (20 + GRP_KEY_LEN + GRP_VAL_LEN))
		return 15;
	/* And it holds every acked one, in order: a coordinator started
	 * on it serves what was acked. */
	return grp_run(dir, grp_reread_client, &st);
}

int
group_syncfail_selftest(const char *dir)
{
	struct grp_test_state st;
	int rc;

	memset(&st, 0, sizeof st);
	plog_set_sync_hook(grp_count_sync);
	rc = grp_run(dir, grp_syncfail_client, &st);
	xtc_atomic_store_i32(&g_grp_sync_fail, 0, xtc_mo_seq_cst);
	plog_set_sync_hook(NULL);
	return rc;
}
