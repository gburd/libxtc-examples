/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/05_rexis/db.c
 *	Key-value database with xtc_lrlock protection.
 */

#include "xtc_atomic.h"
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <unistd.h>

#include "db.h"
#include "xtc_sync.h"

/* Local helper wrapping xtc_clock_mono(). */
static inline int64_t xtc_now_ns(void) {
	int64_t t; t = xtc_clock_mono(); return t;
}

/*
 * Hash table stored in the lrlock data.  The buckets are a linear hash
 * (lhash.h): one bucket split per insert past load factor 1, so chains
 * stay ~1 entry however many keys arrive.  The table used to be a FIXED
 * array of n_buckets (65,536) chains: at 1M keys every lookup walked
 * ~15 entries (12.7% of server CPU in db_lookup) and a 5M-key load ran
 * 3.7x slower than Valkey's.
 *
 * shortcut: the table never shrinks (DEL/FLUSHDB keep the peak's 8 B per
 * bucket); add an lh_shrink when a workload needs that memory back.
 */
typedef struct db_table {
	lh_t         lh;
	size_t       n_keys;         /* this shard's keys (load factor) */
	size_t       expire_cursor;  /* next bucket db_expire_stale scans */
} db_table_t;

#include "bitcask.h"

/*
 * Exclusion across loops.  The lrlock double-buffers only the table
 * HEADER (db_table_t); the entries, chains and values are one shared
 * copy that writers change in place.  On one loop that is safe because no
 * reader or writer parks inside its section, so they never overlap.  With
 * connections on several loops (OS threads) a reader on one thread could
 * walk a chain while a writer on another frees it, so a shared db also
 * holds a parking reader/writer latch (xtc_arwlock: a waiter parks its
 * fiber, FIFO, a writer is not starved) for every section.
 *
 * A shared db is DB_SHARDS shards, each its own table, lrlock and latch;
 * a key lives in the shard its hash's high bits pick (the table's bucket
 * uses the low bits).  A command latches only its keys' shards, in
 * ascending order (db_lock), so writes to different shards run in
 * parallel on different loops.  With one latch for the whole keyspace a
 * SET at --loops=2 ran at a quarter of the one-loop rate.  One loop: one
 * shard, no latch, as before.  The key count and the dataset bytes are
 * keyspace-wide (the budgets are): atomics, reserved before an insert.
 */
#ifndef DB_SHARDS
#define DB_SHARDS 64            /* a power of two, <= 64 (db_keyset_t) */
#endif
#if DB_SHARDS > 64 || (DB_SHARDS & (DB_SHARDS - 1)) != 0
#error "DB_SHARDS must be a power of two of at most 64"
#endif

struct db_shard {
	xtc_lrlock_t  *lr;
	xtc_arwlock_t *mt;         /* NULL unless opts.shared */
};

struct db {
	struct db_shard *sh;
	int           nshard;
	int           expire_shard;  /* db_expire_stale's current shard */
	lh_key_t      hkey;          /* the key hash's secret (lh_hash) */
	size_t keys;                 /* live keys + in-flight reservations */
	int64_t mem;                 /* dataset bytes charged */
	db_opts_t     opts;
	bitcask_t    *bc;          /* persistence; NULL if disabled */
	int refused;               /* last db_malloc failed on the budget */
};

static struct db_shard *
shard_of(db_t *db, uint64_t h)
{
	return &db->sh[(size_t)(h >> 32) & (size_t)(db->nshard - 1)];
}

static const db_table_t *
rtable(db_t *db, uint64_t h)
{
	return xtc_lrlock_read_data(shard_of(db, h)->lr);
}

static db_table_t *
wtable(db_t *db, uint64_t h)
{
	return (db_table_t *)xtc_lrlock_write_data(shard_of(db, h)->lr);
}

/* One more key under --max-keys: reserved here, kept by the insert or
 * handed back (key_unreserve) when it fails. */
static int
key_reserve(db_t *db)
{
	size_t n = xtc_atomic_fetch_add_size(&db->keys, 1, xtc_mo_seq_cst);
	if (db->opts.max_keys > 0 && n >= db->opts.max_keys) {
		xtc_atomic_fetch_sub_size(&db->keys, 1, xtc_mo_seq_cst);
		return -1;
	}
	return 0;
}

static void
key_unreserve(db_t *db)
{
	xtc_atomic_fetch_sub_size(&db->keys, 1, xtc_mo_seq_cst);
}

/* ----- Memory tracking ----- */

static void *
db_malloc(db_t *db, size_t sz)
{
	void *p;
	int64_t was =
	    xtc_atomic_fetch_add_i64(&db->mem, (int64_t)sz, xtc_mo_seq_cst);
	if (db->opts.max_mem_bytes > 0 &&
	    was + (int64_t)sz > db->opts.max_mem_bytes) {
		xtc_atomic_fetch_sub_i64(&db->mem, (int64_t)sz, xtc_mo_seq_cst);
		xtc_atomic_store_i32(&db->refused, 1, xtc_mo_seq_cst);
		return NULL;
	}
	if (db->opts.res) {
		if (xtc_res_acquire(db->opts.res, XTC_RES_MEM_BYTES,
		                    (int64_t)sz) != XTC_OK) {
			xtc_atomic_fetch_sub_i64(&db->mem, (int64_t)sz,
			    xtc_mo_seq_cst);
			xtc_atomic_store_i32(&db->refused, 1, xtc_mo_seq_cst);
			return NULL;
		}
	}
	p = xtc_malloc(sz);
	if (p == NULL) {
		xtc_atomic_fetch_sub_i64(&db->mem, (int64_t)sz, xtc_mo_seq_cst);
		if (db->opts.res)
			xtc_res_release(db->opts.res, XTC_RES_MEM_BYTES,
			    (int64_t)sz);
	}
	return p;
}

static void
db_uncharge(db_t *db, size_t sz)
{
	xtc_atomic_fetch_sub_i64(&db->mem, (int64_t)sz, xtc_mo_seq_cst);
	if (db->opts.res)
		xtc_res_release(db->opts.res, XTC_RES_MEM_BYTES, (int64_t)sz);
}

static void
db_free(db_t *db, void *p, size_t sz)
{
	if (!p)
		return;
	xtc_free(p);
	db_uncharge(db, sz);
}

/* ----- String values (DB_REF_MIN, db.h) -----
 *
 * A value of DB_REF_MIN bytes or more is a db_blob: a reference count in
 * front of the bytes, so e->val.str.data (and every reader of it) is
 * unchanged.  The keyspace holds one reference; a reply that sends the
 * bytes straight from here (cmd_get) holds another until they leave. */
typedef struct db_blob {
	uint32_t refs;
	uint32_t         pad;
	uint64_t         pad2;      /* data stays 16-byte aligned */
	char             data[];
} db_blob_t;

static db_blob_t *
blob_of(const char *data)
{
	return (db_blob_t *)(void *)(data - offsetof(db_blob_t, data));
}

static size_t
val_size(size_t len)
{
	return len >= DB_REF_MIN ? sizeof(db_blob_t) + len + 1 : len + 1;
}

/* Room for a len-byte value (plus its NUL), charged; NULL if refused. */
static char *
val_alloc(db_t *db, size_t len)
{
	db_blob_t *b;

	if (len < DB_REF_MIN)
		return db_malloc(db, len + 1);
	if ((b = db_malloc(db, val_size(len))) == NULL)
		return NULL;
	xtc_atomic_store_u32(&b->refs, 1, xtc_mo_relaxed);
	return b->data;
}

static void
blob_release(const char *data)
{
	db_blob_t *b = blob_of(data);

	if (xtc_atomic_fetch_sub_u32(&b->refs, 1, xtc_mo_acq_rel) == 1)
		xtc_free(b);
}

/* The keyspace lets go of a value: its charge now, its memory once the
 * last holder has released it. */
static void
val_free(db_t *db, char *data, size_t len)
{
	if (data == NULL)
		return;
	if (len < DB_REF_MIN) {
		db_free(db, data, len + 1);
		return;
	}
	db_uncharge(db, val_size(len));
	blob_release(data);
}

/* REXIS_PLANT_NOREF is a planted bug for the test suite: holds and
 * releases do nothing, so a SET / DEL frees a value a parked reply is
 * still sending.  test_rexis_loopback /get_ref_outlives_overwrite must
 * fail with it (a heap-use-after-free under ASan, wrong bytes without). */
void
db_value_hold(const char *data)
{
#ifndef REXIS_PLANT_NOREF
	xtc_atomic_fetch_add_u32(&blob_of(data)->refs, 1, xtc_mo_relaxed);
#else
	(void)data;
#endif
}

void
db_value_release(const char *data)
{
#ifndef REXIS_PLANT_NOREF
	blob_release(data);
#else
	(void)data;
#endif
}

/* The table's own memory (directory + bucket segments) is keyspace
 * memory too: charged to the same budget, and a refusal only stops the
 * table growing (lhash.h). */
static void *
db_lh_alloc(void *ctx, size_t sz)
{
	db_t *db = ctx;
	void *p = db_malloc(db, sz);
	if (p != NULL)
		memset(p, 0, sz);
	return p;
}

static void
db_lh_free(void *ctx, void *p, size_t sz)
{
	db_t *db = ctx;
	db_free(db, p, sz);
}

/* ----- Entry helpers ----- */

static size_t
entry_size(size_t key_len)
{
	return sizeof(db_entry_t) + key_len + 1;
}

static db_entry_t *
entry_find(db_table_t *tbl, const char *key, size_t key_len, uint64_t h)
{
	lh_node_t *n;
	db_entry_t *e;
	for (n = *lh_slot(&tbl->lh, h); n; n = n->next) {
		e = (db_entry_t *)n;
		if (n->hash == h && e->key_len == key_len &&
		    memcmp(e->key, key, key_len) == 0)
			return e;
	}
	return NULL;
}

/* Link a new entry (key set, hash h; its key reserved, key_reserve) and
 * grow the shard's table past load 1. */
static void
entry_link(db_t *db, db_table_t *tbl, db_entry_t *e, uint64_t h)
{
	lh_node_t **slot = lh_slot(&tbl->lh, h);

	e->node.hash = h;
	e->node.next = *slot;
	*slot = &e->node;
	if (++tbl->n_keys > lh_buckets(&tbl->lh))
		(void)lh_grow(&tbl->lh, db_lh_alloc, db_lh_free, db);
}

static void
entry_free_value(db_t *db, db_entry_t *e)
{
	db_list_node_t *ln, *ln_next;
	db_hash_field_t *hf, *hf_next;

	switch (e->type) {
	case DB_VAL_STRING:
		val_free(db, e->val.str.data, e->val.str.len);
		break;
	case DB_VAL_LIST:
		for (ln = e->val.list.head; ln; ln = ln_next) {
			ln_next = ln->next;
			db_free(db, ln, sizeof(*ln) + ln->len + 1);
		}
		break;
	case DB_VAL_HASH:
		for (hf = e->val.hash.head; hf; hf = hf_next) {
			hf_next = hf->next;
			db_free(db, hf,
			        sizeof(*hf) + hf->key_len + hf->val_len + 2);
		}
		break;
	default:
		break;
	}
	e->type = DB_VAL_NONE;
}

static void
entry_remove(db_t *db, db_table_t *tbl, db_entry_t *e)
{
	lh_node_t **pp;

	for (pp = lh_slot(&tbl->lh, e->node.hash); *pp; pp = &(*pp)->next) {
		if (*pp == &e->node) {
			*pp = e->node.next;
			break;
		}
	}
	entry_free_value(db, e);
	db_free(db, e, entry_size(e->key_len));
	if (tbl->n_keys > 0)
		tbl->n_keys--;
	key_unreserve(db);
}

/*
 * The entry a write works on: NULL if the key does not exist, and an
 * expired key does not, whether or not the expire process has reached
 * it.  Such an entry is removed here, which needs no record in the log,
 * as the key's last one holds its expiry.
 */
static db_entry_t *
entry_live(db_t *db, db_table_t *tbl, const char *key, size_t key_len,
           uint64_t h)
{
	db_entry_t *e = entry_find(tbl, key, key_len, h);

	if (e != NULL && e->expire_at_ns > 0 &&
	    xtc_now_ns() >= e->expire_at_ns) {
		entry_remove(db, tbl, e);
		return NULL;
	}
	return e;
}

/* ----- lrlock callbacks ----- */

/* Op record for apply_op */
typedef struct db_op_hdr {
	db_op_kind_t kind;
	size_t       key_len;
	/* followed by key and op-specific payload */
} db_op_hdr_t;

static void
db_apply_op(void *data, const void *op, size_t op_size)
{
	/* This function is called from lrlock internals and cannot
	 * access the db_t handle directly.  For now we use a simple
	 * no-op since we're doing direct mutations in write_begin/end. */
	(void)data;
	(void)op;
	(void)op_size;
}

static void
db_sync(void *dst, const void *src, size_t sz)
{
	memcpy(dst, src, sz);
}

/* ----- Persistence (Bitcask) -----
 *
 * Every command logs the RESULTING state of the key it changed, not the
 * operation, in ONE record: INCR logs the new number, LPUSH the whole
 * list (once, after all its elements: the element writers do not log,
 * the command calls db_persist), a write that removes the key (DEL, the
 * last LPOP or HDEL) a tombstone, a multi-key DEL one batch record of
 * tombstones, and FLUSHDB one flush record.  So a crash in the middle
 * of a command leaves the log before it or after it, never between.
 * Bitcask keeps the latest record per key, so replay sets each
 * surviving key once, in its final form, and nothing depends on the
 * order of operations or on replaying them twice.  The value type
 * travels in the record's tag and the expiry in its expire_at
 * (wall-clock ns, so it means the same instant after a restart; the
 * in-memory expiry is monotonic and is converted both ways).  A key
 * whose expiry has passed is dropped by bitcask's recovery and merge.
 *
 * shortcut: a list or hash write logs the whole value, so the bytes
 * logged per command grow with the value's size; log per-element
 * records (and replay them in order) if large lists or hashes need it.
 *
 * Value encodings (lengths are u32, network byte order):
 *   string (tag 0)  the bytes.
 *   list   (tag 2)  per element, head first: len, bytes.
 *   hash   (tag 3)  per field, oldest first: key len, key, value len,
 *                   value.  Replay HSETs them in that order, and HSET
 *                   adds at the head, so the field order comes back.
 */

static void
put_be32(char *p, uint32_t v)
{
	p[0] = (char)(v >> 24); p[1] = (char)(v >> 16);
	p[2] = (char)(v >> 8);  p[3] = (char)v;
}

static uint32_t
get_be32(const char *p)
{
	const unsigned char *u = (const unsigned char *)p;
	return ((uint32_t)u[0] << 24) | ((uint32_t)u[1] << 16) |
	    ((uint32_t)u[2] << 8) | (uint32_t)u[3];
}

/* Wall-clock ns minus monotonic ns, now: adds to a monotonic expiry to
 * give the wall-clock one. */
static int64_t
wall_offset(void)
{
	return xtc_clock_real() - xtc_clock_mono();
}

/*
 * The log could not take a write that changed the keyspace.  The
 * change is in memory but would not survive a restart, and the client
 * has not been answered yet, so stop the server before it acknowledges
 * a write it cannot keep (the same fail-stop a database takes on a WAL
 * write error).
 */
static void
persist_fail(const char *key, size_t key_len, const char *what)
{
	fprintf(stderr, "rexis: persistence: cannot log %s%s%.*s%s; "
	    "stopping so no unlogged write is acknowledged\n", what,
	    key_len > 0 ? " of key '" : "",
	    (int)(key_len > 64 ? 64 : key_len), key,
	    key_len > 0 ? "'" : "");
	_exit(74);                      /* EX_IOERR */
}

/* Serialize a list or hash entry's value into a new xtc_malloc'd buffer
 * (*len bytes).  NULL if out of memory. */
static char *
persist_encode(const db_entry_t *e, size_t *len)
{
	const db_list_node_t *ln;
	const db_hash_field_t *hf, **fields;
	size_t n = 0, i;
	char *buf, *p;

	/* Size it. */
	if (e->type == DB_VAL_LIST) {
		for (ln = e->val.list.head; ln; ln = ln->next)
			n += 4 + ln->len;
	} else {
		for (hf = e->val.hash.head; hf; hf = hf->next)
			n += 8 + hf->key_len + hf->val_len;
	}
	if ((buf = xtc_malloc(n > 0 ? n : 1)) == NULL)
		return NULL;
	p = buf;

	/* A list goes head first. */
	if (e->type == DB_VAL_LIST) {
		for (ln = e->val.list.head; ln; ln = ln->next) {
			put_be32(p, (uint32_t)ln->len);
			memcpy(p + 4, ln->data, ln->len);
			p += 4 + ln->len;
		}
		*len = n;
		return buf;
	}

	/* A hash goes oldest (tail) first; the chain is singly linked, so
	 * walk it into an array and write that backwards. */
	fields = xtc_malloc((e->val.hash.count + 1) * sizeof *fields);
	if (fields == NULL) {
		xtc_free(buf);
		return NULL;
	}
	i = 0;
	for (hf = e->val.hash.head; hf; hf = hf->next)
		fields[i++] = hf;
	while (i-- > 0) {
		hf = fields[i];
		put_be32(p, (uint32_t)hf->key_len);
		memcpy(p + 4, hf->data, hf->key_len);
		p += 4 + hf->key_len;
		put_be32(p, (uint32_t)hf->val_len);
		memcpy(p + 4, hf->data + hf->key_len + 1, hf->val_len);
		p += 4 + hf->val_len;
	}
	xtc_free(fields);
	*len = n;
	return buf;
}

/*
 * Log `key`'s current state: its entry (value, type, expiry), or a
 * tombstone if it no longer exists.  Called by every write after it
 * changed the key, with the key's shard write-locked.  Does nothing
 * without --persist, or while the log itself is being replayed (bc is
 * NULL then).  A log write failure stops the server (persist_fail).
 */
static void
persist_key(db_t *db, const char *key, size_t key_len)
{
	uint64_t h;
	db_entry_t *e;
	bitcask_meta_t m = { 0, 0 };
	char *buf;
	size_t len;
	int rc;

	if (db->bc == NULL)
		return;
	h = lh_hash(&db->hkey, key, key_len);
	e = entry_find(wtable(db, h), key, key_len, h);
	if (e == NULL) {
		if (bitcask_del(db->bc, key, key_len) < 0)
			persist_fail(key, key_len, "the delete");
		return;
	}
	if (e->expire_at_ns != 0) {
		m.expire_at = e->expire_at_ns + wall_offset();
		if (m.expire_at <= 0)
			m.expire_at = 1;      /* long past, still "has expiry" */
	}
	if (e->type == DB_VAL_STRING) {
		rc = bitcask_put_meta(db->bc, key, key_len, e->val.str.data,
		    e->val.str.len, &m);
	} else {
		m.tag = (uint8_t)e->type;
		if ((buf = persist_encode(e, &len)) == NULL)
			persist_fail(key, key_len, "the value (out of memory)");
		rc = bitcask_put_meta(db->bc, key, key_len, buf, len, &m);
		xtc_free(buf);
	}
	if (rc != 0)
		persist_fail(key, key_len, "the value (an I/O error, a "
		    "value over the log's 512 MiB limit, or no memory for "
		    "the log's index)");
}

/* Forward decls: the writes replay rebuilds an entry with. */
static int db_set_inmem(db_t *, const char *, size_t,
                        const char *, size_t);

/* Rebuild one list or hash from its encoding (persist_encode).
 * Returns 0, or -1 on a malformed encoding or a refused insert. */
static int
replay_decode(db_t *db, const char *key, size_t key_len, int type,
    const char *v, size_t n)
{
	size_t off = 0;
	uint32_t a, b;

	while (off < n) {
		if (n - off < 4 || (a = get_be32(v + off)) > n - off - 4)
			return -1;
		if (type == DB_VAL_LIST) {
			if (db_rpush(db, key, key_len, v + off + 4, a) < 0)
				return -1;
			off += 4 + (size_t)a;
			continue;
		}
		off += 4;
		if (n - off - a < 4 ||
		    (b = get_be32(v + off + a)) > n - off - a - 4)
			return -1;
		if (db_hset(db, key, key_len, v + off, a, v + off + a + 4,
		    b) < 0)
			return -1;
		off += (size_t)a + 4 + b;
	}
	return 0;
}

struct __replay_ctx {
	db_t      *db;
	bitcask_t *bc;
	int64_t    wall_off;   /* wall_offset() when the replay began */
	int        failed;
};

/* Rebuild one key from its live log entry (bitcask_iterate callback).
 * Returns nonzero to stop the iteration. */
static int
__replay_one(const void *key, size_t key_len, void *user)
{
	struct __replay_ctx *ctx = user;
	bitcask_meta_t m = { 0, 0 };
	size_t  vsz = 0;
	char   *val = NULL;
	int64_t exp;
	int     rc;

	if (bitcask_size(ctx->bc, key, key_len, &vsz) != 0 ||
	    bitcask_meta(ctx->bc, key, key_len, &m) != 0)
		return 0;
	if ((val = xtc_malloc(vsz + 1)) == NULL)
		goto fail;
	if (bitcask_get(ctx->bc, key, key_len, val, vsz, &vsz) != 0)
		goto fail;
	if (m.tag == 0)
		rc = db_set_inmem(ctx->db, key, key_len, val, vsz);
	else if (m.tag == DB_VAL_LIST || m.tag == DB_VAL_HASH)
		rc = replay_decode(ctx->db, key, key_len, m.tag, val, vsz);
	else
		rc = -1;
	if (rc != 0)
		goto fail;
	if (m.expire_at != 0) {
		/* A key that expires between recovery and here maps to a
		 * monotonic time in the past: still an expiry (> 0). */
		exp = m.expire_at - ctx->wall_off;
		(void)db_expire(ctx->db, key, key_len, exp > 0 ? exp : 1);
	}
	xtc_free(val);
	return 0;
fail:
	fprintf(stderr, "rexis: persistence: cannot rebuild key '%.*s' "
	    "from the log (type %u, %zu bytes)\n",
	    (int)(key_len > 64 ? 64 : key_len), (const char *)key,
	    (unsigned)m.tag, vsz);
	xtc_free(val);
	ctx->failed = 1;
	return 1;
}

/* Load the log into the keyspace.  Writes made here are not logged
 * again: db->bc is cleared while it runs.  Returns 0, or -1 if a key
 * could not be rebuilt (a budget too small for the data, or a
 * malformed record). */
static int
db_persist_replay(db_t *db)
{
	struct __replay_ctx ctx = { db, db->bc, wall_offset(), 0 };

	db->bc = NULL;
	(void)bitcask_iterate(ctx.bc, __replay_one, &ctx);
	db->bc = ctx.bc;
	return ctx.failed ? -1 : 0;
}

/* ----- Public API ----- */

/* Free shards [0, n): their entries, tables, lrlocks and latches. */
static void
shards_destroy(db_t *db, int n)
{
	db_table_t *tbl;
	size_t i;
	lh_node_t *ln, *ln_next;
	db_entry_t *e;
	int k;

	for (k = 0; k < n; k++) {
		/* Free all entries in the write copy, then the table (both
		 * release their budget charge). */
		tbl = xtc_lrlock_write_begin(db->sh[k].lr);
		for (i = 0; tbl->lh.dir != NULL && i < lh_buckets(&tbl->lh);
		    i++) {
			for (ln = *lh_bucket(&tbl->lh, i); ln; ln = ln_next) {
				ln_next = ln->next;
				e = (db_entry_t *)ln;
				entry_free_value(db, e);
				db_free(db, e, entry_size(e->key_len));
			}
		}
		if (tbl->lh.dir != NULL)
			lh_destroy(&tbl->lh, db_lh_free, db);
		xtc_lrlock_write_end(db->sh[k].lr);
		xtc_lrlock_destroy(db->sh[k].lr);
		xtc_arwlock_destroy(db->sh[k].mt);
	}
	xtc_free(db->sh);
	db->sh = NULL;
}

/* Create shard k: its lrlock, latch (shared db) and empty table.  The
 * bucket table is charged to the shared budget (db_lh_alloc), so the
 * budget's total is exactly what INFO reports as used_memory (keyspace
 * + client buffers).  A cap below it cannot hold an empty keyspace:
 * XTC_E_RESOURCE. */
static int
shard_init(db_t *db, int k)
{
	xtc_lrlock_opts_t lr_opts = XTC_LRLOCK_OPTS_INIT;
	struct db_shard *sh = &db->sh[k];
	db_table_t *tbl;
	size_t nb = db->opts.n_buckets / (size_t)db->nshard;

	lr_opts.name = "rexis_db";
	lr_opts.apply_fn = db_apply_op;
	lr_opts.sync_fn = db_sync;
	lr_opts.oplog_capacity = 64;     /* no ops are logged (db_apply_op) */
	if (xtc_lrlock_create(sizeof(db_table_t), &lr_opts, &sh->lr) != XTC_OK)
		return XTC_E_NOMEM;
	if (db->opts.shared && xtc_arwlock_create(&sh->mt) != XTC_OK) {
		xtc_lrlock_destroy(sh->lr);
		return XTC_E_NOMEM;
	}
	tbl = xtc_lrlock_write_begin(sh->lr);
	memset(tbl, 0, sizeof(*tbl));
	if (lh_init(&tbl->lh, nb, db_lh_alloc, db_lh_free, db) != 0) {
		xtc_lrlock_write_end(sh->lr);
		xtc_lrlock_destroy(sh->lr);
		xtc_arwlock_destroy(sh->mt);
		return xtc_atomic_load_i32(&db->refused, xtc_mo_seq_cst) ?
		    XTC_E_RESOURCE :
		    XTC_E_NOMEM;
	}
	xtc_lrlock_publish_full_sync(sh->lr);
	xtc_lrlock_write_end(sh->lr);

	/* publish_full_sync copied the table struct into the other copy, so
	 * both copies now share this one bucket table (every write_end does
	 * the same full sync).  A second table used to be allocated here and
	 * the next full sync overwrote one copy's pointer with the other's,
	 * leaking 512 KiB per db_create (ASan, test_db_persist). */

	xtc_lrlock_mark_ready(sh->lr);
	return XTC_OK;
}

int
db_create(const db_opts_t *opts, db_t **out)
{
	db_t *db;
	int rc, k;

	if (!out)
		return XTC_E_INVAL;

	if ((db = xtc_calloc(1, sizeof(*db))) == NULL)
		return XTC_E_NOMEM;

	if (lh_key_init(&db->hkey) != 0) {
		xtc_free(db);
		return XTC_E_IO;
	}
	db->opts = opts ? *opts : (db_opts_t)DB_OPTS_DEFAULT;
	if (db->opts.n_buckets == 0)
		db->opts.n_buckets = 65536;
	db->nshard = db->opts.shared ? DB_SHARDS : 1;
	if ((db->sh = xtc_calloc((size_t)db->nshard, sizeof *db->sh)) == NULL) {
		xtc_free(db);
		return XTC_E_NOMEM;
	}
	for (k = 0; k < db->nshard; k++) {
		if ((rc = shard_init(db, k)) != XTC_OK) {
			shards_destroy(db, k);
			xtc_free(db);
			return rc;
		}
	}

	/* Open Bitcask for persistence if configured. */
	if (db->opts.persist_dir != NULL) {
		if (bitcask_open(db->opts.persist_dir, &db->bc) != 0) {
			shards_destroy(db, db->nshard);
			xtc_free(db);
			return XTC_E_INTERNAL;
		}
		/* Replay live keys from the bitcask into the in-memory
		 * table (db_persist_replay: each key once, in its final
		 * form, not written back to the log).  The replay
		 * mutates the write copy, so it is a write transaction
		 * like any other: without the publish in db_write_end the
		 * readers kept the empty header (DBSIZE 0 after every
		 * restart until the first write command). */
		db_write_begin(db);
		rc = db_persist_replay(db);
		db_write_end(db);
		if (rc != 0) {
			db_destroy(db);
			return XTC_E_INTERNAL;
		}
	}

	*out = db;
	return XTC_OK;
}

void
db_destroy(db_t *db)
{
	if (!db)
		return;
	shards_destroy(db, db->nshard);
	if (db->bc != NULL) bitcask_close(db->bc);
	xtc_free(db);
}

db_keyset_t
db_key_shard(db_t *db, const char *key, size_t key_len)
{
	if (db->nshard == 1)
		return 1;
	return (db_keyset_t)1 << ((lh_hash(&db->hkey, key, key_len) >> 32) &
	    (uint64_t)(db->nshard - 1));
}

/* Index of the lowest set bit of a non-zero set. */
static int
set_low(db_keyset_t set)
{
#if defined(__GNUC__) || defined(__clang__)
	return __builtin_ctzll(set);
#else
	int k = 0;
	while ((set & 1) == 0) {
		set >>= 1;
		k++;
	}
	return k;
#endif
}

/* Latch the shards of `set` (shared db), then enter their lrlock
 * sections, in ascending shard order: two commands that need
 * overlapping sets cannot deadlock. */
void
db_lock(db_t *db, db_keyset_t set, int write)
{
	int k;

	if (db->nshard < 64)
		set &= ((db_keyset_t)1 << db->nshard) - 1;
	for (; set != 0; set &= set - 1) {
		k = set_low(set);
		if (db->sh[k].mt != NULL)
			(void)(write ? xtc_arwlock_wrlock(db->sh[k].mt, -1) :
			    xtc_arwlock_rdlock(db->sh[k].mt, -1));
		if (write)
			(void)xtc_lrlock_write_begin(db->sh[k].lr);
		else
			(void)xtc_lrlock_read_begin(db->sh[k].lr);
	}
}

void
db_unlock(db_t *db, db_keyset_t set, int write)
{
	int k;

	if (db->nshard < 64)
		set &= ((db_keyset_t)1 << db->nshard) - 1;
	for (; set != 0; set &= set - 1) {      /* any order releases */
		k = set_low(set);
		if (write) {
			xtc_lrlock_publish_full_sync(db->sh[k].lr);
			xtc_lrlock_write_end(db->sh[k].lr);
		} else {
			xtc_lrlock_read_end(db->sh[k].lr);
		}
		if (db->sh[k].mt != NULL)
			(void)xtc_arwlock_unlock(db->sh[k].mt);
	}
}

void
db_read_begin(db_t *db)
{
	db_lock(db, DB_ALL_SHARDS, 0);
}

void
db_read_end(db_t *db)
{
	db_unlock(db, DB_ALL_SHARDS, 0);
}

void
db_write_begin(db_t *db)
{
	db_lock(db, DB_ALL_SHARDS, 1);
}

void
db_write_end(db_t *db)
{
	db_unlock(db, DB_ALL_SHARDS, 1);
}

/* ----- Read operations ----- */

static const db_entry_t *
db_lookup(db_t *db, const char *key, size_t key_len)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	const db_table_t *tbl = rtable(db, h);
	const lh_node_t *n;
	const db_entry_t *e;

	for (n = *lh_slot(&tbl->lh, h); n; n = n->next) {
		e = (const db_entry_t *)n;
		if (n->hash == h && e->key_len == key_len &&
		    memcmp(e->key, key, key_len) == 0)
			return e;
	}
	return NULL;
}

int
db_get(db_t *db, const char *key, size_t key_len,
       const char **data, size_t *len)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	if (!e || e->type != DB_VAL_STRING)
		return -1;
	if (e->expire_at_ns > 0) {
		int64_t now = xtc_now_ns();
		if (now >= e->expire_at_ns)
			return -1;
	}
	*data = e->val.str.data;
	*len = e->val.str.len;
	return 0;
}

int
db_exists(db_t *db, const char *key, size_t key_len)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	if (!e)
		return 0;
	if (e->expire_at_ns > 0 && xtc_now_ns() >= e->expire_at_ns)
		return 0;
	return 1;
}

int64_t
db_ttl(db_t *db, const char *key, size_t key_len)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	int64_t now;

	if (!e)
		return -2;
	if (e->expire_at_ns == 0)
		return -1;
	now = xtc_now_ns();
	if (now >= e->expire_at_ns)
		return -2;
	return (e->expire_at_ns - now) / (1000LL * 1000 * 1000);
}

size_t
db_llen(db_t *db, const char *key, size_t key_len)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	if (!e || e->type != DB_VAL_LIST)
		return 0;
	if (e->expire_at_ns > 0 && xtc_now_ns() >= e->expire_at_ns)
		return 0;
	return e->val.list.count;
}

size_t
db_lrange(db_t *db, const char *key, size_t key_len,
          int64_t start, int64_t stop, db_visit_fn fn, void *user)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	const db_list_node_t *n;
	int64_t count, idx;

	if (!e || e->type != DB_VAL_LIST ||
	    (e->expire_at_ns > 0 && xtc_now_ns() >= e->expire_at_ns)) {
		fn(NULL, 0, NULL, 0, user);
		return 0;
	}

	count = (int64_t)e->val.list.count;
	if (start < 0) start = count + start;
	if (stop < 0)  stop = count + stop;
	if (start < 0) start = 0;
	if (stop >= count) stop = count - 1;
	if (start > stop)
		start = stop + 1;   /* empty range: still announce 0 */
	fn(NULL, (size_t)(stop - start + 1), NULL, 0, user);

	idx = 0;
	for (n = e->val.list.head; n && idx <= stop; n = n->next, idx++)
		if (idx >= start)
			fn(n->data, n->len, NULL, 0, user);
	return (size_t)(stop - start + 1);
}

int
db_hget(db_t *db, const char *key, size_t key_len,
        const char *field, size_t field_len,
        const char **data, size_t *len)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	const db_hash_field_t *f;

	if (!e || e->type != DB_VAL_HASH)
		return -1;
	if (e->expire_at_ns > 0 && xtc_now_ns() >= e->expire_at_ns)
		return -1;

	for (f = e->val.hash.head; f; f = f->next) {
		if (f->key_len == field_len &&
		    memcmp(f->data, field, field_len) == 0) {
			*data = f->data + f->key_len + 1;
			*len = f->val_len;
			return 0;
		}
	}
	return -1;
}

size_t
db_hlen(db_t *db, const char *key, size_t key_len)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	if (!e || e->type != DB_VAL_HASH)
		return 0;
	if (e->expire_at_ns > 0 && xtc_now_ns() >= e->expire_at_ns)
		return 0;
	return e->val.hash.count;
}

size_t
db_hscan(db_t *db, const char *key, size_t key_len,
         db_visit_fn fn, void *user)
{
	const db_entry_t *e = db_lookup(db, key, key_len);
	const db_hash_field_t *f;

	if (!e || e->type != DB_VAL_HASH ||
	    (e->expire_at_ns > 0 && xtc_now_ns() >= e->expire_at_ns)) {
		fn(NULL, 0, NULL, 0, user);
		return 0;
	}
	fn(NULL, e->val.hash.count, NULL, 0, user);
	for (f = e->val.hash.head; f; f = f->next)
		fn(f->data, f->key_len, f->data + f->key_len + 1, f->val_len,
		    user);
	return e->val.hash.count;
}

/* Simple glob matching: * matches any sequence, ? matches one char */
static int
glob_match(const char *pattern, size_t plen, const char *str, size_t slen)
{
	size_t pi = 0, si = 0;
	size_t star_pi = (size_t)-1, star_si = 0;

	while (si < slen) {
		if (pi < plen && (pattern[pi] == str[si] || pattern[pi] == '?')) {
			pi++; si++;
		} else if (pi < plen && pattern[pi] == '*') {
			star_pi = pi++;
			star_si = si;
		} else if (star_pi != (size_t)-1) {
			pi = star_pi + 1;
			si = ++star_si;
		} else {
			return 0;
		}
	}
	while (pi < plen && pattern[pi] == '*')
		pi++;
	return pi == plen;
}

size_t
db_keys(db_t *db, const char *pattern, size_t pattern_len,
        db_visit_fn fn, void *user)
{
	const db_table_t *tbl;
	int64_t now = xtc_now_ns();
	const lh_node_t *n;
	const db_entry_t *e;
	size_t i, count = 0;
	int pass, k;

	/* Pass 0 counts, pass 1 visits: same snapshot (every shard is held,
	 * db_read_begin), same `now`, so the announced count is exactly the
	 * number visited. */
	for (pass = 0; pass < 2; pass++) {
		if (pass == 1)
			fn(NULL, count, NULL, 0, user);
		for (k = 0; k < db->nshard; k++)
		for (tbl = xtc_lrlock_read_data(db->sh[k].lr), i = 0;
		    i < lh_buckets(&tbl->lh); i++) {
			for (n = *lh_bucket(&tbl->lh, i); n; n = n->next) {
				e = (const db_entry_t *)n;
				if (e->expire_at_ns > 0 && now >= e->expire_at_ns)
					continue;
				if (!glob_match(pattern, pattern_len, e->key,
				    e->key_len))
					continue;
				if (pass == 0)
					count++;
				else
					fn(e->key, e->key_len, NULL, 0, user);
			}
		}
	}
	return count;
}

/* Keyspace-wide counters: no section needed (atomics). */
size_t
db_key_count(db_t *db)
{
	return xtc_atomic_load_size(&db->keys, xtc_mo_seq_cst);
}

size_t
db_mem_used(db_t *db)
{
	int64_t m = xtc_atomic_load_i64(&db->mem, xtc_mo_seq_cst);
	return m > 0 ? (size_t)m : 0;
}

/* ----- Write operations ----- */

int
db_set(db_t *db, const char *key, size_t key_len,
       const char *val, size_t val_len)
{
	return db_set_ex(db, key, key_len, val, val_len, 0);
}

static int
db_set_inmem(db_t *db, const char *key, size_t key_len,
             const char *val, size_t val_len)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e;
	char *val_copy;

	if (key_len > DB_MAX_KEY_LEN)
		return -1;

	e = entry_find(tbl, key, key_len, h);
	if (e) {
		/* Replace existing */
		entry_free_value(db, e);
		val_copy = val_alloc(db, val_len);
		if (!val_copy)
			return -1;
		memcpy(val_copy, val, val_len);
		val_copy[val_len] = '\0';
		e->type = DB_VAL_STRING;
		e->val.str.data = val_copy;
		e->val.str.len = val_len;
		e->expire_at_ns = 0;
		return 0;
	}

	/* Check key limit */
	if (key_reserve(db) != 0)
		return -1;

	/* New entry */
	e = db_malloc(db, entry_size(key_len));
	if (!e) {
		key_unreserve(db);
		return -1;
	}

	val_copy = val_alloc(db, val_len);
	if (!val_copy) {
		db_free(db, e, entry_size(key_len));
		key_unreserve(db);
		return -1;
	}

	memcpy(val_copy, val, val_len);
	val_copy[val_len] = '\0';
	memcpy(e->key, key, key_len);
	e->key[key_len] = '\0';
	e->key_len = key_len;
	e->type = DB_VAL_STRING;
	e->expire_at_ns = 0;
	e->val.str.data = val_copy;
	e->val.str.len = val_len;

	entry_link(db, tbl, e, h);

	return 0;
}

int
db_set_ex(db_t *db, const char *key, size_t key_len,
          const char *val, size_t val_len, int64_t expire_ns)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e;
	char *val_copy;

	if (key_len > DB_MAX_KEY_LEN)
		return -1;

	e = entry_find(tbl, key, key_len, h);
	if (e) {
		/* Replace existing */
		entry_free_value(db, e);
		val_copy = val_alloc(db, val_len);
		if (!val_copy)
			return -1;
		memcpy(val_copy, val, val_len);
		val_copy[val_len] = '\0';
		e->type = DB_VAL_STRING;
		e->val.str.data = val_copy;
		e->val.str.len = val_len;
		e->expire_at_ns = expire_ns;
		goto persist;
	}

	/* Check key limit */
	if (key_reserve(db) != 0)
		return -1;

	/* New entry */
	e = db_malloc(db, entry_size(key_len));
	if (!e) {
		key_unreserve(db);
		return -1;
	}

	val_copy = val_alloc(db, val_len);
	if (!val_copy) {
		db_free(db, e, entry_size(key_len));
		key_unreserve(db);
		return -1;
	}

	memcpy(val_copy, val, val_len);
	val_copy[val_len] = '\0';
	memcpy(e->key, key, key_len);
	e->key[key_len] = '\0';
	e->key_len = key_len;
	e->type = DB_VAL_STRING;
	e->expire_at_ns = expire_ns;
	e->val.str.data = val_copy;
	e->val.str.len = val_len;

	entry_link(db, tbl, e, h);

persist:
	persist_key(db, key, key_len);
	return 0;
}

int
db_has(db_t *db, const char *key, size_t key_len)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);

	return entry_live(db, wtable(db, h), key, key_len, h) != NULL;
}

int
db_del(db_t *db, const char *key, size_t key_len)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);

	if (!e)
		return 0;
	entry_remove(db, tbl, e);
	persist_key(db, key, key_len);
	return 1;
}

/*
 * Delete n keys and log the deletes as one batch record, so a crash
 * keeps all of them or none.  Returns the number deleted, or -1 (out
 * of memory, nothing deleted).
 */
int
db_del_keys(db_t *db, const char *const *keys, const size_t *lens, int n)
{
	const void **gone;
	size_t *gone_len;
	uint64_t h;
	db_table_t *tbl;
	db_entry_t *e;
	int i, count = 0;

	/* Room for the deleted keys' names, before anything changes. */
	gone = xtc_malloc((size_t)(n > 0 ? n : 1) * sizeof *gone);
	gone_len = xtc_malloc((size_t)(n > 0 ? n : 1) * sizeof *gone_len);
	if (gone == NULL || gone_len == NULL) {
		xtc_free(gone);
		xtc_free(gone_len);
		return -1;
	}
	for (i = 0; i < n; i++) {
		h = lh_hash(&db->hkey, keys[i], lens[i]);
		tbl = wtable(db, h);
		if ((e = entry_live(db, tbl, keys[i], lens[i], h)) == NULL)
			continue;
		entry_remove(db, tbl, e);
		gone[count] = keys[i];
		gone_len[count] = lens[i];
		count++;
	}
	if (db->bc != NULL && count > 0 &&
	    bitcask_del_many(db->bc, gone, gone_len, (size_t)count) != 0)
		persist_fail(keys[0], lens[0], "the deletes");
	xtc_free(gone);
	xtc_free(gone_len);
	return count;
}

void
db_persist(db_t *db, const char *key, size_t key_len)
{
	persist_key(db, key, key_len);
}

int
db_expire(db_t *db, const char *key, size_t key_len, int64_t expire_ns)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);

	if (!e)
		return -1;
	e->expire_at_ns = expire_ns;
	persist_key(db, key, key_len);
	return 0;
}

/*
 * Parse a whole decimal integer into *out, accepting exactly what
 * Redis's string2ll accepts: "0", or an optional '-' and digits with no
 * leading zero (so "007" and "-0" are refused), in under 21 characters.
 * Returns 0, or -1 for anything else or a value outside int64_t.
 * Unlike atoll, it does not stop at the first non-digit and never
 * overflows.
 */
int
db_parse_i64(const char *s, size_t len, int64_t *out)
{
	uint64_t v = 0, lim = (uint64_t)INT64_MAX;
	size_t i = 0;
	int neg = 0;

	if (len == 1 && s[0] == '0') {
		*out = 0;
		return 0;
	}
	if (len >= 21)
		return -1;
	if (len > 0 && s[0] == '-') {
		neg = 1;
		lim++;                      /* -INT64_MIN */
		i = 1;
	}
	if (i == len || s[i] == '0')
		return -1;
	for (; i < len; i++) {
		if (s[i] < '0' || s[i] > '9')
			return -1;
		if (v > (lim - (uint64_t)(s[i] - '0')) / 10)
			return -1;
		v = v * 10 + (uint64_t)(s[i] - '0');
	}
	*out = neg ? (int64_t)(0 - v) : (int64_t)v;
	return 0;
}

int
db_incr(db_t *db, const char *key, size_t key_len, int64_t delta,
        int64_t *out)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);
	int64_t val = 0;
	char buf[32], *data;
	int n;

	if (e != NULL && e->type != DB_VAL_STRING)
		return DB_INCR_WRONGTYPE;
	if (e != NULL &&
	    db_parse_i64(e->val.str.data, e->val.str.len, &val) != 0)
		return DB_INCR_NOTINT;
	if (delta > 0 ? val > INT64_MAX - delta : val < INT64_MIN - delta)
		return DB_INCR_OVERFLOW;
	val += delta;
	n = snprintf(buf, sizeof buf, "%lld", (long long)val);
	if (e == NULL) {
		if (db_set(db, key, key_len, buf, (size_t)n) < 0)
			return DB_INCR_NOMEM;
	} else {
		/* As many digits as before go in the same place, which needs
		 * no memory.  Else the new value first: a refused INCR keeps
		 * the old one. */
		data = e->val.str.data;
		if ((size_t)n != e->val.str.len) {
			if ((data = val_alloc(db, (size_t)n)) == NULL)
				return DB_INCR_NOMEM;
			val_free(db, e->val.str.data, e->val.str.len);
		}
		memcpy(data, buf, (size_t)n + 1);
		e->val.str.data = data;
		e->val.str.len = (size_t)n;
		persist_key(db, key, key_len);
	}
	*out = val;
	return 0;
}

/* ----- List operations ----- */

static db_entry_t *
db_get_or_create_list(db_t *db, const char *key, size_t key_len)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);

	if (e) {
		if (e->type != DB_VAL_LIST)
			return NULL;
		return e;
	}

	/* Check key limit */
	if (key_reserve(db) != 0)
		return NULL;

	e = db_malloc(db, entry_size(key_len));
	if (!e) {
		key_unreserve(db);
		return NULL;
	}

	memcpy(e->key, key, key_len);
	e->key[key_len] = '\0';
	e->key_len = key_len;
	e->type = DB_VAL_LIST;
	e->expire_at_ns = 0;
	e->val.list.head = NULL;
	e->val.list.tail = NULL;
	e->val.list.count = 0;

	entry_link(db, tbl, e, h);

	return e;
}

int64_t
db_lpush(db_t *db, const char *key, size_t key_len,
         const char *val, size_t val_len)
{
	db_entry_t *e = db_get_or_create_list(db, key, key_len);
	db_list_node_t *n;

	if (!e)
		return -1;

	n = db_malloc(db, sizeof(*n) + val_len + 1);
	if (!n)
		return -1;

	memcpy(n->data, val, val_len);
	n->data[val_len] = '\0';
	n->len = val_len;
	n->prev = NULL;
	n->next = e->val.list.head;
	if (e->val.list.head)
		e->val.list.head->prev = n;
	else
		e->val.list.tail = n;
	e->val.list.head = n;
	e->val.list.count++;

	return (int64_t)e->val.list.count;
}

int64_t
db_rpush(db_t *db, const char *key, size_t key_len,
         const char *val, size_t val_len)
{
	db_entry_t *e = db_get_or_create_list(db, key, key_len);
	db_list_node_t *n;

	if (!e)
		return -1;

	n = db_malloc(db, sizeof(*n) + val_len + 1);
	if (!n)
		return -1;

	memcpy(n->data, val, val_len);
	n->data[val_len] = '\0';
	n->len = val_len;
	n->next = NULL;
	n->prev = e->val.list.tail;
	if (e->val.list.tail)
		e->val.list.tail->next = n;
	else
		e->val.list.head = n;
	e->val.list.tail = n;
	e->val.list.count++;

	return (int64_t)e->val.list.count;
}

int
db_lpop(db_t *db, const char *key, size_t key_len,
        db_pop_cb cb, void *user)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);
	db_list_node_t *n;

	if (!e || e->type != DB_VAL_LIST || !e->val.list.head)
		return 0;

	n = e->val.list.head;
	e->val.list.head = n->next;
	if (e->val.list.head)
		e->val.list.head->prev = NULL;
	else
		e->val.list.tail = NULL;
	e->val.list.count--;

	if (cb)
		cb(n->data, n->len, user);
	db_free(db, n, sizeof(*n) + n->len + 1);

	/* Remove empty list */
	if (e->val.list.count == 0)
		entry_remove(db, tbl, e);
	persist_key(db, key, key_len);

	return 1;
}

int
db_rpop(db_t *db, const char *key, size_t key_len,
        db_pop_cb cb, void *user)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);
	db_list_node_t *n;

	if (!e || e->type != DB_VAL_LIST || !e->val.list.tail)
		return 0;

	n = e->val.list.tail;
	e->val.list.tail = n->prev;
	if (e->val.list.tail)
		e->val.list.tail->next = NULL;
	else
		e->val.list.head = NULL;
	e->val.list.count--;

	if (cb)
		cb(n->data, n->len, user);
	db_free(db, n, sizeof(*n) + n->len + 1);

	/* Remove empty list */
	if (e->val.list.count == 0)
		entry_remove(db, tbl, e);
	persist_key(db, key, key_len);

	return 1;
}

/* ----- Hash operations ----- */

static db_entry_t *
db_get_or_create_hash(db_t *db, const char *key, size_t key_len)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);

	if (e) {
		if (e->type != DB_VAL_HASH)
			return NULL;
		return e;
	}

	/* Check key limit */
	if (key_reserve(db) != 0)
		return NULL;

	e = db_malloc(db, entry_size(key_len));
	if (!e) {
		key_unreserve(db);
		return NULL;
	}

	memcpy(e->key, key, key_len);
	e->key[key_len] = '\0';
	e->key_len = key_len;
	e->type = DB_VAL_HASH;
	e->expire_at_ns = 0;
	e->val.hash.head = NULL;
	e->val.hash.count = 0;

	entry_link(db, tbl, e, h);

	return e;
}

int
db_hset(db_t *db, const char *key, size_t key_len,
        const char *field, size_t field_len,
        const char *val, size_t val_len)
{
	db_entry_t *e = db_get_or_create_hash(db, key, key_len);
	db_hash_field_t *f, *prev = NULL;
	int added = 0;

	if (!e)
		return -1;

	/* Check if field exists */
	for (f = e->val.hash.head; f; prev = f, f = f->next) {
		if (f->key_len == field_len &&
		    memcmp(f->data, field, field_len) == 0) {
			/* Replace value */
			db_hash_field_t *nf = db_malloc(db,
			    sizeof(*nf) + field_len + val_len + 2);
			if (!nf)
				return -1;
			nf->key_len = field_len;
			nf->val_len = val_len;
			memcpy(nf->data, field, field_len);
			nf->data[field_len] = '\0';
			memcpy(nf->data + field_len + 1, val, val_len);
			nf->data[field_len + 1 + val_len] = '\0';
			nf->next = f->next;
			if (prev)
				prev->next = nf;
			else
				e->val.hash.head = nf;
			db_free(db, f,
			        sizeof(*f) + f->key_len + f->val_len + 2);
			return 0;
		}
	}

	/* New field */
	f = db_malloc(db, sizeof(*f) + field_len + val_len + 2);
	if (!f)
		return -1;
	f->key_len = field_len;
	f->val_len = val_len;
	memcpy(f->data, field, field_len);
	f->data[field_len] = '\0';
	memcpy(f->data + field_len + 1, val, val_len);
	f->data[field_len + 1 + val_len] = '\0';
	f->next = e->val.hash.head;
	e->val.hash.head = f;
	e->val.hash.count++;
	added = 1;

	return added;
}

int
db_hdel(db_t *db, const char *key, size_t key_len,
        const char *field, size_t field_len)
{
	uint64_t h = lh_hash(&db->hkey, key, key_len);
	db_table_t *tbl = wtable(db, h);
	db_entry_t *e = entry_live(db, tbl, key, key_len, h);
	db_hash_field_t **pp, *f;

	if (!e || e->type != DB_VAL_HASH)
		return 0;

	for (pp = &e->val.hash.head; *pp; pp = &(*pp)->next) {
		f = *pp;
		if (f->key_len == field_len &&
		    memcmp(f->data, field, field_len) == 0) {
			*pp = f->next;
			db_free(db, f,
			        sizeof(*f) + f->key_len + f->val_len + 2);
			e->val.hash.count--;
			/* Remove empty hash */
			if (e->val.hash.count == 0)
				entry_remove(db, tbl, e);
			return 1;
		}
	}
	return 0;
}

void
db_flushdb(db_t *db)
{
	db_table_t *tbl;
	size_t i;
	lh_node_t *n, *n_next;
	db_entry_t *e;
	int k;

	for (k = 0; k < db->nshard; k++) {
		tbl = xtc_lrlock_write_data(db->sh[k].lr);
		for (i = 0; i < lh_buckets(&tbl->lh); i++) {
			for (n = *lh_bucket(&tbl->lh, i); n; n = n_next) {
				n_next = n->next;
				e = (db_entry_t *)n;
				entry_free_value(db, e);
				db_free(db, e, entry_size(e->key_len));
			}
			*lh_bucket(&tbl->lh, i) = NULL;
		}
		xtc_atomic_fetch_sub_size(&db->keys, tbl->n_keys,
		    xtc_mo_seq_cst);
		tbl->n_keys = 0;
	}
	if (db->bc != NULL && bitcask_flush(db->bc) != 0)
		persist_fail("", 0, "the flush");
}

int
db_expire_stale(db_t *db, int64_t now_ns, int max_scan)
{
	db_table_t *tbl;
	int removed = 0, scanned = 0, k, sh;
	size_t i, visited, nb;

	/* Resume where the last pass stopped and wrap, so successive passes
	 * sweep the whole table (Redis's active-expire cursor; DragonFly's
	 * DbTable::expire_cursor).  Restarting at bucket 0 every time kept
	 * rescanning the same first max_scan entries: expired keys behind
	 * them were never reclaimed.  A bucket is always finished, so a pass
	 * may look at up to one chain more than max_scan.  The cursor walks
	 * one shard, then the next. */
	for (k = 0; k < db->nshard && scanned < max_scan; k++) {
		sh = (db->expire_shard + k) % db->nshard;
		tbl = xtc_lrlock_write_data(db->sh[sh].lr);
		nb = lh_buckets(&tbl->lh);
		i = tbl->expire_cursor % nb;
		for (visited = 0; visited < nb && scanned < max_scan;
		    visited++, i = (i + 1) % nb) {
			lh_node_t **pp = lh_bucket(&tbl->lh, i);
			while (*pp) {
				db_entry_t *e = (db_entry_t *)*pp;
				scanned++;
				if (e->expire_at_ns > 0 &&
				    now_ns >= e->expire_at_ns) {
					*pp = e->node.next;
					entry_free_value(db, e);
					db_free(db, e, entry_size(e->key_len));
					if (tbl->n_keys > 0)
						tbl->n_keys--;
					key_unreserve(db);
					removed++;
				} else {
					pp = &e->node.next;
				}
			}
		}
		tbl->expire_cursor = i;
		db->expire_shard = sh;
		if (visited == nb)           /* swept it: the next shard */
			db->expire_shard = (sh + 1) % db->nshard;
	}
	return removed;
}
