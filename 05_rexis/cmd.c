/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/05_rexis/cmd.c
 *	Command dispatch table and handlers.
 */

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cmd.h"
#include "conn.h"
#include "xtc_pg.h"
#include "xtc_stats.h"

/* Per-command instrumentation.  Defined in metrics.c, set NULL if
 * stats registration failed; cmd_execute null-checks before use so
 * the example also runs in environments without a registry. */
extern xtc_counter_t *rexis_stat_cmd_total;
extern xtc_counter_t *rexis_stat_unknown_cmd;
extern xtc_hist_t    *rexis_stat_cmd_latency;

/* Local helper wrapping xtc_clock_mono(). */
/* The keyspace shards a command's keys live in (db_lock): argv[1], or
 * every argument for a multi-key command (DEL, EXISTS). */
static db_keyset_t
cmd_keyset(cmd_ctx_t *ctx, int multi)
{
	db_keyset_t set = 0;
	int i;

	for (i = 1; i < (multi ? ctx->argc : 2); i++)
		set |= db_key_shard(ctx->db, ctx->argv[i].u.str.data,
		    ctx->argv[i].u.str.len);
	return set;
}

static inline int64_t xtc_now_ns(void) {
	int64_t t; t = xtc_clock_mono(); return t;
}

/*
 * Parse a whole decimal integer into *out, accepting exactly what
 * Redis's string2ll accepts: "0", or an optional '-' and digits with no
 * leading zero (so "007" and "-0" are refused), in under 21 characters.
 * Returns 0, or -1 for anything else or a value outside int64_t.
 * Unlike atoll, it does not stop at the first non-digit and never
 * overflows.
 */
static int
parse_i64(const char *s, size_t len, int64_t *out)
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

/*
 * The monotonic expiry `n` units (unit_ns each, n > 0) from now, in
 * *out.  Returns 0, or -1 if it is too far out: the expiry, and the
 * wall-clock time the log converts it to (db.c), must both fit in
 * int64_t nanoseconds, so no expiry may fall after April 2262 (the
 * last instant int64_t nanoseconds since 1970 can hold).
 */
static int
expire_from_now(int64_t n, int64_t unit_ns, int64_t *out)
{
	int64_t mono = xtc_clock_mono(), wall = xtc_clock_real();
	int64_t base = mono > wall ? mono : wall;

	if (base < 0 || n > (INT64_MAX - base) / unit_ns)
		return -1;
	*out = mono + n * unit_ns;
	return 0;
}

/* Case-insensitive compare */
static int
strcasecmp_n(const char *a, size_t alen, const char *b, size_t blen)
{
	size_t i;
	if (alen != blen)
		return alen < blen ? -1 : 1;
	for (i = 0; i < alen; i++) {
		int ca = tolower((unsigned char)a[i]);
		int cb = tolower((unsigned char)b[i]);
		if (ca != cb)
			return ca - cb;
	}
	return 0;
}

/* ----- Command handlers ----- */

static int
cmd_ping(cmd_ctx_t *ctx)
{
	if (ctx->argc > 1) {
		resp_write_bulk(ctx->out, ctx->argv[1].u.str.data,
		                ctx->argv[1].u.str.len);
	} else {
		resp_write_pong(ctx->out);
	}
	return 0;
}

static int
cmd_echo(cmd_ctx_t *ctx)
{
	resp_write_bulk(ctx->out, ctx->argv[1].u.str.data,
	                ctx->argv[1].u.str.len);
	return 0;
}

static int
cmd_quit(cmd_ctx_t *ctx)
{
	resp_write_ok(ctx->out);
	*ctx->quit_flag = 1;
	return 0;
}

static int
cmd_auth(cmd_ctx_t *ctx)
{
	(void)ctx;
	/* No-op: always succeed */
	resp_write_ok(ctx->out);
	return 0;
}

static int
cmd_select(cmd_ctx_t *ctx)
{
	(void)ctx;
	/* No-op: single database */
	resp_write_ok(ctx->out);
	return 0;
}

static int
cmd_get(cmd_ctx_t *ctx)
{
	const char *data;
	size_t len;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	if (db_get(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
	           &data, &len) == 0) {
		/* A large value is sent from the keyspace's own memory: the
		 * hold keeps it alive after this read section, until the
		 * reply's bytes have left, even if a SET or DEL replaces it
		 * meanwhile (a partial send parks the fiber).  Copying it
		 * into the output buffer cost 31.6% of server CPU at 64 KiB. */
		if (len >= DB_REF_MIN && ctx->out_ref != NULL) {
			if (resp_write_bulk_hdr(ctx->out, len) == 0) {
				db_value_hold(data);
				if (ctx->out_ref(ctx->out_ref_arg, ctx->out, data,
				    len) == 0)
					(void)resp_write_crlf(ctx->out);
			}
		} else {
			resp_write_bulk(ctx->out, data, len);
		}
	} else {
		resp_write_bulk_null(ctx->out);
	}
	db_unlock(ctx->db, ks, 0);
	return 0;
}

/*
 * SET k v [EX s | PX ms].  As in Redis, an EX or PX that is not an
 * integer is refused with "value is not an integer or out of range",
 * and one that is not positive, or too far out to represent
 * (expire_from_now), with "invalid expire time in 'set' command".  A
 * refused SET changes nothing, in memory or in the log.
 */
static int
cmd_set(cmd_ctx_t *ctx)
{
	int64_t expire_ns = 0, n, unit;
	int i;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	/* Parse options: EX seconds, PX milliseconds, NX, XX */
	for (i = 3; i < ctx->argc; i++) {
		const char *opt = ctx->argv[i].u.str.data;
		size_t olen = ctx->argv[i].u.str.len;

		if (strcasecmp_n(opt, olen, "EX", 2) == 0)
			unit = 1000000000LL;
		else if (strcasecmp_n(opt, olen, "PX", 2) == 0)
			unit = 1000000LL;
		else
			continue;           /* NX/XX ignored for simplicity */
		if (i + 1 >= ctx->argc)
			continue;
		i++;
		if (parse_i64(ctx->argv[i].u.str.data, ctx->argv[i].u.str.len,
		    &n) != 0) {
			resp_write_error(ctx->out,
			    "value is not an integer or out of range");
			return 0;
		}
		if (n <= 0 || expire_from_now(n, unit, &expire_ns) != 0) {
			resp_write_error(ctx->out,
			    "invalid expire time in 'set' command");
			return 0;
		}
	}

	db_lock(ctx->db, ks, 1);
	if (db_set_ex(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
	              ctx->argv[2].u.str.data, ctx->argv[2].u.str.len,
	              expire_ns) < 0) {
		db_unlock(ctx->db, ks, 1);
		resp_write_error_n(ctx->out, "OOM", "out of memory or key limit reached");
		return 0;
	}
	db_unlock(ctx->db, ks, 1);
	resp_write_ok(ctx->out);
	return 0;
}

/* DEL k...: the deletes are one log record (db_del_keys). */
static int
cmd_del(cmd_ctx_t *ctx)
{
	const char **keys;
	size_t *lens;
	int i, n = ctx->argc - 1, count = -1;
	db_keyset_t ks = cmd_keyset(ctx, 1);

	keys = xtc_malloc((size_t)n * sizeof *keys);
	lens = xtc_malloc((size_t)n * sizeof *lens);
	if (keys != NULL && lens != NULL) {
		for (i = 0; i < n; i++) {
			keys[i] = ctx->argv[i + 1].u.str.data;
			lens[i] = ctx->argv[i + 1].u.str.len;
		}
		db_lock(ctx->db, ks, 1);
		count = db_del_keys(ctx->db, keys, lens, n);
		db_unlock(ctx->db, ks, 1);
	}
	xtc_free(keys);
	xtc_free(lens);
	if (count < 0) {
		resp_write_error_n(ctx->out, "OOM", "out of memory");
		return 0;
	}
	resp_write_int(ctx->out, count);
	return 0;
}

static int
cmd_exists(cmd_ctx_t *ctx)
{
	int i, count = 0;
	db_keyset_t ks = cmd_keyset(ctx, 1);

	db_lock(ctx->db, ks, 0);
	for (i = 1; i < ctx->argc; i++) {
		count += db_exists(ctx->db, ctx->argv[i].u.str.data,
		                   ctx->argv[i].u.str.len);
	}
	db_unlock(ctx->db, ks, 0);
	resp_write_int(ctx->out, count);
	return 0;
}

static int
cmd_incr(cmd_ctx_t *ctx)
{
	int64_t val;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	val = db_incr(ctx->db, ctx->argv[1].u.str.data,
	              ctx->argv[1].u.str.len, 1);
	db_unlock(ctx->db, ks, 1);

	if (val == -1) {
		resp_write_error(ctx->out, "value is not an integer");
		return 0;
	}
	resp_write_int(ctx->out, val);
	return 0;
}

static int
cmd_decr(cmd_ctx_t *ctx)
{
	int64_t val;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	val = db_incr(ctx->db, ctx->argv[1].u.str.data,
	              ctx->argv[1].u.str.len, -1);
	db_unlock(ctx->db, ks, 1);

	if (val == -1) {
		resp_write_error(ctx->out, "value is not an integer");
		return 0;
	}
	resp_write_int(ctx->out, val);
	return 0;
}

static int
cmd_incrby(cmd_ctx_t *ctx)
{
	int64_t delta, val;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	delta = atoll(ctx->argv[2].u.str.data);

	db_lock(ctx->db, ks, 1);
	val = db_incr(ctx->db, ctx->argv[1].u.str.data,
	              ctx->argv[1].u.str.len, delta);
	db_unlock(ctx->db, ks, 1);

	if (val == -1) {
		resp_write_error(ctx->out, "value is not an integer");
		return 0;
	}
	resp_write_int(ctx->out, val);
	return 0;
}

static int
cmd_decrby(cmd_ctx_t *ctx)
{
	int64_t delta, val;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	delta = atoll(ctx->argv[2].u.str.data);

	db_lock(ctx->db, ks, 1);
	val = db_incr(ctx->db, ctx->argv[1].u.str.data,
	              ctx->argv[1].u.str.len, -delta);
	db_unlock(ctx->db, ks, 1);

	if (val == -1) {
		resp_write_error(ctx->out, "value is not an integer");
		return 0;
	}
	resp_write_int(ctx->out, val);
	return 0;
}

/*
 * EXPIRE k s.  As in Redis: a non-integer is refused with "value is not
 * an integer or out of range", a TTL too far out to represent, or below
 * INT64_MIN / 1000 (whose milliseconds Redis cannot hold), with
 * "invalid expire time in 'expire' command", and any other TTL of zero
 * or less deletes the key (a tombstone in the log) and answers 1 if it
 * existed.
 */
static int
cmd_expire(cmd_ctx_t *ctx)
{
	int64_t secs, expire_ns;
	int n;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	if (parse_i64(ctx->argv[2].u.str.data, ctx->argv[2].u.str.len,
	    &secs) != 0) {
		resp_write_error(ctx->out,
		    "value is not an integer or out of range");
		return 0;
	}
	if (secs < INT64_MIN / 1000) {
		resp_write_error(ctx->out,
		    "invalid expire time in 'expire' command");
		return 0;
	}
	if (secs <= 0) {
		db_lock(ctx->db, ks, 1);
		n = db_del(ctx->db, ctx->argv[1].u.str.data,
		    ctx->argv[1].u.str.len);
		db_unlock(ctx->db, ks, 1);
		resp_write_int(ctx->out, n);
		return 0;
	}
	if (expire_from_now(secs, 1000000000LL, &expire_ns) != 0) {
		resp_write_error(ctx->out,
		    "invalid expire time in 'expire' command");
		return 0;
	}

	db_lock(ctx->db, ks, 1);
	if (db_expire(ctx->db, ctx->argv[1].u.str.data,
	              ctx->argv[1].u.str.len, expire_ns) < 0) {
		db_unlock(ctx->db, ks, 1);
		resp_write_int(ctx->out, 0);
		return 0;
	}
	db_unlock(ctx->db, ks, 1);
	resp_write_int(ctx->out, 1);
	return 0;
}

static int
cmd_ttl(cmd_ctx_t *ctx)
{
	int64_t ttl;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	ttl = db_ttl(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len);
	db_unlock(ctx->db, ks, 0);
	resp_write_int(ctx->out, ttl);
	return 0;
}

/* Visitors that stream a multi-element read straight into the reply
 * buffer: no fixed-size staging array, so no silent cap (LRANGE / KEYS
 * used to stop at 1024 elements and HGETALL at 512, under a header that
 * claimed only that many).  The first call (a == NULL) carries the
 * element count for the array header (see db_visit_fn).  The reply's
 * size is bounded by the connection's output limit; past it the
 * buffer's sticky error turns the whole reply into an error (conn.c). */
static void
visit_bulk(const char *a, size_t alen, const char *b, size_t blen, void *u)
{
	(void)b; (void)blen;
	if (a == NULL)
		resp_write_array(u, alen);
	else
		resp_write_bulk(u, a, alen);
}

static void
visit_val(const char *a, size_t alen, const char *b, size_t blen, void *u)
{
	if (a == NULL)
		resp_write_array(u, alen);
	else
		resp_write_bulk(u, b, blen);
}

static void
visit_pair(const char *a, size_t alen, const char *b, size_t blen, void *u)
{
	if (a == NULL) {
		resp_write_array(u, alen * 2);
		return;
	}
	resp_write_bulk(u, a, alen);
	resp_write_bulk(u, b, blen);
}

static int
cmd_keys(cmd_ctx_t *ctx)
{
	db_read_begin(ctx->db);
	(void)db_keys(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
	    visit_bulk, ctx->out);
	db_read_end(ctx->db);
	return 0;
}

static int
cmd_flushdb(cmd_ctx_t *ctx)
{
	db_write_begin(ctx->db);
	db_flushdb(ctx->db);
	db_write_end(ctx->db);
	resp_write_ok(ctx->out);
	return 0;
}

static int
cmd_dbsize(cmd_ctx_t *ctx)
{
	size_t count = db_key_count(ctx->db);
	resp_write_int(ctx->out, (int64_t)count);
	return 0;
}

/* ----- List commands ----- */

static int
cmd_lpush(cmd_ctx_t *ctx)
{
	int64_t len = 0;
	int i;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	for (i = 2; i < ctx->argc; i++) {
		len = db_lpush(ctx->db, ctx->argv[1].u.str.data,
		               ctx->argv[1].u.str.len,
		               ctx->argv[i].u.str.data,
		               ctx->argv[i].u.str.len);
		if (len < 0)
			break;
	}
	/* One record for the whole command, even a partial one. */
	db_persist(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len);
	db_unlock(ctx->db, ks, 1);
	if (len < 0) {
		resp_write_error_n(ctx->out, "OOM", "out of memory");
		return 0;
	}
	resp_write_int(ctx->out, len);
	return 0;
}

static int
cmd_rpush(cmd_ctx_t *ctx)
{
	int64_t len = 0;
	int i;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	for (i = 2; i < ctx->argc; i++) {
		len = db_rpush(ctx->db, ctx->argv[1].u.str.data,
		               ctx->argv[1].u.str.len,
		               ctx->argv[i].u.str.data,
		               ctx->argv[i].u.str.len);
		if (len < 0)
			break;
	}
	/* One record for the whole command, even a partial one. */
	db_persist(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len);
	db_unlock(ctx->db, ks, 1);
	if (len < 0) {
		resp_write_error_n(ctx->out, "OOM", "out of memory");
		return 0;
	}
	resp_write_int(ctx->out, len);
	return 0;
}

/* Pop callback state */
struct pop_state {
	resp_buf_t *out;
	int         found;
};

static void
pop_cb(const char *data, size_t len, void *user)
{
	struct pop_state *s = user;
	resp_write_bulk(s->out, data, len);
	s->found = 1;
}

static int
cmd_lpop(cmd_ctx_t *ctx)
{
	struct pop_state st = { .out = ctx->out, .found = 0 };
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	db_lpop(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
	        pop_cb, &st);
	db_unlock(ctx->db, ks, 1);

	if (!st.found)
		resp_write_bulk_null(ctx->out);
	return 0;
}

static int
cmd_rpop(cmd_ctx_t *ctx)
{
	struct pop_state st = { .out = ctx->out, .found = 0 };
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	db_rpop(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
	        pop_cb, &st);
	db_unlock(ctx->db, ks, 1);

	if (!st.found)
		resp_write_bulk_null(ctx->out);
	return 0;
}

static int
cmd_llen(cmd_ctx_t *ctx)
{
	size_t len;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	len = db_llen(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len);
	db_unlock(ctx->db, ks, 0);
	resp_write_int(ctx->out, (int64_t)len);
	return 0;
}

static int
cmd_lrange(cmd_ctx_t *ctx)
{
	int64_t start, stop;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	start = atoll(ctx->argv[2].u.str.data);
	stop = atoll(ctx->argv[3].u.str.data);

	db_lock(ctx->db, ks, 0);
	(void)db_lrange(ctx->db, ctx->argv[1].u.str.data,
	    ctx->argv[1].u.str.len, start, stop, visit_bulk, ctx->out);
	db_unlock(ctx->db, ks, 0);
	return 0;
}

/* ----- Hash commands ----- */

static int
cmd_hset(cmd_ctx_t *ctx)
{
	int i, added = 0;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	for (i = 2; i + 1 < ctx->argc; i += 2) {
		int r = db_hset(ctx->db,
		                ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
		                ctx->argv[i].u.str.data, ctx->argv[i].u.str.len,
		                ctx->argv[i+1].u.str.data, ctx->argv[i+1].u.str.len);
		if (r < 0) {
			added = -1;
			break;
		}
		added += r;
	}
	/* One record for the whole command, even a partial one. */
	db_persist(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len);
	db_unlock(ctx->db, ks, 1);
	if (added < 0) {
		resp_write_error_n(ctx->out, "OOM", "out of memory");
		return 0;
	}
	resp_write_int(ctx->out, added);
	return 0;
}

static int
cmd_hget(cmd_ctx_t *ctx)
{
	const char *data;
	size_t len;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	if (db_hget(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
	            ctx->argv[2].u.str.data, ctx->argv[2].u.str.len,
	            &data, &len) == 0) {
		resp_write_bulk(ctx->out, data, len);
	} else {
		resp_write_bulk_null(ctx->out);
	}
	db_unlock(ctx->db, ks, 0);
	return 0;
}

static int
cmd_hdel(cmd_ctx_t *ctx)
{
	int i, count = 0;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 1);
	for (i = 2; i < ctx->argc; i++) {
		count += db_hdel(ctx->db,
		                 ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
		                 ctx->argv[i].u.str.data, ctx->argv[i].u.str.len);
	}
	if (count > 0)
		db_persist(ctx->db, ctx->argv[1].u.str.data,
		    ctx->argv[1].u.str.len);
	db_unlock(ctx->db, ks, 1);
	resp_write_int(ctx->out, count);
	return 0;
}

static int
cmd_hkeys(cmd_ctx_t *ctx)
{
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	(void)db_hscan(ctx->db, ctx->argv[1].u.str.data,
	    ctx->argv[1].u.str.len, visit_bulk, ctx->out);
	db_unlock(ctx->db, ks, 0);
	return 0;
}

static int
cmd_hvals(cmd_ctx_t *ctx)
{
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	(void)db_hscan(ctx->db, ctx->argv[1].u.str.data,
	    ctx->argv[1].u.str.len, visit_val, ctx->out);
	db_unlock(ctx->db, ks, 0);
	return 0;
}

static int
cmd_hgetall(cmd_ctx_t *ctx)
{
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	(void)db_hscan(ctx->db, ctx->argv[1].u.str.data,
	    ctx->argv[1].u.str.len, visit_pair, ctx->out);
	db_unlock(ctx->db, ks, 0);
	return 0;
}

static int
cmd_hlen(cmd_ctx_t *ctx)
{
	size_t len;
	db_keyset_t ks = cmd_keyset(ctx, 0);

	db_lock(ctx->db, ks, 0);
	len = db_hlen(ctx->db, ctx->argv[1].u.str.data, ctx->argv[1].u.str.len);
	db_unlock(ctx->db, ks, 0);
	resp_write_int(ctx->out, (int64_t)len);
	return 0;
}

/* ----- Info & admin commands ----- */

static int
cmd_info(cmd_ctx_t *ctx)
{
	char buf[2048 + 32 * CONN_MAX_LOOPS];
	int n, i;
	size_t keys, mem, clients;
	long long cmd_total = 0, cmd_p50 = 0, cmd_p99 = 0;
	unsigned long long cmd_samples = 0;

	keys = db_key_count(ctx->db);
	mem = db_mem_used(ctx->db);
	clients = (size_t)conn_client_bytes();

	/* Pull command stats from the xtc_stats objects metrics.c owns.
	 * These are the same counters cmd_execute records into. */
	if (rexis_stat_cmd_total != NULL)
		cmd_total = (long long)xtc_counter_read(rexis_stat_cmd_total);
	if (rexis_stat_cmd_latency != NULL) {
		cmd_p50 = (long long)xtc_hist_quantile(rexis_stat_cmd_latency, 0.50);
		cmd_p99 = (long long)xtc_hist_quantile(rexis_stat_cmd_latency, 0.99);
		cmd_samples = xtc_hist_count(rexis_stat_cmd_latency);
	}

	n = snprintf(buf, sizeof buf,
	    "# Server\r\n"
	    "redis_version:xtc-0.1\r\n"
	    "redis_mode:standalone\r\n"
	    "# Clients\r\n"
	    "connected_clients:%d\r\n"
	    "rejected_connections:%lld\r\n"
	    "event_loops:%d\r\n"
	    "idle_wakeups:%lld\r\n"
	    "reply_bytes_by_ref:%lld\r\n"
	    "# Memory\r\n"
	    "used_memory:%zu\r\n"
	    "used_memory_dataset:%zu\r\n"
	    "used_memory_clients:%zu\r\n"
	    "# Commandstats\r\n"
	    "cmd_total:%lld\r\n"
	    "cmd_latency_p50_ns:%lld\r\n"
	    "cmd_latency_p99_ns:%lld\r\n"
	    "cmd_latency_samples:%llu\r\n"
	    "# Keyspace\r\n"
	    "db0:keys=%zu,expires=0\r\n"
	    "# Loops\r\n",
	    conn_census_total(), (long long)conn_census_rejected(),
	    conn_census_loops(), (long long)conn_idle_wakeups(),
	    (long long)conn_ref_bytes(),
	    mem + clients, mem, clients, cmd_total, cmd_p50, cmd_p99,
	    cmd_samples, keys);
	/* Clients per loop: the per-loop proc ceiling applies to each. */
	for (i = 0; i < conn_census_loops() && n > 0 &&
	    (size_t)n < sizeof buf; i++)
		n += snprintf(buf + n, sizeof buf - (size_t)n,
		    "loop%d_clients:%d\r\n", i, conn_census_live(i));
	if (n < 0 || (size_t)n >= sizeof buf)
		n = (int)strlen(buf);
	resp_write_bulk(ctx->out, buf, (size_t)n);
	return 0;
}

static int
cmd_command(cmd_ctx_t *ctx)
{
	int count;
	const cmd_entry_t *tbl = cmd_table(&count);
	int i;

	(void)ctx;
	resp_write_array(ctx->out, count);
	for (i = 0; i < count; i++) {
		/* Simplified: just name as bulk string */
		resp_write_array(ctx->out, 2);
		resp_write_bulk(ctx->out, tbl[i].name, strlen(tbl[i].name));
		resp_write_int(ctx->out, tbl[i].min_args);
	}
	return 0;
}

static int
cmd_cluster(cmd_ctx_t *ctx)
{
	/* CLUSTER NODES for single-node */
	if (ctx->argc >= 2 &&
	    strcasecmp_n(ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
	                 "NODES", 5) == 0) {
		/* Return single node info */
		const char *info = "xtcrexis0000000000000000000000000000000000 "
		                   "127.0.0.1:6379@16379 myself,master - 0 0 1 "
		                   "connected 0-16383\n";
		resp_write_bulk(ctx->out, info, strlen(info));
		return 0;
	}
	resp_write_error(ctx->out, "CLUSTER commands not supported");
	return 0;
}

/* ----- Pub/Sub (backed by xtc_pg process groups) ----- */

/* Build a channel-group key "ch:<name>" into buf (NUL-terminated).
 * Returns the key, or NULL if the channel name is too long. */
static const char *
pubsub_key(char *buf, size_t cap, const char *name, size_t len)
{
	if (len + 4 >= cap) return NULL;
	memcpy(buf, "ch:", 3);
	memcpy(buf + 3, name, len);
	buf[3 + len] = '\0';
	return buf;
}

/*
 * SUBSCRIBE ch [ch ...]: join this connection's pid to each channel's
 * process group.  Redis replies with one 3-element array per channel:
 * ["subscribe", channel, total-subscribed-count].
 */
static int
cmd_subscribe(cmd_ctx_t *ctx)
{
	char keybuf[256];
	int i;
	if (ctx->pubsub == NULL) {
		resp_write_error(ctx->out, "pub/sub unavailable");
		return 0;
	}
	for (i = 1; i < ctx->argc; i++) {
		const char *ch = ctx->argv[i].u.str.data;
		size_t clen = ctx->argv[i].u.str.len;
		const char *key = pubsub_key(keybuf, sizeof keybuf, ch, clen);
		if (key == NULL) {
			resp_write_error(ctx->out, "channel name too long");
			continue;
		}
		if (xtc_pg_subscribe(ctx->pubsub, key, ctx->self) == XTC_OK)
			(*ctx->sub_count)++;
		resp_write_array(ctx->out, 3);
		resp_write_bulk(ctx->out, "subscribe", 9);
		resp_write_bulk(ctx->out, ch, clen);
		resp_write_int(ctx->out, *ctx->sub_count);
	}
	return 0;
}

/*
 * UNSUBSCRIBE ch [ch ...]: leave each channel's group.  Reply mirrors
 * SUBSCRIBE with "unsubscribe".
 */
static int
cmd_unsubscribe(cmd_ctx_t *ctx)
{
	char keybuf[256];
	int i;
	if (ctx->pubsub == NULL) {
		resp_write_error(ctx->out, "pub/sub unavailable");
		return 0;
	}
	for (i = 1; i < ctx->argc; i++) {
		const char *ch = ctx->argv[i].u.str.data;
		size_t clen = ctx->argv[i].u.str.len;
		const char *key = pubsub_key(keybuf, sizeof keybuf, ch, clen);
		if (key != NULL &&
		    xtc_pg_unsubscribe(ctx->pubsub, key, ctx->self) == XTC_OK &&
		    *ctx->sub_count > 0)
			(*ctx->sub_count)--;
		resp_write_array(ctx->out, 3);
		resp_write_bulk(ctx->out, "unsubscribe", 11);
		resp_write_bulk(ctx->out, ch, clen);
		resp_write_int(ctx->out, *ctx->sub_count);
	}
	return 0;
}

/*
 * PUBLISH ch message: fan the message out to every subscriber of `ch`.
 * Each subscriber receives (in its mailbox) a RESP push frame
 * ["message", channel, payload]; the connection proc appends it to that
 * subscriber's socket.  Reply is the integer number of subscribers the
 * message reached.
 */
static int
cmd_publish(cmd_ctx_t *ctx)
{
	char keybuf[256];
	const char *ch = ctx->argv[1].u.str.data;
	size_t clen = ctx->argv[1].u.str.len;
	const char *payload = ctx->argv[2].u.str.data;
	size_t plen = ctx->argv[2].u.str.len;
	const char *key;
	char *frame;
	size_t cap;
	resp_buf_t fb;
	int n;

	if (ctx->pubsub == NULL) {
		resp_write_error(ctx->out, "pub/sub unavailable");
		return 0;
	}
	key = pubsub_key(keybuf, sizeof keybuf, ch, clen);
	if (key == NULL) {
		resp_write_error(ctx->out, "channel name too long");
		return 0;
	}

	/* Build the RESP push frame in a heap buffer and give it away:
	 * xtc_pg_send_owned moves it to the last subscriber and copies it
	 * for the others (a channel with one subscriber costs no copy), and
	 * frees it if nobody took it.
	 * Sizing: array header + "message" + channel + payload, each bulk
	 * costs len + a small envelope ("$<len>\r\n...\r\n"). */
	cap = 64 + clen + plen;
	if ((frame = xtc_malloc(cap)) == NULL) {
		resp_write_int(ctx->out, 0);
		return 0;
	}
	resp_buf_init(&fb, frame, cap);
	resp_write_array(&fb, 3);
	resp_write_bulk(&fb, "message", 7);
	resp_write_bulk(&fb, ch, clen);
	resp_write_bulk(&fb, payload, plen);

	n = xtc_pg_send_owned(ctx->pubsub, key, frame, fb.len);

	resp_write_int(ctx->out, n);
	return 0;
}

/*
 * PUBSUB NUMSUB [ch ...]: the subscriber count of each channel, as a
 * flat array [ch, count, ch, count, ...] (what Redis returns).  The
 * count is the channel group's size (xtc_pg_count), with no callback
 * to run under the registry lock.  The other PUBSUB subcommands (CHANNELS,
 * NUMPAT) would need every group's name, which the registry does not
 * list, and are not supported.
 */
static int
cmd_pubsub(cmd_ctx_t *ctx)
{
	char keybuf[256];
	const char *key;
	int i, n;

	if (strcasecmp_n(ctx->argv[1].u.str.data, ctx->argv[1].u.str.len,
		"NUMSUB", 6) != 0) {
		resp_write_error(ctx->out, "only PUBSUB NUMSUB is supported");
		return 0;
	}
	if (ctx->pubsub == NULL) {
		resp_write_error(ctx->out, "pub/sub unavailable");
		return 0;
	}
	resp_write_array(ctx->out, (size_t)(ctx->argc - 2) * 2);
	for (i = 2; i < ctx->argc; i++) {
		const char *ch = ctx->argv[i].u.str.data;
		size_t clen = ctx->argv[i].u.str.len;

		key = pubsub_key(keybuf, sizeof keybuf, ch, clen);
		n = key != NULL ? xtc_pg_count(ctx->pubsub, key) : 0;
		resp_write_bulk(ctx->out, ch, clen);
		resp_write_int(ctx->out, n > 0 ? n : 0);
	}
	return 0;
}

/* ----- Command table ----- */

static cmd_entry_t g_commands[] = {
	/* Connection */
	{ "PING",      cmd_ping,      1, 2,  CMD_READONLY | CMD_FAST },
	{ "ECHO",      cmd_echo,      2, 2,  CMD_READONLY | CMD_FAST },
	{ "QUIT",      cmd_quit,      1, 1,  CMD_READONLY | CMD_FAST },
	{ "AUTH",      cmd_auth,      2, 3,  CMD_FAST },
	{ "SELECT",    cmd_select,    2, 2,  CMD_FAST },

	/* String */
	{ "GET",       cmd_get,       2, 2,  CMD_READONLY | CMD_FAST },
	{ "SET",       cmd_set,       3, -1, CMD_WRITE },
	{ "DEL",       cmd_del,       2, -1, CMD_WRITE },
	{ "EXISTS",    cmd_exists,    2, -1, CMD_READONLY | CMD_FAST },
	{ "INCR",      cmd_incr,      2, 2,  CMD_WRITE | CMD_FAST },
	{ "DECR",      cmd_decr,      2, 2,  CMD_WRITE | CMD_FAST },
	{ "INCRBY",    cmd_incrby,    3, 3,  CMD_WRITE | CMD_FAST },
	{ "DECRBY",    cmd_decrby,    3, 3,  CMD_WRITE | CMD_FAST },

	/* Key expiry */
	{ "EXPIRE",    cmd_expire,    3, 3,  CMD_WRITE | CMD_FAST },
	{ "TTL",       cmd_ttl,       2, 2,  CMD_READONLY | CMD_FAST },

	/* Keyspace */
	{ "KEYS",      cmd_keys,      2, 2,  CMD_READONLY },
	{ "FLUSHDB",   cmd_flushdb,   1, 2,  CMD_WRITE },
	{ "DBSIZE",    cmd_dbsize,    1, 1,  CMD_READONLY | CMD_FAST },

	/* List */
	{ "LPUSH",     cmd_lpush,     3, -1, CMD_WRITE },
	{ "RPUSH",     cmd_rpush,     3, -1, CMD_WRITE },
	{ "LPOP",      cmd_lpop,      2, 3,  CMD_WRITE | CMD_FAST },
	{ "RPOP",      cmd_rpop,      2, 3,  CMD_WRITE | CMD_FAST },
	{ "LLEN",      cmd_llen,      2, 2,  CMD_READONLY | CMD_FAST },
	{ "LRANGE",    cmd_lrange,    4, 4,  CMD_READONLY },

	/* Hash */
	{ "HSET",      cmd_hset,      4, -1, CMD_WRITE },
	{ "HGET",      cmd_hget,      3, 3,  CMD_READONLY | CMD_FAST },
	{ "HDEL",      cmd_hdel,      3, -1, CMD_WRITE },
	{ "HKEYS",     cmd_hkeys,     2, 2,  CMD_READONLY },
	{ "HVALS",     cmd_hvals,     2, 2,  CMD_READONLY },
	{ "HGETALL",   cmd_hgetall,   2, 2,  CMD_READONLY },
	{ "HLEN",      cmd_hlen,      2, 2,  CMD_READONLY | CMD_FAST },

	/* Info & admin */
	{ "INFO",      cmd_info,      1, 2,  CMD_READONLY | CMD_ADMIN },
	{ "COMMAND",   cmd_command,   1, -1, CMD_READONLY | CMD_ADMIN },
	{ "CLUSTER",   cmd_cluster,   2, -1, CMD_READONLY | CMD_ADMIN },

	/* Pub/Sub (backed by xtc_pg process groups) */
	{ "SUBSCRIBE",   cmd_subscribe,   2, -1, CMD_READONLY },
	{ "UNSUBSCRIBE", cmd_unsubscribe, 2, -1, CMD_READONLY },
	{ "PUBLISH",     cmd_publish,     3, 3,  CMD_READONLY | CMD_FAST },
	{ "PUBSUB",      cmd_pubsub,      2, -1, CMD_READONLY },

	{ NULL,        NULL,          0, 0,  0 }
};

void cmd_init(void) { /* nothing to do */ }

const cmd_entry_t *
cmd_lookup(const char *name, size_t len)
{
	int i;
	for (i = 0; g_commands[i].name; i++) {
		if (strcasecmp_n(name, len, g_commands[i].name,
		                 strlen(g_commands[i].name)) == 0)
			return &g_commands[i];
	}
	return NULL;
}

/*
 * The latency histogram (INFO cmd_latency_p50_ns / _p99_ns, the metrics
 * log line) is fed by a sample: one command in CMD_TIME_EVERY on
 * average.  Timing a command takes two clock reads and a histogram
 * update, and the quantiles need no more than a sample.
 *
 * The gap from one timed command to the next is drawn at random, 0 to
 * 2 * CMD_TIME_EVERY - 2 untimed commands.  A fixed period falls in
 * step with a client that repeats a pipeline of that many commands, or
 * of a multiple: the same command of every batch is timed and the
 * others never, so the quantiles describe one command, not the load.
 */
#define CMD_TIME_EVERY 17
static XTC_THREAD_LOCAL unsigned cmd_time_gap;  /* untimed commands left */

int
cmd_execute(cmd_ctx_t *ctx)
{
	const cmd_entry_t *e;
	const char *name;
	size_t len;
	int64_t t0 = 0;
	int rc, timed = 0;

	if (ctx->argc < 1) {
		resp_write_error(ctx->out, "empty command");
		return -1;
	}

	name = ctx->argv[0].u.str.data;
	len = ctx->argv[0].u.str.len;
	e = cmd_lookup(name, len);

	if (!e) {
		char err[128], *p;
		/* The name is as long as the client says, not terminated,
		 * and may hold any byte.  A line break would end the reply. */
		snprintf(err, sizeof err, "unknown command '%.*s'",
		    (int)(len < 64 ? len : 64), name);
		for (p = err; *p != '\0'; p++)
			if (*p == '\r' || *p == '\n')
				*p = ' ';
		resp_write_error(ctx->out, err);
		if (rexis_stat_unknown_cmd != NULL)
			xtc_counter_inc(rexis_stat_unknown_cmd);
		return -1;
	}

	if (ctx->argc < e->min_args) {
		resp_write_error(ctx->out, "wrong number of arguments");
		return -1;
	}
	if (e->max_args > 0 && ctx->argc > e->max_args) {
		resp_write_error(ctx->out, "wrong number of arguments");
		return -1;
	}

	/* Count every command; time this one if the thread's gap has run
	 * out, and draw the next gap. */
	if (rexis_stat_cmd_latency != NULL) {
		if (cmd_time_gap == 0) {
			cmd_time_gap = (unsigned)(xtc_rand_u64() %
			    (2 * CMD_TIME_EVERY - 1));
			timed = 1;
			t0 = xtc_now_ns();
		} else {
			cmd_time_gap--;
		}
	}
	rc = e->handler(ctx);
	if (rexis_stat_cmd_total != NULL)
		xtc_counter_inc(rexis_stat_cmd_total);
	if (timed)
		xtc_hist_record(rexis_stat_cmd_latency, xtc_now_ns() - t0);
	return rc;
}

int
cmd_count(void)
{
	int i;
	for (i = 0; g_commands[i].name; i++)
		;
	return i;
}

const cmd_entry_t *
cmd_table(int *count)
{
	*count = cmd_count();
	return g_commands;
}
