/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/11_lorb/driver.c
 *	Self-contained generate-and-process driver for the lorb engine.
 *	Seeds the book with an initial population of resting orders, then
 *	replays a mixed order stream (the same order-type mix and normal
 *	price distribution as the C++ original's generator).  Each order
 *	is generated first and then handed to the engine, and only the
 *	engine call is timed: the generator's own work (its random draws
 *	and its probes of the book for an order to cancel or modify) is in
 *	neither the latencies nor the throughput.  Reports throughput and
 *	p50/p99/p999 latency, for the stream and for each kind of order.
 *
 *	Usage: lorb [n_orders] [n_initial] [seed] [price_sd]
 *	         n_orders  processed orders to time  (default 1000000)
 *	         n_initial resting orders to seed    (default 11000)
 *	         seed      PRNG seed                  (default 12345)
 *	         price_sd  spread of the prices around the centre, in
 *	                   ticks: the wider, the more price levels the
 *	                   book has (default 50; the README has counts)
 */

#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "lob.h"
#include "xtc.h"

/* ---- deterministic PRNG (xorshift64* + Box-Muller normal) ---------- */

static uint64_t g_state;

static uint64_t
rng_next(void)
{
	uint64_t x = g_state;
	x ^= x >> 12;
	x ^= x << 25;
	x ^= x >> 27;
	g_state = x;
	return x * 0x2545F4914F6CDD1DULL;
}

/* Uniform int in [lo, hi]. */
static int
rng_uniform(int lo, int hi)
{
	return lo + (int)(rng_next() % (uint64_t)(hi - lo + 1));
}

/* Uniform double in [0, 1). */
static double
rng_unit(void)
{
	return (double)(rng_next() >> 11) * (1.0 / 9007199254740992.0);
}

/* Normal(mean, sd) via Box-Muller. */
static int
rng_normal(double mean, double sd)
{
	double u1 = rng_unit();
	double u2 = rng_unit();
	if (u1 < 1e-12)
		u1 = 1e-12;
	double z = sqrt(-2.0 * log(u1)) *
	    cos(6.28318530717958647692 * u2);
	return (int)(mean + sd * z);
}

/* ---- latency sample -> percentiles --------------------------------- */

static int
cmp_i64(const void *a, const void *b)
{
	int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
	return (x > y) - (x < y);
}

static int64_t
percentile(const int64_t *sorted, size_t n, double p)
{
	if (n == 0)
		return 0;
	size_t idx = (size_t)(p * (double)(n - 1) + 0.5);
	if (idx >= n)
		idx = n - 1;
	return sorted[idx];
}

/* ---- generator ----------------------------------------------------- */

/* Standard deviation of the generated prices around the centre. */
static int g_sd = 50;

/* Seed the book with resting limit + stop orders around a centre. */
static int
seed_book(lob_book_t *b, int n, int centre, int next_id)
{
	for (int i = 0; i < n; i++) {
		int shares = rng_uniform(1, 1000);
		int price = rng_normal(centre, g_sd);
		if (price < 1)
			price = 1;
		bool buy = price < centre;
		lob_add_limit_order(b, next_id++, buy, shares, price);
	}
	/* A smaller batch of stop / stop-limit orders (10% of n).  As in
	 * the C++ initial-orders generator: buy stops sit above the
	 * centre, sell stops below, so the two sides occupy disjoint
	 * prices (the single stop price map cannot host both a buy and a
	 * sell level at one price). */
	int n_stop = n / 10;
	for (int i = 0; i < n_stop; i++) {
		int shares = rng_uniform(1, 1000);
		int price = rng_normal(centre, g_sd);
		if (price == centre)
			price += 1;
		if (price < 1)
			price = 1;
		bool buy = price > centre;
		if (rng_uniform(0, 1)) {
			lob_add_stop_order(b, next_id++, buy, shares, price);
		} else {
			int lp = buy ? price + rng_uniform(1, 5)
			             : price - rng_uniform(1, 5);
			if (lp < 1)
				lp = 1;
			lob_add_stop_limit_order(b, next_id++, buy, shares, lp,
			    price);
		}
	}
	return next_id;
}

/*
 * Best-bid/offer, guarding against a momentarily empty side.  The
 * generator keeps new resting orders from crossing the book (as the
 * C++ generator does), falling back to the centre when a side is empty.
 */
static int
best_buy(const lob_book_t *b, int centre)
{
	return b->highest_buy ? b->highest_buy->price : centre - 1;
}

static int
best_sell(const lob_book_t *b, int centre)
{
	return b->lowest_sell ? b->lowest_sell->price : centre + 1;
}

/* A non-crossing limit price for a resting order of the given side. */
static int
noncross_price(const lob_book_t *b, int centre, bool buy)
{
	int price = rng_normal(centre, g_sd);
	if (buy) {
		int cap = best_sell(b, centre);
		if (price >= cap)
			price = cap - 1;
	} else {
		int flr = best_buy(b, centre);
		if (price <= flr)
			price = flr + 1;
	}
	return price < 1 ? 1 : price;
}

/*
 * A stop trigger price on the correct side of the book.  Buy stops sit
 * strictly above the lowest sell (they fire as the price rises); sell
 * stops strictly below the highest buy (they fire as it falls).  Since
 * the resting book never crosses (lowest_sell > highest_buy), those two
 * regions are disjoint, so a buy stop and a sell stop can never share a
 * price -- which matters because the engine (faithful to the C++
 * original) keys all stops in a single price map that cannot host both
 * a buy and a sell level at one price.
 */
static int
stop_price(const lob_book_t *b, int centre, bool buy)
{
	int price = rng_normal(centre, g_sd);
	if (buy) {
		int flr = best_sell(b, centre);
		if (price <= flr)
			price = flr + 1;
	} else {
		int cap = best_buy(b, centre);
		if (price >= cap)
			price = cap - 1;
	}
	return price < 1 ? 1 : price;
}

/*
 * A live order in the wanted category to cancel/modify: probe a
 * handful of past ids for one still resting in that category.  Returns
 * NULL if none found (the generator then makes no order).  This
 * stands in for the C++ generator's getRandomOrder over its three
 * separate live-order sets -- cancelling/modifying a limit order must
 * not touch a stop order, and vice versa.
 */
static const lob_order_t *
pick_live(const lob_book_t *b, int max_id, lob_cat_t want)
{
	for (int tries = 0; tries < 8; tries++) {
		int id = rng_uniform(1, max_id > 1 ? max_id - 1 : 1);
		const lob_order_t *o = lob_search_order(b, id);
		if (o != NULL && o->cat == want)
			return o;
	}
	return NULL;
}

/*
 * The kinds of order the generator makes, each with its cumulative
 * weight (the C++ generator's mix), the category of resting order a
 * cancel or modify picks, and its name in the report.  OP_CROSS_LIMIT
 * is a limit order priced through the opposite best quote.
 */
typedef enum op_kind {
	OP_MARKET, OP_ADD_LIMIT, OP_CANCEL_LIMIT, OP_MODIFY_LIMIT,
	OP_CROSS_LIMIT, OP_ADD_STOP, OP_CANCEL_STOP, OP_MODIFY_STOP,
	OP_ADD_STOP_LIMIT, OP_CANCEL_STOP_LIMIT, OP_MODIFY_STOP_LIMIT,
	OP_KINDS, OP_NONE = OP_KINDS
} op_kind_t;

static const struct {
	double      upto;
	lob_cat_t   cat;
	const char *name;
} g_mix[OP_KINDS] = {
	[OP_MARKET]            = { 0.025, LOB_LIMIT, "market" },
	[OP_ADD_LIMIT]         = { 0.217, LOB_LIMIT, "limit add" },
	[OP_CANCEL_LIMIT]      = { 0.336, LOB_LIMIT, "limit cancel" },
	[OP_MODIFY_LIMIT]      = { 0.515, LOB_LIMIT, "limit modify" },
	[OP_CROSS_LIMIT]       = { 0.540, LOB_LIMIT, "limit crossing" },
	[OP_ADD_STOP]          = { 0.633, LOB_STOP, "stop add" },
	[OP_CANCEL_STOP]       = { 0.706, LOB_STOP, "stop cancel" },
	[OP_MODIFY_STOP]       = { 0.779, LOB_STOP, "stop modify" },
	[OP_ADD_STOP_LIMIT]    = { 0.869, LOB_STOP_LIMIT, "stop-limit add" },
	[OP_CANCEL_STOP_LIMIT] = { 0.940, LOB_STOP_LIMIT, "stop-limit cancel" },
	[OP_MODIFY_STOP_LIMIT] = { 1.000, LOB_STOP_LIMIT, "stop-limit modify" },
};

/* One generated order, ready for the engine. */
typedef struct op {
	op_kind_t kind;
	int       id;
	bool      buy;
	int       shares;
	int       limit;  /* limit price */
	int       stop;   /* stop price */
} op_t;

/* The limit price of a stop-limit order: 1 to 5 ticks through its stop. */
static int
stop_limit_price(bool buy, int stop)
{
	int lp = buy ? stop + rng_uniform(1, 5) : stop - rng_uniform(1, 5);
	return lp < 1 ? 1 : lp;
}

/*
 * Generate one order.  A new order takes *next_id; a cancel or a modify
 * names a resting order, and is OP_NONE when the probes found none.
 */
static op_t
gen_one(const lob_book_t *b, int centre, int *next_id)
{
	op_t op = { .id = *next_id };
	double r = rng_unit();
	const lob_order_t *o = NULL;
	int k = 0;

	while (r >= g_mix[k].upto && k < OP_KINDS - 1)
		k++;
	op.kind = (op_kind_t)k;
	op.buy = rng_uniform(0, 1);
	op.shares = rng_uniform(1, 1000);

	switch (op.kind) {
	case OP_CANCEL_LIMIT:
	case OP_MODIFY_LIMIT:
	case OP_CANCEL_STOP:
	case OP_MODIFY_STOP:
	case OP_CANCEL_STOP_LIMIT:
	case OP_MODIFY_STOP_LIMIT:
		if ((o = pick_live(b, *next_id, g_mix[k].cat)) == NULL) {
			op.kind = OP_NONE;
			return op;
		}
		op.id = o->id;
		op.buy = o->buy;
		break;
	default:
		(*next_id)++;
		break;
	}

	switch (op.kind) {
	case OP_ADD_LIMIT:
	case OP_MODIFY_LIMIT:
		op.limit = noncross_price(b, centre, op.buy);
		break;
	case OP_CROSS_LIMIT:
		op.limit = op.buy ? best_sell(b, centre) + 1
		                  : best_buy(b, centre) - 1;
		if (op.limit < 1)
			op.limit = 1;
		break;
	case OP_ADD_STOP:
	case OP_MODIFY_STOP:
		op.stop = stop_price(b, centre, op.buy);
		break;
	case OP_ADD_STOP_LIMIT:
	case OP_MODIFY_STOP_LIMIT:
		op.stop = stop_price(b, centre, op.buy);
		op.limit = stop_limit_price(op.buy, op.stop);
		break;
	default:
		break;
	}
	return op;
}

/* Hand one generated order to the engine: the timed call. */
static void
apply(lob_book_t *b, const op_t *op)
{
	switch (op->kind) {
	case OP_MARKET:
		lob_market_order(b, op->id, op->buy, op->shares);
		break;
	case OP_ADD_LIMIT:
	case OP_CROSS_LIMIT:
		lob_add_limit_order(b, op->id, op->buy, op->shares, op->limit);
		break;
	case OP_CANCEL_LIMIT:
		lob_cancel_limit_order(b, op->id);
		break;
	case OP_MODIFY_LIMIT:
		lob_modify_limit_order(b, op->id, op->shares, op->limit);
		break;
	case OP_ADD_STOP:
		lob_add_stop_order(b, op->id, op->buy, op->shares, op->stop);
		break;
	case OP_CANCEL_STOP:
		lob_cancel_stop_order(b, op->id);
		break;
	case OP_MODIFY_STOP:
		lob_modify_stop_order(b, op->id, op->shares, op->stop);
		break;
	case OP_ADD_STOP_LIMIT:
		lob_add_stop_limit_order(b, op->id, op->buy, op->shares,
		    op->limit, op->stop);
		break;
	case OP_CANCEL_STOP_LIMIT:
		lob_cancel_stop_limit_order(b, op->id);
		break;
	case OP_MODIFY_STOP_LIMIT:
		lob_modify_stop_limit_order(b, op->id, op->shares, op->limit,
		    op->stop);
		break;
	default:
		break;
	}
}

/*
 * One row of the report: the latencies of the orders of one kind (or of
 * every kind, kind == OP_KINDS).  Sorts a copy in `scratch`.
 */
static void
report_row(const char *name, int kind, const int64_t *lat,
    const unsigned char *kinds, long n, int64_t *scratch)
{
	long m = 0;
	double sum = 0;

	for (long i = 0; i < n; i++)
		if (kind == OP_KINDS || kinds[i] == kind) {
			scratch[m++] = lat[i];
			sum += (double)lat[i];
		}
	if (m == 0)
		return;
	qsort(scratch, (size_t)m, sizeof(int64_t), cmp_i64);
	printf("%-18s %9ld %7.0f %7lld %7lld %7lld %10lld\n", name, m,
	    sum / (double)m, (long long)percentile(scratch, (size_t)m, 0.50),
	    (long long)percentile(scratch, (size_t)m, 0.99),
	    (long long)percentile(scratch, (size_t)m, 0.999),
	    (long long)scratch[m - 1]);
}

int
main(int argc, char **argv)
{
	long n_orders;

	if (argc > 1 && strcmp(argv[1], "--help") == 0) {
		printf("usage: %s [n_orders] [n_initial] [seed] [price_sd]\n"
		    "  n_orders  processed orders to time  (default 1000000)\n"
		    "  n_initial resting orders to seed    (default 11000)\n"
		    "  seed      PRNG seed                 (default 12345)\n"
		    "  price_sd  spread of the prices, in ticks: the wider,\n"
		    "            the more price levels (default 50)\n",
		    argv[0]);
		return 0;
	}
	n_orders = (argc > 1) ? atol(argv[1]) : 1000000;
	long n_initial = (argc > 2) ? atol(argv[2]) : 11000;
	uint64_t seed = (argc > 3) ? strtoull(argv[3], NULL, 10) : 12345;
	if (argc > 4)
		g_sd = atoi(argv[4]);
	if (n_orders < 1 || n_initial < 0 || g_sd < 1) {
		fprintf(stderr, "lorb: bad argument (see --help)\n");
		return 2;
	}
	/* Six deviations above zero, so no generated price is clamped. */
	const int centre = 6 * g_sd;

	g_state = seed ? seed : 1;

	lob_book_t *book = NULL;
	if (lob_book_create(&book) != XTC_OK) {
		fprintf(stderr, "book create failed\n");
		return 1;
	}

	int next_id = seed_book(book, (int)n_initial, centre, 1);
	printf("seeded %ld resting orders (+ ~%ld stops); centre=%d\n",
	    n_initial, n_initial / 10, centre);

	/* Per order: its latency and its kind; then a copy to sort. */
	int64_t *lat = xtc_malloc((size_t)n_orders * sizeof(int64_t));
	int64_t *scratch = xtc_malloc((size_t)n_orders * sizeof(int64_t));
	unsigned char *kinds = xtc_malloc((size_t)n_orders);
	if (lat == NULL || scratch == NULL || kinds == NULL) {
		fprintf(stderr, "latency buffer alloc failed\n");
		xtc_free(lat);
		xtc_free(scratch);
		xtc_free(kinds);
		lob_book_destroy(book);
		return 1;
	}

	int64_t engine_ns = 0;
	long none = 0;
	int64_t wall_start = xtc_clock_mono();
	for (long i = 0; i < n_orders; ) {
		op_t op = gen_one(book, centre, &next_id);
		if (op.kind == OP_NONE) {
			none++;	/* no resting order to cancel or modify */
			continue;
		}
		int64_t t0 = xtc_clock_mono();
		apply(book, &op);
		lat[i] = xtc_clock_mono() - t0;
		engine_ns += lat[i];
		kinds[i++] = (unsigned char)op.kind;
	}
	int64_t wall_end = xtc_clock_mono();

	double engine_s = (double)engine_ns / 1e9;
	double tps = engine_s > 0 ? (double)n_orders / engine_s : 0;

	printf("\nprocessed %ld orders: %.3f s in the engine, %.3f s with the "
	    "generator\n", n_orders, engine_s,
	    (double)(wall_end - wall_start) / 1e9);
	printf("(%ld more cancels and modifies found no resting order and "
	    "were not sent)\n", none);
	printf("throughput: %.0f orders/s (%.2f M TPS)\n", tps, tps / 1e6);
	printf("book at the end: %zu orders on %zu bid, %zu ask, and %zu stop "
	    "price levels\n", xtc_chash_size(book->order_map),
	    xtc_chash_size(book->limit_buy_map),
	    xtc_chash_size(book->limit_sell_map),
	    xtc_chash_size(book->stop_map));
	printf("\n%-18s %9s %7s %7s %7s %7s %10s\n", "latency ns", "orders",
	    "mean", "p50", "p99", "p999", "max");
	report_row("all", OP_KINDS, lat, kinds, n_orders, scratch);
	for (int k = 0; k < OP_KINDS; k++)
		report_row(g_mix[k].name, k, lat, kinds, n_orders, scratch);

	xtc_free(lat);
	xtc_free(scratch);
	xtc_free(kinds);
	lob_book_destroy(book);
	return 0;
}
