/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * 16_l2book/test_book.c -- the engine's unit tests, a differential test
 * against the reference matcher, and the determinism digest.
 *
 *	Pure C, no libxtc: the engine is a library-free core.
 *	Exit 0 = every case passed; each failing case prints its name.
 */
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "book.h"
#include "refbook.h"

static int failures;

#define CHECK(c) do { \
	if (!(c)) { \
		printf("  FAIL %s:%d: %s\n", __func__, __LINE__, #c); \
		failures++; \
		return; \
	} \
} while (0)

static book_event_t evbuf[8192];
static book_out_t out;

static void
reset_out(void)
{
	out.ev = evbuf;
	out.cap = sizeof evbuf / sizeof evbuf[0];
	out.n = 0;
	out.overflow = 0;
}

/* A book in one of two buffers (slot 0 or 1), so a test can hold two. */
static book_t *
mkbook_in(int slot, uint32_t max_orders, int64_t ref, int pro_rata,
    int64_t band_bp)
{
	static unsigned char *mem[2];
	static size_t memlen[2];
	book_config_t cfg;
	book_t *b;
	size_t n;

	memset(&cfg, 0, sizeof cfg);
	cfg.max_orders = max_orders;
	cfg.tick = 1;
	cfg.ref_price = ref;
	cfg.band_pct_bp = band_bp;
	cfg.pro_rata = pro_rata;
	n = book_bytes(&cfg);
	if (n > memlen[slot]) {
		free(mem[slot]);
		if (posix_memalign((void **)&mem[slot], 64, n) != 0)
			abort();
		memlen[slot] = n;
	}
	if (book_init(&b, mem[slot], memlen[slot], &cfg) != 0)
		abort();
	reset_out();
	return b;
}

static book_t *
mkbook(uint32_t max_orders, int pro_rata, int64_t band_bp)
{
	return mkbook_in(0, max_orders, 10000, pro_rata, band_bp); /* $100 */
}

/* Times the book's price window has moved. */
static uint64_t
rebases(const book_t *b)
{
	return b->rebases;
}

static book_order_t
lim(uint64_t id, int side, int64_t px, int64_t qty)
{
	book_order_t o;
	memset(&o, 0, sizeof o);
	o.id = id;
	o.side = (uint8_t)side;
	o.type = BOOK_LIMIT;
	o.tif = BOOK_GTC;
	o.price = px;
	o.qty = qty;
	return o;
}

static int
count(uint8_t kind)
{
	uint32_t i;
	int n = 0;
	for (i = 0; i < out.n; i++)
		if (out.ev[i].kind == kind)
			n++;
	return n;
}

static const book_event_t *
nth(uint8_t kind, int k)
{
	uint32_t i;
	for (i = 0; i < out.n; i++)
		if (out.ev[i].kind == kind && k-- == 0)
			return &out.ev[i];
	return NULL;
}

/* ---- unit cases ---------------------------------------------------- */

static void
t_rest_and_bbo(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o = lim(1, BOOK_BUY, 9990, 100);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10010, 50);
	book_submit(b, &o, 0, &out);
	CHECK(book_best(b, BOOK_BUY) == 9990);
	CHECK(book_best(b, BOOK_SELL) == 10010);
	CHECK(book_level_qty(b, BOOK_BUY, 9990) == 100);
	CHECK(count(BOOK_EV_ACCEPTED) == 2);
	CHECK(book_check(b) == 0);
}

/* The intrepidkarthi quickstart: alice 5 @101, bob 2 @101 behind her,
 * carol buys 4 @99; dave buys 6 @101 fills alice 5 then bob 1; erin's
 * post-only buy @101 is rejected. */
static void
t_quickstart(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	const book_event_t *t;

	o = lim(1, BOOK_SELL, 10100, 5);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10100, 2);
	book_submit(b, &o, 0, &out);
	o = lim(3, BOOK_BUY, 9900, 4);
	book_submit(b, &o, 0, &out);
	reset_out();
	o = lim(4, BOOK_BUY, 10100, 6);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 2);
	t = nth(BOOK_EV_TRADE, 0);
	CHECK(t->other == 1 && t->qty == 5 && t->price == 10100);
	t = nth(BOOK_EV_TRADE, 1);
	CHECK(t->other == 2 && t->qty == 1);
	CHECK(book_level_qty(b, BOOK_SELL, 10100) == 1);
	reset_out();
	o = lim(5, BOOK_BUY, 10100, 1);
	o.flags = BOOK_F_POST_ONLY;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 1);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_POST_ONLY_CROSS);
	CHECK(book_check(b) == 0);
}

static void
t_market_sweeps_levels(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	o = lim(1, BOOK_SELL, 10001, 10);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10002, 10);
	book_submit(b, &o, 0, &out);
	o = lim(3, BOOK_SELL, 10005, 10);
	book_submit(b, &o, 0, &out);
	reset_out();
	memset(&o, 0, sizeof o);
	o.id = 9;
	o.side = BOOK_BUY;
	o.type = BOOK_MARKET;
	o.qty = 25;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 3);
	CHECK(nth(BOOK_EV_TRADE, 2)->price == 10005);
	CHECK(nth(BOOK_EV_TRADE, 2)->qty == 5);
	CHECK(book_best(b, BOOK_SELL) == 10005);
	CHECK(book_level_qty(b, BOOK_SELL, 10005) == 5);
	/* A market order that outsizes the book cancels its remainder. */
	reset_out();
	o.id = 10;
	o.qty = 100;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 1);
	CHECK(nth(BOOK_EV_CANCELED, 0)->qty == 95);
	CHECK(book_best(b, BOOK_SELL) == BOOK_NO_PRICE);
	CHECK(book_check(b) == 0);
}

static void
t_ioc_fok(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	o = lim(1, BOOK_SELL, 10000, 10);
	book_submit(b, &o, 0, &out);
	reset_out();
	o = lim(2, BOOK_BUY, 10000, 15);
	o.tif = BOOK_FOK;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 0);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_FOK_UNFILLABLE);
	CHECK(book_level_qty(b, BOOK_SELL, 10000) == 10);
	reset_out();
	o = lim(3, BOOK_BUY, 10000, 15);
	o.tif = BOOK_IOC;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 1);
	CHECK(nth(BOOK_EV_CANCELED, 0)->qty == 5);
	CHECK(nth(BOOK_EV_CANCELED, 0)->reason == BOOK_R_IOC);
	CHECK(book_best(b, BOOK_BUY) == BOOK_NO_PRICE);
	CHECK(book_check(b) == 0);
}

static void
t_cancel_reduce_replace(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	o = lim(1, BOOK_BUY, 9990, 10);
	o.account = 7;
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_BUY, 9990, 10);
	o.account = 8;
	book_submit(b, &o, 0, &out);
	/* Reduce keeps priority: order 1 is still first at 9990. */
	reset_out();
	book_reduce(b, 1, 7, 4, &out);
	CHECK(count(BOOK_EV_REDUCED) == 1);
	CHECK(book_level_qty(b, BOOK_BUY, 9990) == 14);
	o = lim(3, BOOK_SELL, 9990, 4);
	reset_out();
	book_submit(b, &o, 0, &out);
	CHECK(nth(BOOK_EV_TRADE, 0)->other == 1);
	/* Another account cannot cancel order 2. */
	reset_out();
	book_cancel(b, 2, 7, &out);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_UNKNOWN_ID);
	/* Replace loses priority and moves price. */
	reset_out();
	book_replace(b, 2, 8, 20, 9995, 6, 0, &out);
	CHECK(count(BOOK_EV_REPLACED) == 1);
	CHECK(book_level_qty(b, BOOK_BUY, 9990) == 0);
	CHECK(book_level_qty(b, BOOK_BUY, 9995) == 6);
	CHECK(book_find(b, 2) == NULL && book_find(b, 20) != NULL);
	reset_out();
	book_cancel(b, 20, 8, &out);
	CHECK(count(BOOK_EV_CANCELED) == 1);
	CHECK(book_best(b, BOOK_BUY) == BOOK_NO_PRICE);
	CHECK(book_check(b) == 0);
}

static void
t_cancel_all(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	int i;
	for (i = 0; i < 10; i++) {
		o = lim((uint64_t)(i + 1), i & 1, i & 1 ? 10010 + i : 9990 - i, 5);
		o.account = (uint32_t)(i % 3 == 0 ? 42 : 43);
		book_submit(b, &o, 0, &out);
	}
	reset_out();
	CHECK(book_cancel_all(b, 42, &out) == 4);
	CHECK(count(BOOK_EV_CANCELED) == 4);
	CHECK(book_check(b) == 0);
}

static void
t_iceberg(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o = lim(1, BOOK_SELL, 10000, 100);
	o.display = 10;
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10000, 5);
	book_submit(b, &o, 0, &out);
	CHECK(book_level_qty(b, BOOK_SELL, 10000) == 15);	/* 10 shown + 5 */
	reset_out();
	/* Buy 12: 10 from the iceberg's peak, then it refills to the back,
	 * so the next 2 come from order 2. */
	o = lim(3, BOOK_BUY, 10000, 12);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 2);
	CHECK(nth(BOOK_EV_TRADE, 0)->other == 1 && nth(BOOK_EV_TRADE, 0)->qty == 10);
	CHECK(nth(BOOK_EV_TRADE, 1)->other == 2 && nth(BOOK_EV_TRADE, 1)->qty == 2);
	CHECK(book_find(b, 1)->leaves == 90 && book_find(b, 1)->shown == 10);
	CHECK(book_level_qty(b, BOOK_SELL, 10000) == 13);
	CHECK(book_check(b) == 0);
}

static void
t_stp(void)
{
	static const struct {
		int mode;
		int trades, incoming_left, resting_left;
	} want[] = {
		{ BOOK_STP_CANCEL_NEWEST, 0, 0, 10 },
		{ BOOK_STP_CANCEL_OLDEST, 1, 0, -1 },
		{ BOOK_STP_CANCEL_BOTH, 0, 0, -1 },
		{ BOOK_STP_DECREMENT, 0, 0, 4 },
		{ BOOK_STP_ALLOW, 1, 0, 4 },
	};
	size_t k;
	for (k = 0; k < sizeof want / sizeof want[0]; k++) {
		book_t *b = mkbook(64, 0, 0);
		book_order_t o;
		const book_slot_t *r;
		o = lim(1, BOOK_SELL, 10000, 10);
		o.account = 5;
		book_submit(b, &o, 0, &out);
		o = lim(2, BOOK_SELL, 10001, 10);	/* another account, deeper */
		o.account = 6;
		book_submit(b, &o, 0, &out);
		reset_out();
		o = lim(3, BOOK_BUY, 10001, 6);
		o.account = 5;
		o.stp = (uint8_t)want[k].mode;
		book_submit(b, &o, 0, &out);
		r = book_find(b, 1);
		if (want[k].resting_left < 0)
			CHECK(r == NULL);
		else
			CHECK(r != NULL && r->leaves == want[k].resting_left);
		CHECK(count(BOOK_EV_TRADE) == want[k].trades ||
		    (want[k].mode == BOOK_STP_CANCEL_OLDEST &&
		    count(BOOK_EV_TRADE) == 1));
		CHECK(book_find(b, 3) == NULL);
		CHECK(book_check(b) == 0);
	}
}

static void
t_stops(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	o = lim(1, BOOK_SELL, 10000, 10);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10050, 10);
	book_submit(b, &o, 0, &out);
	/* A buy stop at 10000: triggers when a trade prints at >= 10000. */
	memset(&o, 0, sizeof o);
	o.id = 3;
	o.side = BOOK_BUY;
	o.type = BOOK_STOP;
	o.stop = 10000;
	o.qty = 15;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 0);
	reset_out();
	o = lim(4, BOOK_BUY, 10000, 1);
	book_submit(b, &o, 0, &out);
	/* 1 @10000 prints, the stop fires as a market buy 15: 9 @10000 then
	 * 6 @10050. */
	CHECK(count(BOOK_EV_TRIGGERED) == 1);
	CHECK(count(BOOK_EV_TRADE) == 3);
	CHECK(nth(BOOK_EV_TRADE, 2)->price == 10050);
	CHECK(book_level_qty(b, BOOK_SELL, 10050) == 4);
	CHECK(book_check(b) == 0);
}

/* Each stop that fires trades at the next one's trigger, so the price
 * moves each time, 200 times. */
static void
t_stops_move_the_price(void)
{
	book_t *b = mkbook(1024, 0, 0);
	book_order_t o;
	int i;

	for (i = 0; i <= 200; i++) {
		o = lim(1 + (uint64_t)i, BOOK_SELL, 10000 + i, 1);
		book_submit(b, &o, 0, &out);
	}
	for (i = 0; i < 200; i++) {
		o = lim(1000 + (uint64_t)i, BOOK_BUY, 0, 1);
		o.type = BOOK_STOP;
		o.stop = 10000 + i;
		book_submit(b, &o, 0, &out);
	}
	CHECK(b->n_stops[0] == 200 && book_check(b) == 0);
	o = lim(2000, BOOK_BUY, 10000, 1);
	book_submit(b, &o, 0, &out);
	CHECK(b->n_stops[0] == 0 && b->trades == 201 && b->n_live == 0);
	CHECK(b->last_price == 10200 && book_check(b) == 0);
}

/* A trailing stop passes a fixed one as the price falls. */
static void
t_trailing_passes(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	int i;

	for (i = 0; i < 2; i++) {	/* a trade at 10000, then at 9960 */
		o = lim(10 + (uint64_t)i, BOOK_SELL, i ? 9960 : 10000, 1);
		book_submit(b, &o, 0, &out);
		o = lim(20 + (uint64_t)i, BOOK_BUY, i ? 9960 : 10000, 1);
		book_submit(b, &o, 0, &out);
		if (i == 1)
			break;
		o = lim(1, BOOK_BUY, 0, 1);
		o.type = BOOK_TRAILING_STOP;
		o.stop = 50;			/* fires at 10050 */
		book_submit(b, &o, 0, &out);
		o = lim(2, BOOK_BUY, 0, 1);
		o.type = BOOK_STOP;
		o.stop = 10020;
		book_submit(b, &o, 0, &out);
		CHECK(b->pool[b->stops[0][0]].id == 2 && book_check(b) == 0);
	}
	CHECK(b->pool[b->stops[0][0]].id == 1 && book_check(b) == 0);
	CHECK(b->pool[b->stops[0][0]].stop == 10010);
}

/* No stop is fill-or-kill (see submit). */
static void
t_fok_stop(void)
{
	static const uint8_t type[] = { BOOK_STOP, BOOK_STOP_LIMIT,
		BOOK_TRAILING_STOP };
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	int i;

	for (i = 0; i < 3; i++) {
		o = lim(1 + (uint64_t)i, BOOK_BUY, 10100, 1);
		o.type = type[i];
		o.stop = 10100;
		o.tif = BOOK_FOK;
		book_submit(b, &o, 0, &out);
		CHECK(count(BOOK_EV_REJECTED) == i + 1 && nth(BOOK_EV_REJECTED,
		    i)->reason == BOOK_R_FOK_UNFILLABLE);
	}
	CHECK(b->n_live == 0 && book_check(b) == 0);
}

/* Stops that fire one another, and a chain of OCO partners, as long as a
 * client can make them: the first trade, and the first cancel, do it all. */
static void
t_long_chains(void)
{
	book_t *b = mkbook(3 * BOOK_MAX_STOPS, 0, 0);
	book_order_t o;
	int i;

	for (i = 0; i < BOOK_MAX_STOPS; i++) {
		o = lim(1 + (uint64_t)i, BOOK_BUY, 10000, 1);
		o.type = i % 2 ? BOOK_STOP_LIMIT : BOOK_TRAILING_STOP;
		o.stop = i % 2 ? 10000 : 1 + i;
		book_submit(b, &o, 0, &out);
	}
	CHECK(b->n_stops[0] == BOOK_MAX_STOPS);
	o.id = 9000;
	book_submit(b, &o, 0, &out);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_FULL);
	for (i = 0; i < 2; i++) {
		o = lim(9001 + (uint64_t)i, !i, 10000, 1);
		book_submit(b, &o, 0, &out);
	}
	/* The stop-limits rest at 10000; the trailing stops follow. */
	CHECK(b->n_stops[0] == BOOK_MAX_STOPS / 2 && b->trades == 1);
	CHECK(book_level_qty(b, BOOK_BUY, 10000) == BOOK_MAX_STOPS / 2);
	CHECK(book_check(b) == 0);
	for (i = 0; i < BOOK_MAX_STOPS; i++) {
		o = lim(10000 + (uint64_t)i, BOOK_BUY, 9000, 1);
		o.oco = o.id + 1;
		book_submit(b, &o, 0, &out);
	}
	book_cancel(b, 10000, 0, &out);
	CHECK(book_level_qty(b, BOOK_BUY, 9000) == 0 && book_check(b) == 0);
}

static void
t_stop_limit_and_oco(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	/* OCO bracket on a long: take-profit sell @10100, stop-limit sell
	 * triggered at 9900 limit 9890.  One printing cancels the other. */
	o = lim(10, BOOK_SELL, 10100, 5);
	o.oco = 11;
	book_submit(b, &o, 0, &out);
	memset(&o, 0, sizeof o);
	o.id = 11;
	o.side = BOOK_SELL;
	o.type = BOOK_STOP_LIMIT;
	o.stop = 9900;
	o.price = 9890;
	o.qty = 5;
	o.oco = 10;
	book_submit(b, &o, 0, &out);
	o = lim(1, BOOK_BUY, 9900, 3);
	book_submit(b, &o, 0, &out);
	reset_out();
	/* A sell prints at 9900: the stop-limit triggers, cancels the
	 * take-profit (OCO), and rests/trades at 9890. */
	o = lim(2, BOOK_SELL, 9900, 1);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRIGGERED) == 1);
	CHECK(book_find(b, 10) == NULL);
	CHECK(nth(BOOK_EV_CANCELED, 0)->reason == BOOK_R_OCO);
	CHECK(book_level_qty(b, BOOK_SELL, 10100) == 0);
	CHECK(book_check(b) == 0);
}

static void
t_trailing_stop(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	int i;
	/* Sell trailing stop, distance 20, from a last trade of 10000. */
	o = lim(1, BOOK_BUY, 9000, 100);	/* liquidity below */
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10000, 1);
	book_submit(b, &o, 0, &out);
	o = lim(3, BOOK_BUY, 10000, 1);
	book_submit(b, &o, 0, &out);		/* last = 10000 */
	memset(&o, 0, sizeof o);
	o.id = 4;
	o.side = BOOK_SELL;
	o.type = BOOK_TRAILING_STOP;
	o.stop = 20;
	o.qty = 10;
	book_submit(b, &o, 0, &out);
	CHECK(book_find(b, 4)->stop == 9980);
	/* Price walks up to 10050: the trigger follows to 10030. */
	for (i = 1; i <= 5; i++) {
		book_order_t s = lim(100 + (uint64_t)i, BOOK_SELL, 10000 + i * 10, 1);
		book_order_t t = lim(200 + (uint64_t)i, BOOK_BUY, 10000 + i * 10, 1);
		book_submit(b, &s, 0, &out);
		book_submit(b, &t, 0, &out);
	}
	CHECK(book_find(b, 4) != NULL && book_find(b, 4)->stop == 10030);
	/* A print at 10030 fires it into the 9000 bid. */
	reset_out();
	o = lim(300, BOOK_SELL, 10030, 1);
	book_submit(b, &o, 0, &out);
	o = lim(301, BOOK_BUY, 10030, 1);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRIGGERED) == 1);
	CHECK(book_find(b, 4) == NULL);
	CHECK(book_level_qty(b, BOOK_BUY, 9000) == 90);
	CHECK(book_check(b) == 0);
}

static void
t_pegged(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	o = lim(1, BOOK_BUY, 9990, 10);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10010, 10);
	book_submit(b, &o, 0, &out);
	memset(&o, 0, sizeof o);
	o.id = 3;
	o.side = BOOK_BUY;
	o.type = BOOK_PEGGED;
	o.peg = BOOK_PEG_MID;
	o.qty = 5;
	book_submit(b, &o, 0, &out);
	CHECK(book_find(b, 3) != NULL && book_find(b, 3)->price == 10000);
	o.id = 4;
	o.peg = BOOK_PEG_BID;
	o.peg_offset = 1;
	book_submit(b, &o, 0, &out);
	CHECK(book_find(b, 4)->price == 10001);
	CHECK(book_check(b) == 0);
}

static void
t_gtd_day_expiry(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o = lim(1, BOOK_BUY, 9990, 10);
	o.tif = BOOK_GTD;
	o.expire_ns = 1000;
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_BUY, 9991, 10);
	o.tif = BOOK_DAY;
	book_submit(b, &o, 0, &out);
	o = lim(3, BOOK_BUY, 9992, 10);
	book_submit(b, &o, 0, &out);
	reset_out();
	CHECK(book_expire(b, 999, &out) == 0);
	CHECK(book_expire(b, 1000, &out) == 1);
	CHECK(book_find(b, 1) == NULL);
	book_set_phase(b, BOOK_CLOSED, &out);
	CHECK(book_find(b, 2) == NULL);
	CHECK(book_find(b, 3) != NULL);		/* GTC survives the close */
	CHECK(book_check(b) == 0);
}

/*
 * book_expire and book_cancel_all against a list kept here.  Neither
 * walks the whole pool: expire returns at once until the earliest GTD
 * deadline is due, and both stop at the highest slot ever used.  Orders
 * come and go at random (nothing crosses, so only this test removes
 * them), time advances, and every expire and cancel-all must take out
 * exactly the orders the list says, however the deadlines and the
 * slots have been reused.
 */
static void
t_expire_cancel_all_bounds(void)
{
	enum { CAP = 512, STEPS = 60000 };
	static struct {
		uint64_t id;
		uint32_t account;
		int gtd;
		int64_t expire;
	} sh[CAP];
	book_t *b = mkbook(CAP, 0, 0);
	uint64_t r = 0x9e3779b97f4a7c15ull, id = 1;
	int64_t now = 0;
	int n = 0, step, i, want, expired = 0, swept = 0;

	for (step = 0; step < STEPS; step++) {
		int op;
		r ^= r << 13;
		r ^= r >> 7;
		r ^= r << 17;
		op = (int)(r % 100);
		reset_out();
		if (op < 55 && n < CAP) {
			/* A new order: one in three GTD, some of them stops. */
			int side = (int)(r >> 8 & 1);
			book_order_t o = lim(id, side, side ? 10010 +
			    (int64_t)(r >> 9 & 15) : 9990 - (int64_t)(r >> 9 & 15),
			    10);
			o.account = 1 + (uint32_t)(r >> 16 & 3);
			if ((r >> 20) % 3 == 0) {
				o.tif = BOOK_GTD;
				o.expire_ns = now + 1 + (int64_t)(r >> 24 & 1023);
			}
			if ((r >> 40) % 8 == 0) {
				o.type = BOOK_STOP_LIMIT;	/* held: no trades */
				o.stop = side ? 5000 : 15000;
			}
			book_submit(b, &o, now, &out);
			CHECK(count(BOOK_EV_ACCEPTED) == 1);
			sh[n].id = id++;
			sh[n].account = o.account;
			sh[n].gtd = o.tif == BOOK_GTD;
			sh[n++].expire = o.expire_ns;
		} else if (op < 80 && n > 0) {
			i = (int)((r >> 8) % (uint64_t)n);
			book_cancel(b, sh[i].id, 0, &out);
			CHECK(count(BOOK_EV_CANCELED) == 1);
			sh[i] = sh[--n];
		} else if (op < 82) {
			uint32_t acct = 1 + (uint32_t)(r >> 16 & 3);
			for (want = 0, i = 0; i < n; )
				if (sh[i].account == acct) {
					sh[i] = sh[--n];
					want++;
				} else
					i++;
			CHECK(book_cancel_all(b, acct, &out) == (uint32_t)want);
			swept += want;
		} else {
			now += (int64_t)(r >> 8 & 63);
			for (want = 0, i = 0; i < n; )
				if (sh[i].gtd && sh[i].expire <= now) {
					CHECK(book_find(b, sh[i].id) != NULL);
					sh[i] = sh[--n];
					want++;
				} else
					i++;
			CHECK(book_expire(b, now, &out) == (uint32_t)want);
			CHECK(count(BOOK_EV_CANCELED) == want);
			/* Every deadline left is later than now, and the book
			 * must know it: a next_expire left in the past would
			 * make every later call walk the pool again. */
			CHECK(b->next_expire > now);
			expired += want;
		}
		CHECK(b->n_live == (uint32_t)n);
		if (step % 512 == 0)
			CHECK(book_check(b) == 0);
	}
	for (i = 0; i < n; i++)
		CHECK(book_find(b, sh[i].id) != NULL);
	CHECK(book_check(b) == 0);
	CHECK(expired > 1000 && swept > 1000);
	/* The close takes the DAY orders whatever the deadlines say. */
	reset_out();
	{
		book_order_t o = lim(id, BOOK_BUY, 9000, 1);
		o.tif = BOOK_DAY;
		book_submit(b, &o, now, &out);
	}
	book_set_phase(b, BOOK_CLOSED, &out);
	CHECK(book_find(b, id) == NULL);
	CHECK(book_check(b) == 0);
}

static void
t_phases_and_auction(void)
{
	book_t *b = mkbook(256, 0, 0);
	book_order_t o;
	const book_event_t *t;
	uint32_t i;
	book_set_phase(b, BOOK_PREOPEN, &out);
	/* A crossed pre-open book: bids 10 @100.10, 20 @100.05; asks
	 * 15 @99.95, 10 @100.00, 10 @100.10.  25 shares can cross at 100.00
	 * and at 100.05 (bids >= p = 30, asks <= p = 25), both leaving an
	 * imbalance of 5, so the tie goes to the price nearest the
	 * reference, 100.00 (the NASDAQ cross rule: maximum volume, then
	 * minimum imbalance, then nearest the reference). */
	o = lim(1, BOOK_BUY, 10010, 10);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_BUY, 10005, 20);
	book_submit(b, &o, 0, &out);
	o = lim(3, BOOK_SELL, 9995, 15);
	book_submit(b, &o, 0, &out);
	o = lim(4, BOOK_SELL, 10000, 10);
	book_submit(b, &o, 0, &out);
	o = lim(5, BOOK_SELL, 10010, 10);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 0);	/* pre-open does not match */
	reset_out();
	book_set_phase(b, BOOK_CONTINUOUS, &out);
	CHECK(count(BOOK_EV_TRADE) > 0);
	for (i = 0; (t = nth(BOOK_EV_TRADE, (int)i)) != NULL; i++)
		CHECK(t->price == 10000);	/* one uniform price */
	CHECK(book_best(b, BOOK_BUY) < book_best(b, BOOK_SELL));
	CHECK(book_level_qty(b, BOOK_BUY, 10005) == 5);
	/* Halted: new orders refused, cancels allowed. */
	book_set_phase(b, BOOK_HALTED, &out);
	reset_out();
	o = lim(9, BOOK_BUY, 9000, 1);
	book_submit(b, &o, 0, &out);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_PHASE);
	book_cancel(b, 5, 0, &out);
	CHECK(count(BOOK_EV_CANCELED) == 1);
	CHECK(book_check(b) == 0);
}

static void
t_circuit_breaker(void)
{
	book_t *b = mkbook(64, 0, 500);	/* +-5% of 100.00 */
	book_order_t o = lim(1, BOOK_BUY, 10400, 1);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_ACCEPTED) == 1);
	o = lim(2, BOOK_BUY, 10600, 1);
	book_submit(b, &o, 0, &out);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_BAND);
}

static void
t_pro_rata(void)
{
	book_t *b = mkbook(64, 1, 0);
	book_order_t o;
	o = lim(1, BOOK_SELL, 10000, 30);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_SELL, 10000, 10);
	book_submit(b, &o, 0, &out);
	reset_out();
	o = lim(3, BOOK_BUY, 10000, 20);
	book_submit(b, &o, 0, &out);
	/* 20 against 30:10 -> 15 and 5. */
	CHECK(book_find(b, 1)->leaves == 15);
	CHECK(book_find(b, 2)->leaves == 5);
	CHECK(book_check(b) == 0);
}

static void
t_rejects(void)
{
	book_t *b = mkbook(4, 0, 0);
	book_order_t o = lim(1, BOOK_BUY, 9990, 0);
	book_submit(b, &o, 0, &out);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_BAD_QTY);
	reset_out();
	o = lim(1, BOOK_BUY, 9990, 1);
	book_submit(b, &o, 0, &out);
	book_submit(b, &o, 0, &out);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_DUPLICATE_ID);
	reset_out();
	o = lim(2, BOOK_BUY, 0, 1); /* not a price */
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_BUY, -5, 1);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_BUY, BOOK_PRICE_MAX + 1, 1);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 3);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_BAD_PRICE);
	CHECK(nth(BOOK_EV_REJECTED, 1)->reason == BOOK_R_BAD_PRICE);
	CHECK(nth(BOOK_EV_REJECTED, 2)->reason == BOOK_R_BAD_PRICE);
	reset_out();
	o = lim(2, 2, 9990, 1);			/* not a side */
	book_submit(b, &o, 0, &out);
	o = lim(2, 255, 9990, 1);
	o.type = BOOK_STOP;
	o.stop = 9990;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 2 && out.n == 2);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_BAD_PRICE);
	CHECK(nth(BOOK_EV_REJECTED, 1)->reason == BOOK_R_BAD_PRICE);
	reset_out();
	o = lim(3, BOOK_BUY, 9991, 1);
	book_submit(b, &o, 0, &out);
	o = lim(4, BOOK_BUY, 9992, 1);
	book_submit(b, &o, 0, &out);
	o = lim(5, BOOK_BUY, 9993, 1);
	book_submit(b, &o, 0, &out);
	o = lim(6, BOOK_BUY, 9994, 1);		/* pool of 4 is full */
	book_submit(b, &o, 0, &out);
	CHECK(nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_FULL);
	CHECK(book_check(b) == 0);
}

/* Events a flush was given, and the sequence of the last. */
static uint32_t flushed;
static uint64_t flush_seq;

static void
on_flush(book_out_t *o)
{
	uint32_t i;
	for (i = 0; i < o->n; i++, flushed++)
		if (o->ev[i].seq != ++flush_seq)
			flush_seq = 0;	/* a gap: fails the caller's check */
}

/* A command with more events than the buffer holds hands them on a
 * bufferful at a time, none lost and in order. */
static void
t_flush(void)
{
	book_t *b = mkbook(1024, 0, 0);
	book_event_t ev[7];
	book_out_t o7 = { .ev = ev, .cap = 7, .flush = on_flush };
	book_order_t o;
	uint64_t i;

	flushed = 0;
	flush_seq = 0;
	for (i = 1; i <= 600; i++) {
		o = lim(i, BOOK_SELL, 10010, 1);
		book_submit(b, &o, 0, &o7);
	}
	o = lim(1000, BOOK_BUY, 10010, 600);
	book_submit(b, &o, 0, &o7);
	on_flush(&o7);
	/* An accept and a level for each sell; 600 trades and a level. */
	CHECK(flushed == 600 * 2 + 600 + 1 && flush_seq == flushed);
	CHECK(o7.overflow == 0 && b->trades == 600 && book_check(b) == 0);
}

/* An iceberg may refill BOOK_MAX_REFILLS times, and those of one book
 * BOOK_MAX_REFILLS_ALL: each refill is a fill, so the count is the work
 * the order that takes them all has to do. */
static void
t_iceberg_bound(void)
{
	book_t *b = mkbook(128, 0, 0);
	book_order_t o = lim(1, BOOK_SELL, 10010, 2 * BOOK_MAX_REFILLS);
	uint64_t id;

	o.display = 2;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_ACCEPTED) == 1);
	o = lim(2, BOOK_SELL, 10010, 1000000000000);
	o.display = 1;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 1 &&
	    nth(BOOK_EV_REJECTED, 0)->reason == BOOK_R_BAD_QTY);
	for (id = 3; b->refills + BOOK_MAX_REFILLS <= BOOK_MAX_REFILLS_ALL;
	     id++) {
		o = lim(id, BOOK_SELL, 10010, BOOK_MAX_REFILLS);
		o.display = 1;
		book_submit(b, &o, 0, &out);
	}
	CHECK(id == 67 && count(BOOK_EV_REJECTED) == 1);
	o = lim(id, BOOK_SELL, 10010, BOOK_MAX_REFILLS);
	o.display = 1;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 2 &&
	    nth(BOOK_EV_REJECTED, 1)->reason == BOOK_R_FULL);
	/* A cancel gives its refills back. */
	book_cancel(b, 3, 3, &out);
	book_cancel(b, 3, 0, &out);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 3 && book_check(b) == 0);
}

/* ---- any price: the window moves, the overflow holds the rest ------ */

/*
 * The book's dense window is 4096 ticks around the reference (7952 ..
 * 12047 here); before it moved, every price outside it was refused
 * BOOK_R_BAD_PRICE for the life of the book.  A limit far above and far
 * below rest and fill, and a stop-limit priced far away is held,
 * triggers, and rests at its far price.
 */
static void
t_far_price(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;

	o = lim(1, BOOK_SELL, 110000, 5); /* $1,100.00 */
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_BUY, 1, 7); /* one cent */
	book_submit(b, &o, 0, &out);
	o = lim(3, BOOK_BUY, 9990, 4); /* and one near the touch */
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 0 && count(BOOK_EV_ACCEPTED) == 3);
	CHECK(book_best(b, BOOK_SELL) == 110000);
	CHECK(book_best(b, BOOK_BUY) == 9990);
	CHECK(book_level_qty(b, BOOK_SELL, 110000) == 5);
	CHECK(book_level_qty(b, BOOK_BUY, 1) == 7);
	CHECK(book_check(b) == 0);
	reset_out();
	o = lim(4, BOOK_BUY, 110000, 2);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 1);
	CHECK(nth(BOOK_EV_TRADE, 0)->other == 1 &&
	    nth(BOOK_EV_TRADE, 0)->price == 110000);
	reset_out();
	/* A market sell walks the bids from the touch down to one cent. */
	memset(&o, 0, sizeof o);
	o.id = 5;
	o.side = BOOK_SELL;
	o.type = BOOK_MARKET;
	o.qty = 11;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 2);
	CHECK(nth(BOOK_EV_TRADE, 0)->other == 3 &&
	    nth(BOOK_EV_TRADE, 0)->price == 9990);
	CHECK(nth(BOOK_EV_TRADE, 1)->other == 2 &&
	    nth(BOOK_EV_TRADE, 1)->price == 1);
	CHECK(book_best(b, BOOK_BUY) == BOOK_NO_PRICE);
	CHECK(book_check(b) == 0);
	/* A stop-limit sell, stop 9900, limit $500: held, then triggered by
	 * a print at 9900, it rests at its far limit. */
	b = mkbook(64, 0, 0);
	o = lim(10, BOOK_BUY, 9900, 3);
	book_submit(b, &o, 0, &out);
	memset(&o, 0, sizeof o);
	o.id = 11;
	o.side = BOOK_SELL;
	o.type = BOOK_STOP_LIMIT;
	o.stop = 9900;
	o.price = 50000;
	o.qty = 5;
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 0 && count(BOOK_EV_ACCEPTED) == 2);
	o = lim(12, BOOK_SELL, 9900, 1);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRIGGERED) == 1);
	CHECK(book_find(b, 11) != NULL && book_find(b, 11)->price == 50000);
	CHECK(book_level_qty(b, BOOK_SELL, 50000) == 5);
	CHECK(book_check(b) == 0);
}

/*
 * The opening auction over a pre-open book wider than the window: a bid
 * at $300.00 rests in the overflow.  Bids 5 @30000, 10 @9000; asks
 * 8 @5000, 4 @9500.  8 shares cross anywhere in 5000 .. 9000 (bids
 * >= p 15, asks <= p 8, imbalance 7), more than at any other price, so
 * the tie goes to the price nearest the reference 10000: 9000.  The
 * $300 bid trades first.
 */
static void
t_auction_wide(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	book_set_phase(b, BOOK_PREOPEN, &out);
	o = lim(1, BOOK_BUY, 30000, 5);
	book_submit(b, &o, 0, &out);
	o = lim(2, BOOK_BUY, 9000, 10);
	book_submit(b, &o, 0, &out);
	o = lim(3, BOOK_SELL, 5000, 8);
	book_submit(b, &o, 0, &out);
	o = lim(4, BOOK_SELL, 9500, 4);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_REJECTED) == 0 && count(BOOK_EV_TRADE) == 0);
	CHECK(book_check(b) == 0);
	reset_out();
	book_set_phase(b, BOOK_CONTINUOUS, &out);
	CHECK(count(BOOK_EV_TRADE) == 2);
	CHECK(nth(BOOK_EV_TRADE, 0)->id == 1 &&
	    nth(BOOK_EV_TRADE, 0)->other == 3 &&
	    nth(BOOK_EV_TRADE, 0)->qty == 5 &&
	    nth(BOOK_EV_TRADE, 0)->price == 9000);
	CHECK(nth(BOOK_EV_TRADE, 1)->id == 2 &&
	    nth(BOOK_EV_TRADE, 1)->other == 3 &&
	    nth(BOOK_EV_TRADE, 1)->qty == 3 &&
	    nth(BOOK_EV_TRADE, 1)->price == 9000);
	CHECK(book_best(b, BOOK_BUY) == 9000);
	CHECK(book_best(b, BOOK_SELL) == 9500);
	CHECK(book_level_qty(b, BOOK_BUY, 9000) == 7);
	CHECK(book_check(b) == 0);
}

/*
 * A trend: the touch walks 20,000 ticks up and back in steps of 50.  On
 * the way up a one-lot bid rests 5 below every step, so the bids span
 * five windows; on the way down each of those bids is hit at its own
 * price as the touch passes it (the overflow levels come back into the
 * window), and a one-lot ask rests 5 above every step.  At the end one
 * buy sweeps the 401 asks, window and overflow, in price order.
 */
static void
t_trend(void)
{
	book_t *b = mkbook(4096, 0, 0);
	book_order_t o;
	uint64_t id = 1, bid_id[401], ask_id[401];
	int64_t p;
	int k;

	for (k = 0; k <= 400; k++) {
		p = 10000 + 50 * (int64_t)k;
		reset_out();
		o = lim(id++, BOOK_SELL, p, 10); /* the touch */
		book_submit(b, &o, 0, &out);
		o = lim(id++, BOOK_BUY, p, 3);
		book_submit(b, &o, 0, &out);
		book_cancel(b, id - 2, 0, &out);
		o = lim(id, BOOK_BUY, p - 5, 1);
		bid_id[k] = id++;
		book_submit(b, &o, 0, &out);
		if (count(BOOK_EV_REJECTED) != 0)
			printf("  trend: up step %d (price %" PRId64
			       ") refused\n",
			    k, p);
		CHECK(count(BOOK_EV_REJECTED) == 0);
		CHECK(count(BOOK_EV_TRADE) == 1 &&
		    nth(BOOK_EV_TRADE, 0)->price == p);
		CHECK(book_best(b, BOOK_BUY) == p - 5);
		CHECK(book_check(b) == 0);
	}
	CHECK(book_level_qty(b, BOOK_BUY, 9995) == 1);
	for (k = 400; k >= 0; k--) {
		p = 10000 + 50 * (int64_t)k;
		reset_out();
		o = lim(id++, BOOK_SELL, p - 5, 1);
		book_submit(b, &o, 0, &out);
		CHECK(count(BOOK_EV_TRADE) == 1);
		CHECK(nth(BOOK_EV_TRADE, 0)->other == bid_id[k] &&
		    nth(BOOK_EV_TRADE, 0)->price == p - 5);
		o = lim(id, BOOK_SELL, p + 5, 1);
		ask_id[k] = id++;
		book_submit(b, &o, 0, &out);
		CHECK(count(BOOK_EV_REJECTED) == 0);
		CHECK(book_best(b, BOOK_SELL) == p + 5);
		CHECK(book_check(b) == 0);
	}
	reset_out();
	o = lim(id++, BOOK_BUY, 40000, 401);
	book_submit(b, &o, 0, &out);
	CHECK(count(BOOK_EV_TRADE) == 401);
	for (k = 0; k <= 400; k++)
		CHECK(nth(BOOK_EV_TRADE, k)->price == 10005 + 50 * (int64_t)k &&
		    nth(BOOK_EV_TRADE, k)->other == ask_id[k]);
	CHECK(b->n_live == 0 && book_best(b, BOOK_SELL) == BOOK_NO_PRICE);
	CHECK(book_check(b) == 0);
	CHECK(rebases(b) > 0);
	printf("  trend: 20000 ticks up and back, %" PRIu64 " re-bases\n",
	    rebases(b));
}

/*
 * intrepidkarthi's ThinBook scenario (bench_scenarios.c): 5,000 one-lot
 * asks at consecutive ticks 3000 .. 7999, the book centred on 5048.
 * Before the window moved, the top 904 were refused.  All rest, and
 * 10-lot buys walk them, 10 levels each, in price-time order, out of
 * the window and into the overflow.
 */
static void
t_thin_book(void)
{
	book_t *b = mkbook_in(0, 5100, 3000 + BOOK_LADDER / 2, 0, 0);
	book_order_t o;
	int64_t n = 0;
	int i, refused = 0, k;

	for (i = 0; i < 5000; i++) {
		reset_out();
		o = lim((uint64_t)i + 1, BOOK_SELL, 3000 + i, 1);
		book_submit(b, &o, 0, &out);
		refused += count(BOOK_EV_REJECTED);
	}
	if (refused)
		printf("  thin_book: %d of 5000 refused\n", refused);
	CHECK(refused == 0 && b->n_live == 5000);
	CHECK(book_check(b) == 0);
	for (i = 0; i < 500; i++) {
		reset_out();
		o = lim(10000 + (uint64_t)i, BOOK_BUY, i == 0 ? 3020 : 8000,
		    10);
		book_submit(b, &o, 0, &out);
		CHECK(count(BOOK_EV_TRADE) == 10);
		for (k = 0; k < 10; k++, n++)
			CHECK(nth(BOOK_EV_TRADE, k)->price == 3000 + n &&
			    nth(BOOK_EV_TRADE, k)->other == (uint64_t)n + 1);
		CHECK(book_check(b) == 0);
	}
	CHECK(b->n_live == 0);
}

/* ---- differential: the engine against the naive reference ---------- */

static uint64_t rng = 0x9e3779b97f4a7c15ull;

static uint64_t
rnd(void)
{
	rng ^= rng << 13;
	rng ^= rng >> 7;
	rng ^= rng << 17;
	return rng;
}

/* The engine's resting orders, in priority order, against the
 * reference's: the same ids, prices and leaves in the same order. */
typedef struct {
	const ref_book_t *ref;
	int side, i, bad;
} walk_t;

static void
walk_one(const book_slot_t *o, void *arg)
{
	walk_t *w = arg;
	const ref_ord_t *r;
	while (w->side < 2 && w->i >= w->ref->n[w->side]) {
		w->side++;
		w->i = 0;
	}
	if (w->side >= 2 || o->side != w->side) {
		w->bad++;
		return;
	}
	r = &w->ref->o[w->side][w->i++];
	if (r->id != o->id || r->price != o->price || r->leaves != o->leaves)
		w->bad++;
}

static int
same_book(const book_t *b, const ref_book_t *ref)
{
	walk_t w;
	memset(&w, 0, sizeof w);
	w.ref = ref;
	book_foreach_resting(b, walk_one, &w);
	return w.bad == 0 && (uint32_t)(ref->n[0] + ref->n[1]) == b->n_live;
}

/*
 * 200,000 random commands (limit, market, IOC, FOK, post-only, cancel,
 * reduce, replace) through the engine and refbook.h.  Every command
 * must trade the same quantity; every 1024 commands the two books must
 * hold the same orders in the same priority order.  Limit prices are
 * mid +- half (the book's window starts centred on mid): 20 keeps every
 * price inside the
 * engine's 4096-tick window, 20,000 spreads the book over ten windows
 * (refbook.h has no window, so this is the check that the overflow and
 * the re-bases change nothing).
 */
static void
differential(int64_t mid, int64_t half)
{
	static ref_book_t ref;
	book_t *b = mkbook_in(0, 4096, mid, 0, 0);
	uint64_t next_id = 1, ids[4096];
	int nids = 0, step;
	int64_t eng_vol = 0;
	uint32_t max_x = 0;

	memset(&ref, 0, sizeof ref);
	for (step = 0; step < 200000; step++) {
		uint64_t r = rnd();
		int op = (int)(r % 100);
		reset_out();
		if (op < 55 || nids == 0) {
			/* limit, near the touch; 1 in 8 IOC, 1 in 16 FOK, 1 in
			 * 16 post-only, 1 in 20 market */
			int side = (int)((r >> 8) & 1);
			int64_t px = mid +
			    (int64_t)((r >> 9) % (uint64_t)(2 * half + 1)) -
			    half;
			int64_t qty = 1 + (int64_t)((r >> 20) % 200);
			int tif = ((r >> 30) % 8) == 0 ? 1 :
			    ((r >> 33) % 16) == 0 ? 2 : 0;
			int post = tif == 0 && ((r >> 37) % 16) == 0;
			int market = ((r >> 41) % 20) == 0;
			book_order_t o = lim(next_id, side, px, qty);
			uint32_t i;
			int64_t got = 0, want;
			if (market) {
				o.type = BOOK_MARKET;
				o.price = 0;
				tif = tif == 2 ? 2 : 1;
				post = 0;	/* post-only is a limit-order flag */
			}
			o.tif = (uint8_t)(tif == 1 ? BOOK_IOC : tif == 2 ?
			    BOOK_FOK : BOOK_GTC);
			if (post)
				o.flags = BOOK_F_POST_ONLY;
			book_submit(b, &o, 0, &out);
			for (i = 0; i < out.n; i++)
				if (out.ev[i].kind == BOOK_EV_TRADE)
					got += out.ev[i].qty;
			/* A market order on an empty side is rejected by the
			 * engine and is a no-op in the reference too. */
			want = ref_submit(&ref, next_id, side, market, px, qty,
			    tif, post);
			if (got != want) {
				printf("  step %d: id %" PRIu64 " side %d %s "
				       "px %" PRId64 " qty %" PRId64 " tif %d "
				       "post %d: engine %" PRId64
				       " ref %" PRId64 "\n",
				    step, next_id, side, market ? "MKT" : "LMT",
				    px, qty, tif, post, got, want);
				for (i = 0; i < out.n; i++)
					printf("    ev %u kind %u id %" PRIu64
					       " other %" PRIu64 " px %" PRId64
					       " q %" PRId64 " r %u\n",
					    i, out.ev[i].kind, out.ev[i].id,
					    out.ev[i].other, out.ev[i].price,
					    out.ev[i].qty, out.ev[i].reason);
			}
			CHECK(got == want);
			eng_vol += got;
			if (book_find(b, next_id) != NULL && nids < 4096)
				ids[nids++] = next_id;
			next_id++;
		} else if (op < 85) {
			int k = (int)((r >> 8) % (uint64_t)nids);
			int rc_ref = ref_cancel(&ref, ids[k]);
			book_cancel(b, ids[k], 0, &out);
			CHECK((rc_ref == 0) == (count(BOOK_EV_CANCELED) == 1));
			ids[k] = ids[--nids];
		} else if (op < 95) {
			int k = (int)((r >> 8) % (uint64_t)nids);
			const book_slot_t *s = book_find(b, ids[k]);
			if (s != NULL && s->leaves > 1) {
				int64_t q = 1 + (int64_t)((r >> 20) %
				    (uint64_t)(s->leaves - 1));
				CHECK(ref_reduce(&ref, ids[k], q) == 0);
				book_reduce(b, ids[k], 0, q, &out);
				CHECK(count(BOOK_EV_REDUCED) == 1);
			}
		} else {
			/* replace = cancel + new limit (priority lost) */
			int k = (int)((r >> 8) % (uint64_t)nids);
			int s;
			int i = ref_find(&ref, ids[k], &s);
			int64_t px = mid +
			    (int64_t)((r >> 9) % (uint64_t)(2 * half + 1)) -
			    half;
			int64_t qty = 1 + (int64_t)((r >> 20) % 200);
			uint32_t e;
			int64_t got = 0;
			if (i >= 0) {
				(void)ref_cancel(&ref, ids[k]);
				book_replace(b, ids[k], 0, next_id, px, qty, 0,
				    &out);
				for (e = 0; e < out.n; e++)
					if (out.ev[e].kind == BOOK_EV_TRADE)
						got += out.ev[e].qty;
				CHECK(got == ref_submit(&ref, next_id, s, 0, px,
				    qty, 0, 0));
				eng_vol += got;
				ids[k] = next_id;
				if (book_find(b, next_id) == NULL)
					ids[k] = ids[--nids];
				next_id++;
			} else
				ids[k] = ids[--nids];
		}
		CHECK(out.overflow == 0);
		if (b->nx[0] + b->nx[1] > max_x)
			max_x = b->nx[0] + b->nx[1];
		if ((step & 1023) == 0) {
			int64_t p;
			int side, j;
			CHECK(book_check(b) == 0);
			CHECK(same_book(b, &ref));
			for (side = 0; side < 2; side++) {
				for (p = mid - 30; p <= mid + 30; p++)
					CHECK(book_level_qty(b, side, p) ==
					    ref_level(&ref, side, p));
				/* and the levels the reference holds, best
				 * and worst, wherever the window is */
				for (j = 0; j < ref.n[side]; j += j < 16 ?
				         1 :
				         ref.n[side] - 16 > j + 1 ?
				         ref.n[side] - 16 - j :
				         1)
					CHECK(book_level_qty(b, side,
					          ref.o[side][j].price) ==
					    ref_level(&ref, side,
					        ref.o[side][j].price));
			}
		}
	}
	CHECK(eng_vol == ref.volume);
	CHECK(book_check(b) == 0);
	CHECK(same_book(b, &ref));
	printf("  differential +-%" PRId64 ": 200000 commands, %" PRIu64
	       " trades, volume %" PRId64 ", %" PRIu64 " re-bases, up to %u "
	       "overflow levels, engine == reference\n",
	    half, b->trades, eng_vol, rebases(b), max_x);
}

static void
t_differential(void)
{
	differential(10000, 20);
}

static void
t_differential_wide(void)
{
	differential(30000, 20000);
}

/* ---- the window is invisible ---------------------------------------- */

/* One random command of every kind the engine takes, over centre +-
 * half ticks; the centre trends.  Same rng state, same command. */
static void
any_command(book_t *b, uint64_t *next_id, int64_t *centre, int64_t now,
    int64_t half)
{
	uint64_t r = rnd(), r2 = rnd();
	int op = (int)(r % 1000);
	int side = (int)((r >> 10) & 1);
	int64_t px =
	    *centre + (int64_t)((r >> 11) % (uint64_t)(2 * half + 1)) - half;
	int64_t qty = 1 + (int64_t)((r >> 26) % 300);
	uint64_t victim = 1 + (r2 >> 8) % *next_id;
	book_order_t o;

	*centre += (int64_t)((r2 >> 40) % 21) - 10;
	if (*centre < 7000)
		*centre = 7000;
	if (px < 1)
		px = 1;
	o = lim(*next_id, side, px, qty);
	o.account = 1 + (uint32_t)((r2 >> 2) % 4);
	if ((r2 >> 5) % 10 == 0)
		o.stp = (uint8_t)(1 + (r2 >> 12) % 4);
	if (op < 400) {
		int k = (int)((r2 >> 16) % 20);
		o.tif = (uint8_t)(k < 2 ? BOOK_IOC :
		        k < 3           ? BOOK_FOK :
		        k < 4           ? BOOK_DAY :
		        k < 5           ? BOOK_GTD :
		                          BOOK_GTC);
		o.expire_ns = now + 1 + (int64_t)((r2 >> 24) % 500);
		if (k == 5)
			o.flags = BOOK_F_POST_ONLY;
		if ((r2 >> 30) % 8 == 0)
			o.display = 1 + qty / 4;
	} else if (op < 450) {
		o.type = BOOK_MARKET;
		o.tif = (uint8_t)((r2 >> 16) % 4 == 0 ? BOOK_FOK : BOOK_IOC);
	} else if (op < 500) {
		int k = (int)((r2 >> 16) % 3);
		o.type = (uint8_t)(k == 0 ? BOOK_STOP :
		        k == 1            ? BOOK_STOP_LIMIT :
		                            BOOK_TRAILING_STOP);
		o.stop = k == 2 ? 1 + (int64_t)((r2 >> 20) % 300) : px;
		o.price = *centre +
		    (int64_t)((r2 >> 32) % (uint64_t)(2 * half + 1)) - half;
		if (o.price < 1)
			o.price = 1;
		/* a bracket: a same-side limit with this stop as its OCO
		 * partner (the stop gets the next id) */
		if (k == 1 && (r2 >> 50) % 2 == 0) {
			book_order_t tp = lim(*next_id, side, px, qty);
			tp.oco = *next_id + 1;
			o.oco = *next_id;
			o.id = ++*next_id;
			book_submit(b, &tp, now, &out);
		}
	} else if (op < 530) {
		o.type = BOOK_PEGGED;
		o.peg = (uint8_t)((r2 >> 16) % 3);
		o.peg_offset = (int64_t)((r2 >> 20) % 21) - 10;
	} else if (op < 750) {
		book_cancel(b, victim, 0, &out);
		return;
	} else if (op < 830) {
		book_reduce(b, victim, 0, (int64_t)((r2 >> 30) % 200), &out);
		return;
	} else if (op < 910) {
		book_replace(b, victim, 0, (*next_id)++, px, qty, now, &out);
		return;
	} else if (op < 915) {
		book_cancel_all(b, o.account, &out);
		return;
	} else if (op < 925) {
		book_expire(b, now, &out);
		return;
	} else if (op < 927) {
		/* a pre-open spell; the opening auction uncrosses it */
		book_set_phase(b,
		    b->phase == BOOK_PREOPEN ? BOOK_CONTINUOUS : BOOK_PREOPEN,
		    &out);
		return;
	}
	book_submit(b, &o, now, &out);
	(*next_id)++;
}

static uint64_t
events_hash(uint64_t h)
{
	uint32_t e;
	int i;
	for (e = 0; e < out.n; e++) {
		const unsigned char *p = (const void *)&out.ev[e];
		for (i = 0; i < (int)sizeof out.ev[e]; i++) {
			h ^= p[i];
			h *= 0x100000001b3ull;
		}
	}
	return h;
}

/*
 * Push book c's window: a one-lot sell just above the window (and above
 * the bid), cancelled at once.  It rests in the overflow, so the window
 * re-centres to take it (or onto the touch); after the cancel the
 * overflow may be empty again and then the window stays where it went.
 * The pool and the id map come back exactly as they were.  Book a gets
 * four cancels of an unknown id instead: four events, no change.  Both
 * sequences advance by four.
 */
static void
nudge(book_t *a, book_t *c, uint64_t far_id)
{
	int64_t bid = book_best(c, BOOK_BUY),
	        top = c->base + (int64_t)BOOK_LADDER;
	book_order_t o;
	int i;

	for (i = 0; i < 4; i++)
		book_cancel(a, far_id, 0, &out);
	o = lim(far_id, BOOK_SELL,
	    (bid != BOOK_NO_PRICE && bid >= top ? bid + 1 : top) +
	        (int64_t)(rnd() % 800),
	    1);
	book_submit(c, &o, 0, &out);
	book_cancel(c, far_id, 0, &out);
}

/*
 * The window is internal.  Two books get the same 30,000 random
 * commands (every order type and pre-open spells, over a trending
 * centre +- `half` ticks); every 64 commands book c's window is pushed
 * away (nudge), so the two windows spend much of the run in different
 * places.  Every event of every command must agree byte for byte and
 * the digests stay equal, wherever each window is.
 */
static void
window_invisible(int64_t half)
{
	book_t *a = mkbook_in(0, 8192, 10000, 0, 0);
	book_t *c = mkbook_in(1, 8192, 10000, 0, 0);
	uint64_t ha = 0xcbf29ce484222325ull, hc = ha, id[2] = { 1, 1 }, ra, rc;
	int64_t cen[2] = { 10000, 10000 };
	int apart = 0, apart_x = 0, step;

	for (step = 0; step < 30000; step++) {
		if ((step & 63) == 0) {
			reset_out();
			nudge(a, c, (1ull << 40) + (uint64_t)step);
			CHECK(a->seq == c->seq && a->n_live == c->n_live);
		}
		ra = 0x5eed0002ull + (uint64_t)step * 0x9e3779b97f4a7c15ull;
		rng = ra;
		reset_out();
		any_command(a, &id[0], &cen[0], step, half);
		ha = events_hash(ha);
		CHECK(out.overflow == 0);
		rng = ra;
		reset_out();
		any_command(c, &id[1], &cen[1], step, half);
		hc = events_hash(hc);
		CHECK(out.overflow == 0);
		if (ha != hc)
			printf("  window_invisible: events differ at command "
			       "%d\n",
			    step);
		CHECK(ha == hc);
		if (a->base != c->base) {
			apart++;
			apart_x +=
			    a->nx[0] + a->nx[1] + c->nx[0] + c->nx[1] > 0;
		}
		if ((step & 255) == 0) {
			CHECK(book_check(a) == 0 && book_check(c) == 0);
			CHECK(book_digest(a) == book_digest(c));
		}
	}
	CHECK(book_check(a) == 0 && book_check(c) == 0);
	CHECK(book_digest(a) == book_digest(c));
	ra = rebases(a);
	rc = rebases(c);
	printf("  window_invisible +-%" PRId64 ": %" PRIu64 " trades, windows "
	       "apart for %d of 30000 commands (%d with overflow levels), "
	       "re-bases %" PRIu64 " vs %" PRIu64 ", digest %016" PRIx64
	       " both\n",
	    half, a->trades, apart, apart_x, ra, rc, book_digest(a));
	CHECK(a->trades > 1000 && apart > 0 && rc != ra);
}

static void
t_window_invisible(void)
{
	window_invisible(1500);
	window_invisible(6000);
}

/* ---- determinism: same commands, same events, same digest --------- */

static uint64_t
run_tape(uint64_t seed, uint64_t *ev_hash)
{
	book_t *b = mkbook(4096, 0, 0);
	uint64_t h = 0xcbf29ce484222325ull, id;
	int i;
	rng = seed;
	for (id = 1; id <= 50000; id++) {
		uint64_t r = rnd();
		book_order_t o = lim(id, (int)(r & 1),
		    10000 + (int64_t)((r >> 1) % 31) - 15,
		    1 + (int64_t)((r >> 8) % 100));
		uint32_t e;
		reset_out();
		if ((r >> 20) % 4 == 0 && id > 10)
			book_cancel(b, id - 1 - (r >> 24) % 10, 0, &out);
		else
			book_submit(b, &o, (int64_t)id, &out);
		for (e = 0; e < out.n; e++) {
			const unsigned char *p = (const void *)&out.ev[e];
			for (i = 0; i < (int)sizeof out.ev[e]; i++) {
				h ^= p[i];
				h *= 0x100000001b3ull;
			}
		}
	}
	*ev_hash = h;
	return book_digest(b);
}

/*
 * A book that stays small but sees many orders over its life (every
 * venue, and the browser console) must keep accepting them: the id map
 * may not fill up with the ids of orders long gone.  64 slots give a
 * 128-entry map with 8 orders live; before the fix (tombstones that
 * never came back) the first order refused BOOK_R_FULL was number
 * 11,142.  50,000 is 4.5x that.
 */
static void
t_id_churn(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	uint64_t id;

	for (id = 1; id <= 50000; id++) {
		reset_out();
		o = lim(id, (int)(id & 1), id & 1 ? 10010 : 9990, 10);
		book_submit(b, &o, 0, &out);
		if (count(BOOK_EV_REJECTED) != 0)
			printf("  id_churn: order %" PRIu64 " refused\n", id);
		CHECK(count(BOOK_EV_REJECTED) == 0);
		if (id > 8) {
			reset_out();
			book_cancel(b, id - 8, 0, &out);
			CHECK(count(BOOK_EV_CANCELED) == 1);
		}
	}
	for (id = 49993; id <= 50000; id++)
		CHECK(book_find(b, id) != NULL && book_find(b, id)->live == 1);
	CHECK(book_find(b, 49992) == NULL);
	CHECK(b->map_used == 8);
	CHECK(book_check(b) == 0);
}

/* Random victims, up to 64 live (half the map): deletes land in the
 * middle of probe runs, including runs that wrap the table. */
static void
t_id_churn_random(void)
{
	book_t *b = mkbook(64, 0, 0);
	book_order_t o;
	uint64_t live[64], r = 7, id;
	int n = 0, i;

	for (id = 1; id <= 200000; id++) {
		r ^= r << 13;
		r ^= r >> 7;
		r ^= r << 17;
		if (n == 64 || (n > 0 && (r & 3) == 0)) {
			int k = (int)((r >> 8) % (uint64_t)n);
			reset_out();
			book_cancel(b, live[k], 0, &out);
			CHECK(count(BOOK_EV_CANCELED) == 1);
			CHECK(book_find(b, live[k]) == NULL);
			live[k] = live[--n];
		}
		reset_out();
		o = lim(id, (int)(r >> 20 & 1), r >> 20 & 1 ? 10010 : 9990, 10);
		book_submit(b, &o, 0, &out);
		CHECK(count(BOOK_EV_REJECTED) == 0);
		live[n++] = id;
	}
	for (i = 0; i < n; i++)
		CHECK(book_find(b, live[i]) != NULL);
	CHECK(b->map_used == (uint32_t)n);
	CHECK(book_check(b) == 0);
}

static void
t_determinism(void)
{
	uint64_t e1, e2, d1, d2, d3, e3;
	d1 = run_tape(42, &e1);
	d2 = run_tape(42, &e2);
	d3 = run_tape(43, &e3);
	CHECK(d1 == d2 && e1 == e2);
	CHECK(d1 != d3);
	printf("  determinism: seed 42 digest %016" PRIx64 " events %016" PRIx64
	    " (twice), seed 43 differs\n", d1, e1);
}

int
main(int argc, char **argv)
{
	static const struct {
		const char *name;
		void (*fn)(void);
	} cases[] = {
		{ "rest_and_bbo", t_rest_and_bbo },
		{ "quickstart", t_quickstart },
		{ "market_sweeps_levels", t_market_sweeps_levels },
		{ "ioc_fok", t_ioc_fok },
		{ "cancel_reduce_replace", t_cancel_reduce_replace },
		{ "cancel_all", t_cancel_all },
		{ "iceberg", t_iceberg },
		{ "stp", t_stp },
		{ "stops", t_stops },
		{ "stops_move_the_price", t_stops_move_the_price },
		{ "trailing_passes", t_trailing_passes },
		{ "fok_stop", t_fok_stop },
		{ "long_chains", t_long_chains },
		{ "stop_limit_and_oco", t_stop_limit_and_oco },
		{ "trailing_stop", t_trailing_stop },
		{ "pegged", t_pegged },
		{ "gtd_day_expiry", t_gtd_day_expiry },
		{ "expire_cancel_all_bounds", t_expire_cancel_all_bounds },
		{ "phases_and_auction", t_phases_and_auction },
		{ "circuit_breaker", t_circuit_breaker },
		{ "pro_rata", t_pro_rata },
		{ "rejects", t_rejects },
		{ "flush", t_flush },
		{ "iceberg_bound", t_iceberg_bound },
		{ "far_price", t_far_price },
		{ "auction_wide", t_auction_wide },
		{ "trend", t_trend },
		{ "thin_book", t_thin_book },
		{ "id_churn", t_id_churn },
		{ "id_churn_random", t_id_churn_random },
		{ "differential", t_differential },
		{ "differential_wide", t_differential_wide },
		{ "window_invisible", t_window_invisible },
		{ "determinism", t_determinism },
	};
	size_t i;
	(void)argv;
	if (argc > 1) {
		printf("usage: test_book\n\nThe l2book engine's unit, "
		    "differential and determinism tests.\n");
		return 0;
	}
	for (i = 0; i < sizeof cases / sizeof cases[0]; i++) {
		int before = failures;
		cases[i].fn();
		printf("%s %s\n", failures == before ? "ok  " : "FAIL",
		    cases[i].name);
	}
	if (failures) {
		printf("test_book: %d failure(s)\n", failures);
		return 1;
	}
	printf("test_book: all %zu cases passed\n", i);
	return 0;
}
