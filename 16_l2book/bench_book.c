/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * 16_l2book/bench_book.c -- the bare engine, one core, no runtime.
 *
 *	What it measures: one in-process call into the matching engine, on
 *	a book held at DEPTH resting orders, for three flows.  A flow is
 *	the share of its operations that are marketable (IOC) orders, each
 *	priced to walk up to `spread` levels; every other operation is a
 *	new resting order within `spread` ticks of the touch while the
 *	book is below DEPTH, and the cancel of the oldest resting order
 *	once it is not.  So adds replace what the cancels and the fills
 *	take out, and the book stays the size the run was asked for:
 *	  cancel-heavy   2 % marketable: nearly every order is cancelled,
 *	                 the shape a US equity book sees (most never trade);
 *	  mixed         15 % marketable;
 *	  sweep         40 % marketable: most resting orders are traded
 *	                 away before their cancel comes.
 *	The generator never looks an order up in the book: it keeps what
 *	each of its orders has left from the engine's own trade events, so
 *	a timed call finds the book's memory as cold as the flow left it.
 *	Per-op latency comes from rdtsc-free clock_gettime(CLOCK_MONOTONIC)
 *	pairs, so the absolute floor includes ~20 ns of clock overhead; the
 *	median-to-tail shape is the signal.  Throughput is wall time over
 *	the whole run with no per-op timing.  Nothing here includes a
 *	network, a codec, a session, or a log: it is a floor, not an
 *	end-to-end latency.  The venue benchmark (l2book --bench) adds the
 *	isolate/fiber path.
 */
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "book.h"
#include "hist.h"

static uint64_t rng = 0x2545f4914f6cdd1dull;

static inline uint64_t
rnd(void)
{
	rng ^= rng << 13;
	rng ^= rng >> 7;
	rng ^= rng << 17;
	return rng;
}

static inline uint64_t
now_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static book_event_t evbuf[1024];

typedef struct {
	const char *name;
	int pct_market;		/* share of the ops that are marketable */
	int spread;		/* ticks from the touch a new order may land */
} flow_t;

/*
 * One run's state.  Order ids are handed out in sequence, and
 * left[id & mask] is the quantity order id still has resting (0: it is
 * an IOC, or it has traded away, or it was cancelled).  The oldest
 * resting order is then the first id from `oldest` on with something
 * left, and no id below `oldest` rests.
 */
typedef struct {
	book_t *b;
	int32_t *left;
	uint64_t mask;
	uint64_t next_id, oldest;
} run_t;

/* The id of the oldest resting order, or 0 when nothing rests. */
static uint64_t
oldest_resting(run_t *r)
{
	while (r->oldest < r->next_id)
		if (r->left[r->oldest++ & r->mask] > 0)
			return r->oldest - 1;
	return 0;
}

/* One operation of the flow; timed into h when h is not NULL. */
static void
step(run_t *r, const flow_t *f, long depth, hist_t *h)
{
	book_t *b = r->b;
	book_out_t out = { .ev = evbuf, .cap = 1024 };
	uint64_t x = rnd(), s = 0, id;
	int market = (int)(x % 100) < f->pct_market;
	int side = (int)((x >> 8) & 1);
	int64_t bid = book_best(b, BOOK_BUY), ask = book_best(b, BOOK_SELL);
	book_order_t o;
	uint32_t k;

	if (!market && (long)b->n_live >= depth &&
	    (id = oldest_resting(r)) != 0) {
		if (h != NULL)
			s = now_ns();
		book_cancel(b, id, 0, &out);
		if (h != NULL)
			hist_record(h, now_ns() - s);
		return;
	}
	if (r->next_id - r->oldest > r->mask) {
		fprintf(stderr, "bench_book: %s: more than %" PRIu64 " orders "
		    "younger than the oldest resting one\n", f->name, r->mask);
		exit(1);
	}
	memset(&o, 0, sizeof o);
	o.id = r->next_id++;
	o.side = (uint8_t)side;
	o.qty = 100 * (1 + (int64_t)((x >> 9) % 5));
	if (market) {
		o.type = BOOK_LIMIT;
		o.tif = BOOK_IOC;
		o.price = side == BOOK_BUY ?
		    (ask == BOOK_NO_PRICE ? 10000 : ask + f->spread) :
		    (bid == BOOK_NO_PRICE ? 10000 : bid - f->spread);
	} else {
		/* Up to `spread` ticks behind the best price it could have
		 * without trading: measured from the opposite touch, so the
		 * resting orders close the gap the marketable ones open and
		 * the spread does not drift apart as the run goes on. */
		int64_t off = (int64_t)((x >> 12) % (uint64_t)(f->spread + 1));
		if (side == BOOK_BUY)
			o.price = ask != BOOK_NO_PRICE ? ask - 1 - off :
			    bid != BOOK_NO_PRICE ? bid - off : 9999;
		else
			o.price = bid != BOOK_NO_PRICE ? bid + 1 + off :
			    ask != BOOK_NO_PRICE ? ask + off : 10001;
	}
	if (h != NULL)
		s = now_ns();
	book_submit(b, &o, 0, &out);
	if (h != NULL)
		hist_record(h, now_ns() - s);
	/* A resting order never crosses, so it rests whole or not at all;
	 * a marketable one takes its fills out of the orders it met. */
	r->left[o.id & r->mask] = !market && out.n > 0 &&
	    out.ev[0].kind == BOOK_EV_ACCEPTED ? (int32_t)o.qty : 0;
	for (k = 0; k < out.n; k++)
		if (out.ev[k].kind == BOOK_EV_TRADE)
			r->left[out.ev[k].other & r->mask] -=
			    (int32_t)out.ev[k].qty;
}

static void
run(const flow_t *f, long depth, long ops, hist_t *h, double *mops)
{
	book_config_t cfg;
	run_t r;
	void *mem;
	uint64_t t0, t1, id_t0;
	long i;

	memset(&cfg, 0, sizeof cfg);
	cfg.max_orders = (uint32_t)(2 * depth + 1024);
	cfg.tick = 1;
	cfg.ref_price = 10000;
	memset(&r, 0, sizeof r);
	/* Room for the ids between the oldest resting order and the next
	 * one: the sweep flow hands out about 9 * DEPTH of them. */
	for (r.mask = 1024; r.mask < 32 * (uint64_t)depth; r.mask *= 2)
		;
	r.left = calloc(r.mask, sizeof *r.left);
	r.mask--;
	r.next_id = r.oldest = 1;
	if (r.left == NULL ||
	    posix_memalign(&mem, 64, book_bytes(&cfg)) != 0 ||
	    book_init(&r.b, mem, book_bytes(&cfg), &cfg) != 0)
		abort();
	/* Warm up, untimed: fill the book to DEPTH with the flow itself,
	 * then run it until every order of the fill has been replaced, so
	 * the book measured is the one this flow keeps. */
	while ((long)r.b->n_live < depth)
		step(&r, f, depth, NULL);
	for (id_t0 = r.next_id; r.oldest < id_t0; )
		step(&r, f, depth, NULL);
	t0 = now_ns();
	for (i = 0; i < ops; i++)
		step(&r, f, depth, h);
	t1 = now_ns();
	*mops = (double)ops / ((double)(t1 - t0) / 1e3);
	if (book_check(r.b) != 0 || (long)r.b->n_live < depth - depth / 8 - 16) {
		fprintf(stderr, "bench_book: %s: book_check failed, or the book "
		    "did not hold %ld orders (%u)\n", f->name, depth,
		    (unsigned)r.b->n_live);
		exit(1);
	}
	free(r.left);
	free(mem);
}

int
main(int argc, char **argv)
{
	static const flow_t flows[] = {
		{ "cancel-heavy", 2, 3 },
		{ "mixed", 15, 5 },
		{ "sweep", 40, 8 },
	};
	long ops = 2000000, depth = 20000;
	size_t i;

	if (argc > 1 && strcmp(argv[1], "--help") == 0) {
		printf("usage: bench_book [OPS [DEPTH]]\n\nThe bare matching "
		    "engine on one core: per-op latency and throughput of\n"
		    "three flows, OPS operations each (default 2000000) on a "
		    "book held at DEPTH\nresting orders (default 20000).\n");
		return 0;
	}
	if (argc > 1)
		ops = atol(argv[1]);
	if (argc > 2)
		depth = atol(argv[2]);
	if (ops < 1 || depth < 1 || depth > 10000000) {
		fprintf(stderr, "bench_book: bad OPS or DEPTH (see --help)\n");
		return 2;
	}
	printf("%ld resting orders, %ld ops per flow\n", depth, ops);
	printf("%-13s %9s %7s %7s %7s %7s %8s\n", "flow", "Mops/s", "p50",
	    "p99", "p999", "p9999", "max(ns)");
	for (i = 0; i < sizeof flows / sizeof flows[0]; i++) {
		static hist_t h;
		double mops_t, mops;
		memset(&h, 0, sizeof h);
		run(&flows[i], depth, ops, &h, &mops_t);
		run(&flows[i], depth, ops, NULL, &mops);	/* untimed */
		printf("%-13s %9.2f %7" PRIu64 " %7" PRIu64 " %7" PRIu64
		    " %7" PRIu64 " %8" PRIu64 "\n", flows[i].name, mops,
		    hist_q(&h, 0.50), hist_q(&h, 0.99), hist_q(&h, 0.999),
		    hist_q(&h, 0.9999), h.max);
	}
	return 0;
}
