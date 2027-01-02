/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * 16_l2book/book.h -- the matching engine: one limit order book.
 *
 *	A pure C11 core with no libc beyond memset/memcpy, no allocation
 *	after book_init, no floating point, no clock, no globals.  The
 *	server links it into a stackless Isolate (one book per symbol), and
 *	the same file compiles to wasm32 for the browser console, so the
 *	page runs the engine the venue runs.
 *
 *	Prices are int64 ticks, quantities int64 shares.  Every call is a
 *	command; its effects come back as events in a caller-supplied
 *	buffer (book_out_t).  The same command stream produces the same
 *	events and the same digest, byte for byte, on every platform.
 *
 *	Any price that is a positive whole number of ticks, up to
 *	BOOK_PRICE_MAX, is accepted (the circuit breaker, band_pct_bp, is a
 *	separate rule the venue configures).
 *
 *	Layout (why it is fast):
 *	  - Price ladder: a dense window of BOOK_LADDER levels indexed by
 *	    (price - base) / tick.  A two-level bitmap per side (64 words of
 *	    64 bits under one summary word) finds the best price and the next
 *	    level with a find-first-set, not a tree walk.
 *	  - The window moves (a re-base): when every live level fits in it,
 *	    it is centred on them; when they do not, it is centred on the
 *	    touch.  Levels outside it live in a per-side overflow store, a
 *	    sorted array of level slots, which best-price search and sweeps
 *	    fall through to when the window runs out.  A re-base is
 *	    O(BOOK_LADDER + levels moved) and rare; L2 events carry prices,
 *	    so it is invisible outside the engine.
 *	  - Orders: a fixed pool indexed by uint32 (no pointers, so the
 *	    pool is relocatable and wasm-safe), linked into a FIFO per level.
 *	  - Order ids: open-addressed hash, id -> pool index, O(1) cancel.
 *	  - Stops: one sorted array per side, triggered on each trade print.
 */
#ifndef L2BOOK_BOOK_H
#define L2BOOK_BOOK_H

#include <stddef.h>
#include <stdint.h>

#define BOOK_LADDER	4096u	/* ticks in the dense price band; pow2 */
#define BOOK_WORDS	(BOOK_LADDER / 64u)
#define BOOK_NONE	0xffffffffu
#define BOOK_NO_PRICE	INT64_MIN
/* The largest price accepted: differences and sums of two prices, and a
 * price plus the window, never overflow an int64. */
#define BOOK_PRICE_MAX	(INT64_MAX / 4)
/* The most times an iceberg may refill (quantity / display), and all the
 * resting icebergs of a book together.  Each refill is a fill of its own, so
 * the second bounds what one order that takes them all has to do: a fill
 * for each order in the book, and this many more. */
#define BOOK_MAX_REFILLS	1000
#define BOOK_MAX_REFILLS_ALL	(1u << 16)

/* The most stops a book holds.  One trade can fire them all, each at a
 * price of its own, and the trailing stops follow every one of those
 * prices: the work is the product of the two numbers. */
#define BOOK_MAX_STOPS		4096

typedef enum {
	BOOK_BUY = 0,
	BOOK_SELL = 1
} book_side_t;

typedef enum {
	BOOK_LIMIT = 0,
	BOOK_MARKET,
	BOOK_STOP,		/* becomes a market order when triggered */
	BOOK_STOP_LIMIT,	/* becomes a limit order when triggered */
	BOOK_TRAILING_STOP,	/* a stop whose trigger follows the price */
	BOOK_PEGGED		/* priced at entry off bid/ask/mid + offset */
} book_type_t;

typedef enum {
	BOOK_GTC = 0,
	BOOK_IOC,		/* fill what can, cancel the rest */
	BOOK_FOK,		/* fill all at once, or nothing */
	BOOK_DAY,		/* expires at the session close */
	BOOK_GTD		/* expires at expire_ns */
} book_tif_t;

typedef enum {
	BOOK_STP_ALLOW = 0,	/* self-trade allowed */
	BOOK_STP_CANCEL_NEWEST,	/* the incoming order is cancelled */
	BOOK_STP_CANCEL_OLDEST,	/* the resting order is cancelled */
	BOOK_STP_CANCEL_BOTH,
	BOOK_STP_DECREMENT	/* reduce both by the overlap, no trade */
} book_stp_t;

typedef enum {
	BOOK_PEG_BID = 0,
	BOOK_PEG_ASK,
	BOOK_PEG_MID
} book_peg_t;

/* Session phases.  The engine holds no calendar: the venue moves it. */
typedef enum {
	BOOK_PREOPEN = 0,	/* accept, do not match; the book may cross */
	BOOK_CONTINUOUS,
	BOOK_HALTED,		/* accept nothing but cancels */
	BOOK_CANCEL_ONLY,
	BOOK_CLOSED
} book_phase_t;

#define BOOK_F_POST_ONLY	0x01u	/* reject if it would trade on entry */
#define BOOK_F_ALL_OR_NONE	0x02u	/* reserved */

/* An order as submitted. */
typedef struct {
	uint64_t	id;		/* venue order id, unique per book */
	uint32_t	account;	/* owner; 0 = anonymous */
	uint8_t		side;		/* book_side_t */
	uint8_t		type;		/* book_type_t */
	uint8_t		tif;		/* book_tif_t */
	uint8_t		stp;		/* book_stp_t */
	uint8_t		flags;		/* BOOK_F_* */
	uint8_t		peg;		/* book_peg_t, for BOOK_PEGGED */
	int64_t		price;		/* limit price (LIMIT, STOP_LIMIT) */
	int64_t		stop;		/* trigger (STOP, STOP_LIMIT); trail
					 * distance for TRAILING_STOP */
	int64_t		qty;
	int64_t		display;	/* iceberg: shown size; 0 = all */
	int64_t		peg_offset;	/* ticks added to the peg reference */
	uint64_t	oco;		/* one-cancels-other partner id; 0 = none */
	int64_t		expire_ns;	/* GTD deadline (venue clock) */
} book_order_t;

/* Events, in the order they happened. */
typedef enum {
	BOOK_EV_ACCEPTED = 1,	/* rests (or is held as a stop) */
	BOOK_EV_TRADE,		/* a fill: maker id, taker id, price, qty */
	BOOK_EV_CANCELED,	/* by request, IOC rest, STP, OCO, expiry */
	BOOK_EV_REPLACED,	/* replace: new id, price, qty */
	BOOK_EV_REDUCED,	/* reduce in place, priority kept */
	BOOK_EV_REJECTED,
	BOOK_EV_TRIGGERED,	/* a stop became live */
	BOOK_EV_PHASE,		/* a session change */
	BOOK_EV_LEVEL		/* L2: a price level's new total (0 = gone) */
} book_ev_kind_t;

typedef enum {
	BOOK_R_NONE = 0,
	BOOK_R_DUPLICATE_ID,
	BOOK_R_UNKNOWN_ID,
	BOOK_R_BAD_QTY,		/* <= 0, or too many refills */
	/* a price <= 0, not a whole number of ticks, or > BOOK_PRICE_MAX;
	 * also a side or a type the book does not have */
	BOOK_R_BAD_PRICE,
	BOOK_R_POST_ONLY_CROSS,
	BOOK_R_FOK_UNFILLABLE,	/* also a stop with this tif: not taken */
	BOOK_R_NO_LIQUIDITY,	/* a market order met an empty side */
	BOOK_R_PHASE,		/* not accepted in this session phase */
	BOOK_R_BAND,		/* outside the price band (circuit breaker) */
	BOOK_R_FULL,		/* order pool or id map full, no refills left
				 * for an iceberg, or no room for a stop */
	BOOK_R_SELF_TRADE,	/* STP cancelled it */
	BOOK_R_EXPIRED,
	BOOK_R_OCO,		/* its partner traded or was cancelled */
	BOOK_R_IOC,		/* IOC remainder */
	BOOK_R_USER		/* cancelled by its owner */
} book_reason_t;

typedef struct {
	uint8_t		kind;		/* book_ev_kind_t */
	uint8_t		side;		/* the order's side (TRADE: taker's) */
	uint8_t		reason;		/* book_reason_t */
	uint8_t		_pad[5];
	uint64_t	id;		/* the order (TRADE: taker) */
	uint64_t	other;		/* TRADE: maker id; REPLACED: new id */
	int64_t		price;
	int64_t		qty;		/* TRADE: fill; LEVEL: new total;
					 * CANCELED/REDUCED: leaves after */
	uint32_t	account;	/* the order's owner (TRADE: taker) */
	uint32_t	maker_account;	/* TRADE */
	uint64_t	seq;		/* book sequence, gap-free */
} book_event_t;

/*
 * Where a command's events go.  One command can make any number of them
 * (an order that fills every order in the book, a cancel-all), so when
 * ev[] is full the engine calls flush, which takes the first n events,
 * and goes on from an empty buffer.  The book is mid-command then: flush
 * must not call into it.  Without a flush the rest of the events are
 * counted in overflow and lost.
 */
typedef struct book_out {
	book_event_t	*ev;
	uint32_t	cap;
	uint32_t	n;
	uint32_t	overflow;
	void		(*flush)(struct book_out *out);
	void		*arg;		/* flush's own */
} book_out_t;

/* One resting order (pool entry). */
typedef struct {
	uint64_t	id;
	uint64_t	oco;
	int64_t		price;
	int64_t		stop;		/* stops: current trigger */
	int64_t		leaves;		/* total remaining */
	int64_t		shown;		/* displayed part now resting */
	int64_t		display;	/* iceberg peak size; 0 = all */
	int64_t		expire_ns;
	int64_t		trail;		/* trailing distance */
	uint32_t	account;
	uint32_t	next;		/* FIFO / free list */
	uint32_t	prev;
	uint8_t		side;
	uint8_t		type;
	uint8_t		tif;
	uint8_t		stp;
	uint8_t		live;		/* 1 resting, 2 stop held */
	uint8_t		_pad[3];
} book_slot_t;

typedef struct {
	uint32_t	head, tail;	/* FIFO of pool indices */
	int64_t		qty;		/* displayed total at this price */
	uint32_t	count;
	uint32_t	xnext;		/* overflow slot: free-list link */
} book_level_t;

/* The window: level i is the price base + i * tick. */
typedef struct {
	book_level_t	lv[BOOK_LADDER];
	uint64_t	bits[BOOK_WORDS];	/* level i non-empty */
	uint64_t	summary;		/* word w non-empty */
	uint32_t	nlevels;		/* non-empty levels in the window */
	uint32_t	_pad;
} book_ladder_t;

/* An overflow level: a level outside the window, with its price. */
typedef struct {
	book_level_t	lv;
	int64_t		price;
} book_xlevel_t;

/* Configuration, fixed at init. */
typedef struct {
	uint32_t	max_orders;	/* pool size (resting + stops) */
	int64_t		tick;		/* price step in ticks (usually 1) */
	int64_t		ref_price;	/* initial window centre and LULD reference */
	int64_t		band_pct_bp;	/* circuit breaker: +- this many basis
					 * points of the reference; 0 = off */
	int		pro_rata;	/* 0 FIFO, 1 pro-rata at each level */
} book_config_t;

typedef struct {
	book_config_t	cfg;
	int64_t		base;		/* price of lv[0]; a multiple of tick */
	book_ladder_t	side[2];
	/* overflow: max_orders level slots shared by both sides (a level
	 * holds >= 1 order, so they never run out), and per side the slots
	 * in use, sorted worst price first (best last). */
	book_xlevel_t	*xlv;
	uint32_t	*xord[2];
	uint32_t	nx[2];
	uint32_t	xfree;		/* free-slot list */
	uint32_t	_xpad;
	uint64_t	rebases;	/* times the window moved */
	/* pool */
	book_slot_t	*pool;
	uint32_t	free_head;
	uint32_t	n_live;
	uint32_t	refills;	/* that the resting icebergs have left */
	uint32_t	_rpad;
	/* What bounds the two walks over the pool (book_cancel_all and
	 * book_expire): no slot at or above pool_hi has ever held an
	 * order, and no resting order has a GTD deadline before
	 * next_expire (INT64_MAX: none has one at all). */
	uint32_t	pool_hi;
	uint32_t	_ppad;
	int64_t		next_expire;
	/* id map: open addressing, cap = 2 * max_orders rounded to pow2 */
	uint64_t	*map_id;
	uint32_t	*map_ix;
	uint32_t	map_mask;
	uint32_t	map_used;	/* live ids */
	/* stops, sorted by trigger: buys ascending, sells descending */
	uint32_t	*stops[2];
	uint32_t	n_stops[2];
	/* state */
	uint8_t		phase;
	uint8_t		moved;		/* a level appeared or emptied */
	uint8_t		_pad[6];
	uint64_t	seq;
	int64_t		last_price;	/* last trade, BOOK_NO_PRICE if none */
	int64_t		ref;		/* circuit-breaker reference */
	uint64_t	trades;
	int64_t		volume;
} book_t;

/*
 * Memory: book_bytes(cfg) bytes, 64-byte aligned, owned by the caller
 * (an Isolate's working memory, a slab, or a wasm static).  book_init
 * lays the book out inside it: the order pool, the id map, the stops,
 * and the overflow store (max_orders level slots and two sorted index
 * arrays, 40 bytes per order), so nothing is allocated afterwards.
 * Returns 0, or -1 for a bad cfg (tick or ref_price <= 0 or too large)
 * or a short buffer.
 */
size_t	book_bytes(const book_config_t *cfg);
int	book_init(book_t **out, void *mem, size_t len, const book_config_t *cfg);

/* Commands.  Each appends its events to out (out->n is not reset). */
void	book_submit(book_t *b, const book_order_t *o, int64_t now_ns,
	    book_out_t *out);
void	book_cancel(book_t *b, uint64_t id, uint32_t account,
	    book_out_t *out);
/* Reduce leaves to new_qty (< leaves), keeping queue priority. */
void	book_reduce(book_t *b, uint64_t id, uint32_t account,
	    int64_t new_qty, book_out_t *out);
/* Cancel id and enter new_id at (price, qty): loses priority. */
void	book_replace(book_t *b, uint64_t id, uint32_t account,
	    uint64_t new_id, int64_t price, int64_t qty, int64_t now_ns,
	    book_out_t *out);
uint32_t book_cancel_all(book_t *b, uint32_t account, book_out_t *out);
/* GTD / DAY expiry: cancel every order whose deadline <= now (DAY
 * orders expire on the transition to CLOSED).  Cheap to call on a
 * timer: it looks at no order until the earliest deadline is due. */
uint32_t book_expire(book_t *b, int64_t now_ns, book_out_t *out);
/* Session: PREOPEN -> CONTINUOUS runs the opening auction first. */
void	book_set_phase(book_t *b, book_phase_t p, book_out_t *out);

/* Uncross the book at one price (the opening / reopening auction):
 * the price that maximises executed volume, ties to the smallest
 * imbalance, then nearest the reference.  Returns the volume crossed. */
int64_t	book_auction(book_t *b, book_out_t *out);

/* Queries. */
int64_t	book_best(const book_t *b, book_side_t s);	/* BOOK_NO_PRICE */
int64_t	book_level_qty(const book_t *b, book_side_t s, int64_t price);
/* Top `depth` levels of one side, best first: price[i], qty[i]. */
uint32_t book_depth(const book_t *b, book_side_t s, uint32_t depth,
	    int64_t *price, int64_t *qty);
const book_slot_t *book_find(const book_t *b, uint64_t id);
/* Every resting order, in priority order (each side best price first,
 * FIFO within a level), to fn; stops are not included.  For reading the
 * terminal book out of the engine (tests, cross-engine comparison). */
void	book_foreach_resting(const book_t *b,
	    void (*fn)(const book_slot_t *o, void *arg), void *arg);
/* FNV-1a over the canonical book (every live order, in priority order,
 * plus the stops and the sequence): equal books have equal digests. */
uint64_t book_digest(const book_t *b);
/* Self-check of every structural invariant; 0 = sound. */
int	book_check(const book_t *b);

#endif /* L2BOOK_BOOK_H */
