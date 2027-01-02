/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * 16_l2book/venue.c -- the book Isolates and the boot.
 *
 *	A book Isolate is the single writer of one symbol's book.  Its
 *	handler takes one command (a struct venue_cmd from a session fiber,
 *	through the shard's external ring), runs it through book.c, and fans
 *	the events out: execution reports to the owning session's mailbox,
 *	L2 level and trade updates to every market-data subscriber of the
 *	symbol.  It never blocks and never allocates: the book's memory is
 *	carved at boot, and a command with more events than the Isolate's
 *	buffer holds sends them on a bufferful at a time.
 *
 *	The handler measures two stages per command, into the symbol's
 *	stats: queue (session read -> handler start: the hop across the
 *	ring) and match (the book call itself).  The session measures the
 *	round trip.  These are what /stats and the --bench report show.
 */
#include <errno.h>
#include "xtc_atomic.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "venue.h"
#include "xtc_exec.h"
#include "xtc_inject.h"

/* ---- symbols ------------------------------------------------------- */

struct sym {
	char			name[VENUE_SYM_LEN];
	int			shard;
	xtc_tnt_handle_t book; /* set by the Isolate's init */
	struct venue_stats	stats;
	/* Market-data subscribers: written by the book Isolate only (on a
	 * VT_SUBSCRIBE), read by the same Isolate.  No lock. */
	xtc_pid_t		subs[VENUE_MAX_SUBS];
	int			nsubs;
	/* Snapshot of the top of book, published by the Isolate after each
	 * command for readers on other threads (/stats, readyz). */
	int64_t bid, ask, last;
	uint64_t seq;
};

static struct sym syms[VENUE_MAX_SYMS];
/* Each book's memory, recorded by its Isolate's init so the venue frees
 * it after xtc_tnt_run returns (an Isolate has no teardown hook). */
static void *book_mem[VENUE_MAX_SYMS];
static int nsyms;
static int64_t g_ref = 10000;

int venue_nsyms(void) { return nsyms; }
const char *venue_sym_name(int i) { return syms[i].name; }
xtc_tnt_handle_t
venue_sym_book(int i)
{
	return xtc_atomic_load_u64(&syms[i].book, xtc_mo_seq_cst);
}
struct venue_stats *venue_sym_stats(int i) { return &syms[i].stats; }
int venue_sym_shard(int i) { return syms[i].shard; }

int
venue_sym_index(const char *name)
{
	int i;
	for (i = 0; i < nsyms; i++)
		if (strncmp(syms[i].name, name, VENUE_SYM_LEN) == 0)
			return i;
	return -1;
}

uint64_t
venue_now_ns(void)
{
	return (uint64_t)xtc_clock_mono();
}

int64_t venue_sym_best(int i, int side);
int64_t
venue_sym_best(int i, int side)
{
	return side == BOOK_BUY ?
	    xtc_atomic_load_i64(&syms[i].bid, xtc_mo_seq_cst) :
	    xtc_atomic_load_i64(&syms[i].ask, xtc_mo_seq_cst);
}

int64_t venue_sym_last(int i);
int64_t
venue_sym_last(int i)
{
	return xtc_atomic_load_i64(&syms[i].last, xtc_mo_seq_cst);
}

xtc_tnt_send_result_t
venue_to_book(int sym, uint16_t tag, const struct venue_cmd *c)
{
	xtc_tnt_handle_t h;
	xtc_tnt_send_result_t r;

	if (sym < 0 || sym >= nsyms)
		return XTC_TNT_SEND_STALE_HANDLE;
	h = xtc_atomic_load_u64(&syms[sym].book, xtc_mo_seq_cst);
	if (h == XTC_TNT_HANDLE_NONE)
		return XTC_TNT_SEND_STALE_HANDLE;
	r = xtc_tnt_send_from(XTC_TNT_HANDLE_NONE, h, tag, c, sizeof *c);
	if (r != XTC_TNT_SEND_OK)
		xtc_atomic_fetch_add_u64(&syms[sym].stats.drops, 1,
		    xtc_mo_seq_cst);
	return r;
}

/* ---- the book Isolate ---------------------------------------------- */

/* Order ids: the venue id is (account << 40) | client_id, so a client
 * names only its own orders and two accounts never collide. */
static inline uint64_t
venue_id(uint32_t account, uint64_t client_id)
{
	return ((uint64_t)account << 40) | (client_id & ((1ull << 40) - 1));
}

static inline uint32_t
id_account(uint64_t id)
{
	return (uint32_t)(id >> 40);
}

static inline uint64_t
id_client(uint64_t id)
{
	return id & ((1ull << 40) - 1);
}

#define BOOK_EVBUF	512

typedef struct {
	int		sym;
	book_t		*b;
	void		*mem;
	/* account -> session pid that last sent a command for it (reports
	 * go there). */
	xtc_pid_t	owner[VENUE_MAX_ACCTS];
	/* account -> the last cancel-all done for it: whose, and which. */
	struct {
		xtc_pid_t	by;
		uint64_t	seq;
	} cancelled[VENUE_MAX_ACCTS];
	book_event_t	ev[BOOK_EVBUF];
	uint64_t	commands;
} book_iso_t;

struct book_init_args {
	int sym;
};

static void
md_publish(book_iso_t *bi, const struct venue_md *m)
{
	struct sym *s = &syms[bi->sym];
	int i;

	for (i = 0; i < s->nsubs; i++)
		if (xtc_send(s->subs[i], m, sizeof *m) != XTC_OK)
			xtc_atomic_fetch_add_u64(&s->stats.drops, 1,
			    xtc_mo_seq_cst);
}

static void
report(book_iso_t *bi, const book_event_t *e, uint64_t id, uint8_t liq,
    const struct venue_cmd *c, uint64_t t_matched)
{
	uint32_t acct = id_account(id);
	struct venue_report r;

	if (acct == 0 || acct >= VENUE_MAX_ACCTS || bi->owner[acct].gen == 0)
		return;
	memset(&r, 0, sizeof r);
	r.kind = e->kind;
	r.side = e->side;
	r.reason = e->reason;
	r.liquidity = liq;
	r.symbol = (uint16_t)bi->sym;
	r.client_id = id_client(id);
	r.other = e->kind == BOOK_EV_REPLACED ? id_client(e->other) : 0;
	r.price = e->price;
	r.qty = e->qty;
	r.seq = e->seq;
	/* Only the session that sent this command gets its timestamps. */
	r.t_ingress = (c != NULL && c->account == acct) ? c->t_ingress : 0;
	r.t_matched = t_matched;
	(void)xtc_send(bi->owner[acct], &r, sizeof r);
}

/* Fan the events in out to the sessions and the subscribers. */
static void
dispatch_events(book_iso_t *bi, const book_out_t *out,
    const struct venue_cmd *c, uint64_t t_matched)
{
	struct sym *s = &syms[bi->sym];
	uint32_t i;

	for (i = 0; i < out->n; i++) {
		const book_event_t *e = &out->ev[i];
		struct venue_md m;

		switch (e->kind) {
		case BOOK_EV_TRADE:
			report(bi, e, e->id, 'R', c, t_matched);
			report(bi, e, e->other, 'A', c, t_matched);
			xtc_atomic_fetch_add_u64(&s->stats.trades, 1,
			    xtc_mo_seq_cst);
			xtc_atomic_fetch_add_u64(&s->stats.volume,
			    (uint64_t)e->qty, xtc_mo_seq_cst);
			memset(&m, 0, sizeof m);
			m.kind = 'T';
			m.side = e->side;
			m.symbol = (uint16_t)bi->sym;
			m.price = e->price;
			m.qty = e->qty;
			m.seq = e->seq;
			md_publish(bi, &m);
			break;
		case BOOK_EV_LEVEL:
			memset(&m, 0, sizeof m);
			m.kind = 'B';
			m.side = e->side;
			m.symbol = (uint16_t)bi->sym;
			m.price = e->price;
			m.qty = e->qty;
			m.seq = e->seq;
			md_publish(bi, &m);
			break;
		case BOOK_EV_PHASE:
			memset(&m, 0, sizeof m);
			m.kind = 'H';
			m.symbol = (uint16_t)bi->sym;
			m.qty = e->qty;
			m.seq = e->seq;
			md_publish(bi, &m);
			break;
		case BOOK_EV_REJECTED:
			xtc_atomic_fetch_add_u64(&s->stats.rejects, 1,
			    xtc_mo_seq_cst);
			report(bi, e, e->id, 0, c, t_matched);
			break;
		default:
			report(bi, e, e->id, 0, c, t_matched);
			break;
		}
	}
}

/* Publish the top of the book for the readers on other threads. */
static void
publish_top(const book_iso_t *bi)
{
	struct sym *s = &syms[bi->sym];

	xtc_atomic_store_i64(&s->bid, book_best(bi->b, BOOK_BUY),
	    xtc_mo_seq_cst);
	xtc_atomic_store_i64(&s->ask, book_best(bi->b, BOOK_SELL),
	    xtc_mo_seq_cst);
	if (bi->b->last_price != BOOK_NO_PRICE)
		xtc_atomic_store_i64(&s->last, bi->b->last_price,
		    xtc_mo_seq_cst);
	xtc_atomic_store_u64(&s->seq, bi->b->seq, xtc_mo_seq_cst);
}

/* The command a full event buffer belongs to (book_out_t.arg). */
struct flush_arg {
	book_iso_t *bi;
	const struct venue_cmd *c;
};

static void
flush_events(book_out_t *out)
{
	const struct flush_arg *a = out->arg;
	dispatch_events(a->bi, out, a->c, venue_now_ns());
}

/* A new subscriber gets the whole book first (snapshot + every level),
 * then every change after its sequence. */
static void
send_snapshot(book_iso_t *bi, xtc_pid_t to)
{
	struct venue_md m;
	int64_t px[64], qty[64];
	uint32_t n, i;
	int side;

	memset(&m, 0, sizeof m);
	m.kind = 'S';
	m.symbol = (uint16_t)bi->sym;
	m.seq = bi->b->seq;
	m.price = bi->b->last_price;
	(void)xtc_send(to, &m, sizeof m);
	for (side = 0; side < 2; side++) {
		n = book_depth(bi->b, (book_side_t)side, 64, px, qty);
		for (i = 0; i < n; i++) {
			m.kind = 'B';
			m.side = (uint8_t)side;
			m.price = px[i];
			m.qty = qty[i];
			(void)xtc_send(to, &m, sizeof m);
		}
	}
}

static xtc_tnt_transition_t
book_init_fn(void *self, const void *args, size_t n)
{
	book_iso_t *bi = self;
	const struct book_init_args *a = args;
	book_config_t cfg;
	size_t len;

	(void)n;
	memset(bi, 0, sizeof *bi);
	bi->sym = a->sym;
	memset(&cfg, 0, sizeof cfg);
	cfg.max_orders = VENUE_MAX_ORDERS;
	cfg.tick = 1;
	cfg.ref_price = g_ref;
	cfg.band_pct_bp = 1000;		/* +-10%: a LULD-style band */
	len = book_bytes(&cfg);
	/* Boot-time allocation, once per symbol: never on the hot path. */
	if (posix_memalign(&bi->mem, 64, len) != 0 ||
	    book_init(&bi->b, bi->mem, len, &cfg) != 0)
		return xtc_tnt_transition_to_crash(XTC_TNT_FAULT_CONTRACT_VIOLATION);
	book_mem[a->sym] = bi->mem;
	xtc_atomic_store_i64(&syms[a->sym].bid, BOOK_NO_PRICE, xtc_mo_seq_cst);
	xtc_atomic_store_i64(&syms[a->sym].ask, BOOK_NO_PRICE, xtc_mo_seq_cst);
	xtc_atomic_store_i64(&syms[a->sym].last, g_ref, xtc_mo_seq_cst);
	xtc_atomic_store_u64(&syms[a->sym].book, xtc_tnt_self(),
	    xtc_mo_seq_cst);
	xtc_tnt_register_timer(100LL * 1000 * 1000, VT_TICK);
	return XTC_TNT_TRANSITION_WAIT_MESSAGE;
}

static void
order_from_cmd(const struct venue_cmd *c, book_order_t *o)
{
	memset(o, 0, sizeof *o);
	o->id = venue_id(c->account, c->client_id);
	o->account = c->account;
	o->side = c->side;
	o->type = c->type;
	o->tif = c->tif;
	o->stp = c->stp;
	o->flags = c->flags;
	o->peg = c->peg;
	o->price = c->price;
	o->stop = c->stop;
	o->qty = c->qty;
	o->display = c->display;
	o->oco = c->aux ? venue_id(c->account, c->aux) : 0;
}

/* Tell the session that the book has done its cancel-all number seq.  Lost
 * if the session's mailbox is full: it asks again. */
static void
confirm_cancel_all(const book_iso_t *bi, const struct venue_cmd *c,
    uint64_t seq)
{
	struct venue_report r;
	/* The self-test loses the answer here, as a full mailbox does. */
	if (xtc_inject_has_attachment("l2book.cancel_all.unanswered")) {
		xtc_inject_trigger("l2book.cancel_all.unanswered");
		return;
	}
	memset(&r, 0, sizeof r);
	r.kind = VENUE_RP_CANCEL_ALL_DONE;
	r.symbol = (uint16_t)bi->sym;
	r.seq = seq;
	(void)xtc_send(c->reply, &r, sizeof r);
}

static xtc_tnt_transition_t
book_handler(void *self, xtc_tnt_message_t *msg)
{
	book_iso_t *bi = self;
	struct sym *s = &syms[bi->sym];
	const struct venue_cmd *c = NULL;
	struct flush_arg fa = { bi, NULL };
	book_out_t out = { .ev = bi->ev, .cap = BOOK_EVBUF,
		.flush = flush_events, .arg = &fa };
	book_order_t o;
	uint64_t t0, t1;

	if (msg->tag == VT_TICK) {
		(void)book_expire(bi->b, (int64_t)venue_now_ns(), &out);
		if (out.n) {
			dispatch_events(bi, &out, NULL, venue_now_ns());
			publish_top(bi);
		}
		xtc_tnt_register_timer(100LL * 1000 * 1000, VT_TICK);
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	}
	if (msg->tag < VT_ORDER || msg->tag > VT_UNSUBSCRIBE)
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	fa.c = c = xtc_tnt_payload_as(const struct venue_cmd, msg);
	/* The self-test loses cancel-alls here, as a full mailbox does.  The
	 * session gets a second answer to the one before it instead, which a
	 * slow book can send that late. */
	if (msg->tag == VT_CANCEL_ALL &&
	    xtc_inject_has_attachment("l2book.cancel_all.lost")) {
		confirm_cancel_all(bi, c, c->aux - 1);
		xtc_inject_trigger("l2book.cancel_all.lost");
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	}
	/* A copy of a cancel-all that is done: the session sent it again
	 * while the book was behind.  It has sent no order since (fibers.c,
	 * cancel_all), so there is nothing to cancel, and the walk over the
	 * pool for each copy would put the book further behind. */
	if (msg->tag == VT_CANCEL_ALL && c->account < VENUE_MAX_ACCTS &&
	    bi->cancelled[c->account].seq == c->aux &&
	    xtc_pid_eq(bi->cancelled[c->account].by, c->reply)) {
		confirm_cancel_all(bi, c, c->aux);
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	}
	t0 = venue_now_ns();
	if (c->t_ingress && t0 >= c->t_ingress)
		hist_record(&s->stats.queue, t0 - c->t_ingress);
	if (c->account > 0 && c->account < VENUE_MAX_ACCTS)
		bi->owner[c->account] = c->reply;

	switch (msg->tag) {
	case VT_ORDER:
		order_from_cmd(c, &o);
		book_submit(bi->b, &o, (int64_t)t0, &out);
		break;
	case VT_CANCEL:
		book_cancel(bi->b, venue_id(c->account, c->client_id),
		    c->account, &out);
		break;
	case VT_REDUCE:
		book_reduce(bi->b, venue_id(c->account, c->client_id),
		    c->account, c->qty, &out);
		break;
	case VT_REPLACE:
		book_replace(bi->b, venue_id(c->account, c->client_id),
		    c->account, venue_id(c->account, c->aux), c->price, c->qty,
		    (int64_t)t0, &out);
		break;
	case VT_CANCEL_ALL:
		(void)book_cancel_all(bi->b, c->account, &out);
		break;
	case VT_PHASE:
		book_set_phase(bi->b, (book_phase_t)c->qty, &out);
		break;
	case VT_SUBSCRIBE:
		if (s->nsubs < VENUE_MAX_SUBS) {
			s->subs[s->nsubs++] = c->reply;
			send_snapshot(bi, c->reply);
		}
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	case VT_UNSUBSCRIBE: {
		int i;
		for (i = 0; i < s->nsubs; i++)
			if (xtc_pid_eq(s->subs[i], c->reply)) {
				s->subs[i] = s->subs[--s->nsubs];
				break;
			}
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	}
	}
	t1 = venue_now_ns();
	hist_record(&s->stats.match, t1 - t0);
	xtc_atomic_fetch_add_u64(&s->stats.commands, 1, xtc_mo_seq_cst);
	bi->commands++;
	dispatch_events(bi, &out, c, t1);
	publish_top(bi);
	if (msg->tag == VT_CANCEL_ALL) {
		if (c->account < VENUE_MAX_ACCTS) {
			bi->cancelled[c->account].by = c->reply;
			bi->cancelled[c->account].seq = c->aux;
		}
		confirm_cancel_all(bi, c, c->aux);
	}
	return XTC_TNT_TRANSITION_WAIT_MESSAGE;
}

/* ---- boot ---------------------------------------------------------- */

enum { T_BOOK = 0, T_BOOT = 1 };

typedef struct {
	int x;
} boot_iso_t;

static int g_shards = 1;

static xtc_tnt_transition_t
boot_init_fn(void *self, const void *args, size_t n)
{
	int i;
	(void)self;
	(void)args;
	(void)n;
	for (i = 0; i < nsyms; i++) {
		struct book_init_args a = { i };
		(void)xtc_tnt_spawn_on((uint8_t)syms[i].shard, T_BOOK, &a,
		    sizeof a);
	}
	return XTC_TNT_TRANSITION_WAIT_MESSAGE;
}

static xtc_tnt_transition_t
boot_handler(void *self, xtc_tnt_message_t *msg)
{
	(void)self;
	(void)msg;
	return XTC_TNT_TRANSITION_WAIT_MESSAGE;
}


static int
parse_symbols(const char *list)
{
	const char *p = list;
	nsyms = 0;
	while (*p && nsyms < VENUE_MAX_SYMS) {
		size_t k = strcspn(p, ",");
		if (k > 0 && k < VENUE_SYM_LEN) {
			memcpy(syms[nsyms].name, p, k);
			syms[nsyms].name[k] = '\0';
			/* Symbols go round-robin over the shards, so every
			 * shard gets a book whenever there are at least as many
			 * symbols as shards (a hash left 3 of 8 shards empty for
			 * the default 8 symbols).  A venue with a symbol
			 * universe would place by measured load instead. */
			syms[nsyms].shard = nsyms % g_shards;
			nsyms++;
		}
		p += k;
		if (*p == ',')
			p++;
	}
	return nsyms > 0 ? 0 : -1;
}

/* The fibers (sessions, md, web, flow) run on their own loop thread,
 * beside the shards: venue_fibers.c. */
int venue_fibers_start(const venue_opts_t *opts);
void venue_fibers_join(void);
extern int venue_stopping;

int
venue_main(const venue_opts_t *opts)
{
	static xtc_tnt_type_t types[2];
	xtc_tnt_spec_t spec = XTC_TNT_SPEC_INIT;
	int rc, i;

	g_shards = opts->shards;
	g_ref = opts->ref_price > 0 ? opts->ref_price : 10000;
	if (parse_symbols(opts->symbols) != 0) {
		fprintf(stderr, "l2book: no symbols\n");
		return 2;
	}
	memset(types, 0, sizeof types);
	types[T_BOOK].id = T_BOOK;
	types[T_BOOK].name = "book";
	types[T_BOOK].slot_count = VENUE_MAX_SYMS;
	types[T_BOOK].stride = sizeof(book_iso_t);
	types[T_BOOK].mailbox_capacity = 1u << 16;
	types[T_BOOK].budget_weight = VENUE_MAX_SYMS;
	types[T_BOOK].init_fn = book_init_fn;
	types[T_BOOK].handler_fn = book_handler;
	types[T_BOOT].id = T_BOOT;
	types[T_BOOT].name = "boot";
	types[T_BOOT].slot_count = 1;
	types[T_BOOT].stride = sizeof(boot_iso_t);
	types[T_BOOT].mailbox_capacity = 4;
	types[T_BOOT].budget_weight = 1;
	types[T_BOOT].init_fn = boot_init_fn;
	types[T_BOOT].handler_fn = boot_handler;
	spec.name = "l2book";
	spec.types = types;
	spec.n_types = 2;
	spec.shard_count = g_shards;
	spec.scratch_size = 1u << 16;
	spec.boot_type = T_BOOT;
	/* A matching engine owns its cores: an idle shard busy-polls its
	 * rings for 50 us before it parks, so a burst never pays a wake. */
	spec.spin_ns = opts->spin_ns;

	if (venue_fibers_start(opts) != 0)
		return 1;
	rc = xtc_tnt_run(&spec);	/* blocks until xtc_tnt_stop */
	xtc_atomic_store_i32(&venue_stopping, 1, xtc_mo_seq_cst);
	venue_fibers_join();
	for (i = 0; i < nsyms; i++) {
		free(book_mem[i]);
		book_mem[i] = NULL;
	}
	return rc == 0 ? 0 : 1;
}
