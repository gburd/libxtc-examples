/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/28_inventory/inventory.c: the concurrency control of a small
 * warehouse store, one tool per kind of data: a lock manager for the
 * stock transactions, left-right locks for the read-mostly tables, a
 * lightweight lock for the statistics, and two RCU domains that reclaim
 * independently.
 *
 *   stock     orders are transactions on fibers under an xtc_lockmgr.  An
 *             order takes intent-exclusive on the table and exclusive on
 *             its rows in one all-or-none request (xtc_lock_vec); a
 *             no-wait order that cannot have every row gets none and
 *             retries.  A stock check reads a row shared, upgrades to
 *             exclusive to correct the count (xtc_lock_upgrade, its wait
 *             bounded by the locker's deadline, xtc_lockmgr_id_set_timeout)
 *             and downgrades back (xtc_lock_downgrade) so readers share
 *             the row again.  Two transfers that lock rows in opposite
 *             order deadlock; the store runs the detector itself
 *             (XTC_LOCK_DETECT_NONE, xtc_lockmgr_check_deadlocks), the
 *             younger one is aborted, releases everything
 *             (xtc_lock_release_all) and retries.  A client that dies
 *             holding a row is cleaned up by its supervisor
 *             (xtc_lockmgr_failchk).  xtc_lockmgr_n_held and _n_waiting
 *             show the table at each step.
 *   catalog   prices, read by every order and changed rarely: a
 *             left-right lock made with xtc_alrlock_create, so readers
 *             never wait and the writer's publish yields its fiber while
 *             readers drain.  A price change is an operation the lock
 *             replays on the second copy (xtc_lrlock_apply_op,
 *             xtc_lrlock_publish).  The tax table changes once a day, so
 *             it is made with XTC_LRLOCK_COW in its options: one copy
 *             while idle.
 *   stats     the counters every order bumps, under an xtc_lwlock, the
 *             cheapest lock here; a fiber always releases it before it
 *             parks.  A start-up self-check, off the loop, exercises its
 *             diagnostics (xtc_lwlock_held_by_me, _in_mode, try_acquire)
 *             and its lock-order tracker
 *             (xtc_lwlock_track_*): their held-list is per thread, so on
 *             a loop they would see every fiber's holds at once.
 *   reclaim   the dashboard snapshot is RCU-published in the default
 *             domain and replaced with xtc_rcu_retire_async; the latest
 *             receipt per item lives in a domain of its own
 *             (xtc_rcu_domain_create), replaced with
 *             xtc_rcu_domain_retire_async, and closed at the end of the
 *             day with xtc_rcu_domain_retire and
 *             xtc_rcu_domain_synchronize, which does not wait for a
 *             dashboard reader parked in the default domain.
 *             xtc_rcu_domain_current_epoch shows the receipts epoch move;
 *             xtc_rcu_domain_destroy and xtc_rcu_fini drain what is left
 *             at exit.
 *
 * The phases run one after another on one loop, and each checks its
 * outcome; the output is deterministic.  Exit 0 iff every check holds.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "xtc.h"

#define N_SKU 4
#define MS (1000LL * 1000)
#define T_STATS 1               /* lwlock tranches */
#define T_DASH 2

enum { BOLT, NUT, WASHER, GEAR };
static const char *const sku_name[N_SKU] = { "bolt", "nut", "washer",
	"gear" };
static const int sku_stock0[N_SKU] = { 500, 800, 1000, 40 };

static int failures;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- the data ------------------------------------------------------ */

/* The stock table, and its lock objects: the table, and a row each. */
static xtc_lockmgr_t *g_mgr;
static int g_stock[N_SKU];
static int g_shipped[N_SKU];
static const char g_table[] = "stock";
static const int g_row_id[N_SKU] = { 0, 1, 2, 3 };
/* The no-wait order's refusals so far: the stocktake holds its row until
 * there are two, so the order's tries (and the lock manager's acquire
 * count) are the same on every host, however its timers run. */
static int g_nowait_refused;

/* The catalog (left-right: two copies) and the operation that changes it. */
struct catalog {
	int price[N_SKU];       /* cents */
	int version;            /* bumped by every price change */
};
struct price_op {
	int sku, price;
};
static xtc_lrlock_t *g_catalog;
static xtc_lrlock_t *g_tax;     /* one int: tax in basis points */

/* The statistics page. */
static xtc_lwlock_t g_stats_lock, g_dash_lock;
static struct {
	int orders, units;
	int64_t revenue;
} g_stats;

/* RCU-published data: the dashboard (default domain) and the latest
 * receipt per item (a domain of its own). */
struct dash {
	uint64_t epoch;         /* RCU epoch when taken */
	int orders, units;
	int64_t revenue;
};
struct receipt {
	int order, qty;
	int64_t total;
};
static struct dash *g_dash;
static struct receipt *g_receipt[N_SKU];
static xtc_rcu_domain_t *g_receipts;
static int64_t g_retired, g_freed;   /* records handed to RCU, and freed */

static void
rec_free(void *p)
{
	xtc_free(p);
	(void)xtc_atomic_i64_add(&g_freed, 1);
}

/* ---- catalog and tax: left-right locks ---------------------------- */

static void
catalog_apply(void *data, const void *op, size_t n)
{
	struct catalog *c = data;
	const struct price_op *o = op;

	(void)n;
	c->price[o->sku] = o->price;
	c->version++;
}

static void
lr_copy(void *dst, const void *src, size_t n)
{
	memcpy(dst, src, n);
}

/* An order's price: read both tables without waiting.  The read side
 * never parks, so each fiber's read is over before another runs. */
static int64_t
price_of(int sku, int qty)
{
	const struct catalog *c;
	const int *tax;
	int64_t net;

	while ((c = xtc_lrlock_read_begin(g_catalog)) == NULL)
		xtc_yield();
	net = (int64_t)c->price[sku] * qty;
	xtc_lrlock_read_end(g_catalog);
	while ((tax = xtc_lrlock_read_begin(g_tax)) == NULL)
		xtc_yield();
	net += net * *tax / 10000;
	xtc_lrlock_read_end(g_tax);
	return net;
}

/* Change one price: the writer records the operation, the lock applies
 * it to the copy readers do not see, swaps, and replays it on the other
 * copy once the readers of the old one are gone. */
static void
set_price(int sku, int price)
{
	struct price_op op;

	op.sku = sku;
	op.price = price;
	(void)xtc_lrlock_write_begin(g_catalog);
	xtc_lrlock_apply_op(g_catalog, &op, sizeof op);
	xtc_lrlock_publish(g_catalog);
	xtc_lrlock_write_end(g_catalog);
}

/* ---- stats and the dashboard -------------------------------------- */

static void
stats_add(int units, int64_t revenue)
{
	(void)xtc_lwlock_acquire(&g_stats_lock, XTC_LWLOCK_EXCLUSIVE);
	g_stats.orders++;
	g_stats.units += units;
	g_stats.revenue += revenue;
	xtc_lwlock_release(&g_stats_lock);
}

/* Publish a new dashboard snapshot; the old one is freed by the
 * library's reclaimer once no reader can still see it.  The dashboard
 * lock serializes publishers; it is always taken after the stats lock. */
static void
dash_publish(void)
{
	struct dash *d = xtc_malloc(sizeof *d), *old;

	if (d == NULL) {
		failures++;
		return;
	}
	(void)xtc_lwlock_acquire(&g_stats_lock, XTC_LWLOCK_SHARED);
	(void)xtc_lwlock_acquire(&g_dash_lock, XTC_LWLOCK_EXCLUSIVE);
	/* The epoch the snapshot was taken in, for the dashboard's "as of";
	 * a diagnostic, not proof that a grace period has ended. */
	d->epoch = xtc_rcu_current_epoch();
	d->orders = g_stats.orders;
	d->units = g_stats.units;
	d->revenue = g_stats.revenue;
	old = xtc_atomic_exchange_ptr(&g_dash, d, xtc_mo_acq_rel);
	xtc_lwlock_release(&g_dash_lock);
	xtc_lwlock_release(&g_stats_lock);
	if (old != NULL) {
		(void)xtc_atomic_i64_add(&g_retired, 1);
		if (xtc_rcu_retire_async(old, rec_free) != XTC_OK)
			xtc_rcu_retire(old, rec_free);  /* still ours: defer */
	}
}

/* Replace the latest receipt for an item.  Many orders do this, so the
 * old record goes to the receipts domain's reclaimer without waiting. */
static void
receipt_publish(int sku, int order, int qty, int64_t total)
{
	struct receipt *r = xtc_malloc(sizeof *r), *old;

	if (r == NULL) {
		failures++;
		return;
	}
	r->order = order;
	r->qty = qty;
	r->total = total;
	old = xtc_atomic_exchange_ptr(&g_receipt[sku], r, xtc_mo_acq_rel);
	if (old != NULL) {
		(void)xtc_atomic_i64_add(&g_retired, 1);
		if (xtc_rcu_domain_retire_async(g_receipts, old, rec_free) !=
		    XTC_OK)
			xtc_rcu_domain_retire(g_receipts, old, rec_free);
	}
}

/* ---- orders: lock-manager transactions ---------------------------- */

struct order {
	int id;
	int sku[2], qty[2];
	int64_t timeout_ns;     /* per lock: XTC_FOREVER or XTC_NOWAIT */
	int64_t start_ns;       /* when to start, after the phase begins */
	int rc, tries;
};

/*
 * One order: all its locks in one request, or none of them.  The
 * releases go first in a vector when there are any; an order has none,
 * so the three GETs are atomic: a GET that cannot be granted undoes the
 * ones before it and the call returns with nothing held.
 */
static int
order_lock(xtc_locker_t l, const struct order *o)
{
	xtc_lock_req_t req[3];
	int i, done = -1, rc;

	memset(req, 0, sizeof req);
	req[0].op = XTC_LOCK_OP_GET;
	req[0].mode = XTC_LOCK_IX;
	req[0].obj = g_table;
	req[0].obj_size = sizeof g_table;
	req[0].timeout_ns = o->timeout_ns;
	for (i = 0; i < 2; i++) {
		req[i + 1].op = XTC_LOCK_OP_GET;
		req[i + 1].mode = XTC_LOCK_X;
		req[i + 1].obj = &g_row_id[o->sku[i]];
		req[i + 1].obj_size = sizeof g_row_id[0];
		req[i + 1].timeout_ns = o->timeout_ns;
	}
	rc = xtc_lock_vec(g_mgr, l, req, 3, &done);
	check(rc == XTC_OK ? done == 3 : done == 0,
	    "an order holds all of its locks or none");
	return rc;
}

static void
order_proc(void *arg)
{
	struct order *o = arg;
	xtc_locker_t l;
	int64_t total = 0, t;
	int i;

	(void)xtc_proc_sleep(o->start_ns);
	if ((o->rc = xtc_lockmgr_id(g_mgr, &l)) != XTC_OK)
		return;
	for (;;) {
		o->tries++;
		if ((o->rc = order_lock(l, o)) != XTC_E_AGAIN)
			break;
		g_nowait_refused++;
		(void)xtc_proc_sleep(5 * MS);      /* busy: back off, retry */
	}
	if (o->rc == XTC_OK) {
		for (i = 0; i < 2; i++) {
			g_stock[o->sku[i]] -= o->qty[i];
			g_shipped[o->sku[i]] += o->qty[i];
			t = price_of(o->sku[i], o->qty[i]);
			receipt_publish(o->sku[i], o->id, o->qty[i], t);
			total += t;
		}
		stats_add(o->qty[0] + o->qty[1], total);
	}
	(void)xtc_lock_release_all(g_mgr, l);
	(void)xtc_lockmgr_id_free(g_mgr, l);
}

/* A stocktake: counts one row under an exclusive lock until the no-wait
 * order has been turned away twice. */
static void
stocktake_proc(void *arg)
{
	int sku = (int)(intptr_t)arg;
	xtc_locker_t l;

	if (xtc_lockmgr_id(g_mgr, &l) != XTC_OK)
		return;
	if (xtc_lock_get(g_mgr, l, &g_row_id[sku], sizeof g_row_id[0],
	    XTC_LOCK_X, XTC_FOREVER) == XTC_OK)
		while (g_nowait_refused < 2)
			(void)xtc_proc_sleep(1 * MS);
	(void)xtc_lockmgr_id_free(g_mgr, l);    /* releases its locks */
}

static int
run_loop(xtc_loop_t *loop)
{
	int rc = xtc_loop_run(loop);

	if (rc != XTC_OK) {
		printf("loop failed: %s\n", xtc_strerror(rc));
		failures++;
	}
	return rc;
}

/* Phase 1: orders, one of them no-wait against a stocktake. */
static void
phase_orders(xtc_loop_t *loop)
{
	static struct order o[5] = {
		{ 1, { BOLT, NUT }, { 40, 40 }, XTC_FOREVER, 0, 0, 0 },
		{ 2, { WASHER, NUT }, { 100, 20 }, XTC_FOREVER, 1 * MS, 0, 0 },
		{ 3, { BOLT, GEAR }, { 10, 2 }, XTC_FOREVER, 2 * MS, 0, 0 },
		{ 4, { NUT, WASHER }, { 60, 60 }, XTC_NOWAIT, 4 * MS, 0, 0 },
		{ 5, { GEAR, BOLT }, { 1, 5 }, XTC_FOREVER, 3 * MS, 0, 0 },
	};
	int i, ok = 1;

	(void)xtc_proc_spawn(loop, stocktake_proc, (void *)(intptr_t)WASHER,
	    NULL, NULL);
	for (i = 0; i < 5; i++)
		(void)xtc_proc_spawn(loop, order_proc, &o[i], NULL, NULL);
	if (run_loop(loop) != XTC_OK)
		return;
	for (i = 0; i < 5; i++)
		ok &= o[i].rc == XTC_OK;
	printf("orders: %d committed; the no-wait order for a row under "
	    "stocktake took %d tries and held nothing in between\n",
	    ok ? 5 : 0, o[3].tries);
	check(ok && o[3].tries > 1, "every order committed, one after retrying");
	check(xtc_lockmgr_n_held(g_mgr) == 0, "no lock is left held");
}

/*
 * Phase 2: a stock check.  The checker reads the gear row shared, finds
 * the count wrong, upgrades to exclusive to correct it, and downgrades
 * back to shared so readers can share the row again while it finishes.
 * A reader holds the row shared when the upgrade is asked for, so the
 * upgrade waits; the checker's locker deadline bounds that wait, and the
 * first attempt, made while the reader still holds the row, times out.
 */
static int g_reader_done;

static void
reader_proc(void *arg)
{
	xtc_locker_t l;

	(void)arg;
	if (xtc_lockmgr_id(g_mgr, &l) != XTC_OK)
		return;
	if (xtc_lock_get(g_mgr, l, &g_row_id[GEAR], sizeof g_row_id[0],
	    XTC_LOCK_S, XTC_FOREVER) == XTC_OK)
		(void)xtc_proc_sleep(30 * MS);
	(void)xtc_lockmgr_id_free(g_mgr, l);
	g_reader_done = 1;
}

static void
checker_proc(void *arg)
{
	xtc_locker_t l;
	const void *gear = &g_row_id[GEAR];
	int first, rc, held_shared = 0;

	(void)arg;
	(void)xtc_proc_sleep(MS);              /* the reader is in first */
	if (xtc_lockmgr_id(g_mgr, &l) != XTC_OK ||
	    xtc_lock_get(g_mgr, l, gear, sizeof g_row_id[0], XTC_LOCK_S,
	    XTC_FOREVER) != XTC_OK) {
		failures++;
		return;
	}
	/* The upgrade has no timeout argument: bound it with a deadline. */
	(void)xtc_lockmgr_id_set_timeout(g_mgr, l, 5 * MS);
	first = xtc_lock_upgrade(g_mgr, l, gear, sizeof g_row_id[0], XTC_LOCK_X);
	(void)xtc_lockmgr_id_set_timeout(g_mgr, l, XTC_FOREVER);
	while (!g_reader_done)
		(void)xtc_proc_sleep(2 * MS);
	rc = xtc_lock_upgrade(g_mgr, l, gear, sizeof g_row_id[0], XTC_LOCK_X);
	if (rc == XTC_OK)
		g_stock[GEAR] = sku_stock0[GEAR] - g_shipped[GEAR];
	if (rc == XTC_OK &&
	    xtc_lock_downgrade(g_mgr, l, gear, sizeof g_row_id[0], XTC_LOCK_S) ==
	    XTC_OK)
		held_shared = xtc_lockmgr_n_held(g_mgr) == 1;
	printf("stock check: upgrade while a reader shares the row: %s; "
	    "after it left: %s; downgraded to shared: %s\n",
	    xtc_err_is_timeout(first) ? "timed out at the deadline" :
	    "UNEXPECTED",
	    rc == XTC_OK ? "granted" : xtc_strerror(rc),
	    held_shared ? "yes" : "no");
	check(xtc_err_is_timeout(first) && rc == XTC_OK && held_shared,
	    "the upgrade waited, was granted, and downgraded");
	(void)xtc_lockmgr_id_free(g_mgr, l);
}

/*
 * Phase 3: two transfers that take the same two rows in opposite order.
 * Each holds its first row and waits for the other's; nothing breaks
 * the cycle by itself, because the store runs the detector (DETECT_NONE).
 * A watchdog proc calls xtc_lockmgr_check_deadlocks once both wait; the
 * younger locker (XTC_LOCK_VICTIM_YOUNGEST) is aborted with
 * XTC_E_DEADLK, releases what it holds, and retries after the other.
 */
struct transfer {
	int from, to, qty;
	int rc, aborts;
};

static void
transfer_proc(void *arg)
{
	struct transfer *t = arg;
	xtc_locker_t l;

	if (xtc_lockmgr_id(g_mgr, &l) != XTC_OK)
		return;
	for (;;) {
		t->rc = xtc_lock_get(g_mgr, l, &g_row_id[t->from],
		    sizeof g_row_id[0], XTC_LOCK_X, XTC_FOREVER);
		if (t->rc == XTC_OK) {
			(void)xtc_proc_sleep(2 * MS);   /* both hold one row */
			t->rc = xtc_lock_get(g_mgr, l, &g_row_id[t->to],
			    sizeof g_row_id[0], XTC_LOCK_X, XTC_FOREVER);
		}
		if (t->rc != XTC_E_DEADLK)
			break;
		t->aborts++;
		(void)xtc_lock_release_all(g_mgr, l);
		(void)xtc_proc_sleep(5 * MS);
	}
	if (t->rc == XTC_OK) {
		g_stock[t->from] -= t->qty;
		g_stock[t->to] += t->qty;
	}
	(void)xtc_lockmgr_id_free(g_mgr, l);
}

static void
watchdog_proc(void *arg)
{
	int *n_aborted = arg;

	while (xtc_lockmgr_n_waiting(g_mgr) < 2)
		(void)xtc_proc_sleep(MS);
	(void)xtc_lockmgr_check_deadlocks(g_mgr, n_aborted);
}

static void
phase_deadlock(xtc_loop_t *loop)
{
	static struct transfer t[2] = { { BOLT, NUT, 7, 0, 0 },
		{ NUT, BOLT, 3, 0, 0 } };
	int before = g_stock[BOLT] + g_stock[NUT], n_aborted = 0;

	(void)xtc_proc_spawn(loop, transfer_proc, &t[0], NULL, NULL);
	(void)xtc_proc_spawn(loop, transfer_proc, &t[1], NULL, NULL);
	(void)xtc_proc_spawn(loop, watchdog_proc, &n_aborted, NULL, NULL);
	if (run_loop(loop) != XTC_OK)
		return;
	printf("deadlock: two transfers in opposite order; the detector "
	    "aborted %d, the younger, which retried; both committed: %s\n",
	    n_aborted, t[0].rc == XTC_OK && t[1].rc == XTC_OK ? "yes" : "no");
	check(n_aborted == 1 && t[0].aborts == 0 && t[1].aborts == 1 &&
	    t[0].rc == XTC_OK && t[1].rc == XTC_OK,
	    "exactly the younger transfer was aborted, and both committed");
	check(g_stock[BOLT] + g_stock[NUT] == before,
	    "a transfer moves stock, it does not make or lose any");
}

/*
 * Phase 4: a client dies holding a row.  Its supervisor watches it,
 * and on the DOWN marks its locker failed (xtc_lockmgr_failchk), which
 * releases every lock it held, so the next order gets the row.
 */
static xtc_locker_t g_dead_locker;

static void
client_proc(void *arg)
{
	(void)arg;
	if (xtc_lockmgr_id(g_mgr, &g_dead_locker) != XTC_OK ||
	    xtc_lock_get(g_mgr, g_dead_locker, &g_row_id[WASHER],
	    sizeof g_row_id[0], XTC_LOCK_X, XTC_FOREVER) != XTC_OK)
		return;
	(void)xtc_exit_self(1);                 /* dies with the row held */
}

struct sup {
	xtc_loop_t *loop;
	int ok;
};

static void
supervisor_proc(void *arg)
{
	struct sup *sv = arg;
	xtc_locker_t l;
	uint64_t ref;
	size_t n;
	void *m;
	int held, rc;

	if (xtc_proc_spawn_monitor(sv->loop, client_proc, NULL, NULL, NULL,
	    &ref) != XTC_OK || xtc_recv(&m, &n, 1000 * MS) != XTC_OK)
		return;
	xtc_free(m);
	held = xtc_lockmgr_n_held(g_mgr);
	(void)xtc_lockmgr_failchk(g_mgr, g_dead_locker);
	(void)xtc_lockmgr_id_free(g_mgr, g_dead_locker);
	if (xtc_lockmgr_id(g_mgr, &l) != XTC_OK)
		return;
	rc = xtc_lock_get(g_mgr, l, &g_row_id[WASHER], sizeof g_row_id[0],
	    XTC_LOCK_X, XTC_NOWAIT);
	sv->ok = held == 1 && rc == XTC_OK;
	printf("failed client: died holding %d lock; after failchk the next "
	    "locker got the row at once: %s\n", held, rc == XTC_OK ? "yes" :
	    "no");
	(void)xtc_lockmgr_id_free(g_mgr, l);
}

/* ---- stats self-check, off the loop ---------------------------------- */

static long g_inversions;

static void
on_inversion(uint16_t held, uint16_t acquired, void *user)
{
	(void)user;
	printf("  lock order: tranche %u was held when tranche %u was taken, "
	    "the reverse of an order seen before\n", held, acquired);
	g_inversions++;
}

/*
 * The statistics lock's diagnostics, on the main thread before the loop
 * starts.  The held-list behind xtc_lwlock_held_by_me and the order
 * tracker is per thread, so they mean "this thread", which on a loop is
 * every fiber of the loop at once; they are used here, where one thread
 * is one caller, and not inside the order fibers.
 */
static void
stats_selfcheck(void)
{
	int shared_ok, other_ok, try_rc;

	xtc_lwlock_track_reset();
	xtc_lwlock_track_set_handler(on_inversion, NULL);
	xtc_lwlock_track_enable(1);

	/* The documented order: stats, then dashboard (dash_publish). */
	(void)xtc_lwlock_acquire(&g_stats_lock, XTC_LWLOCK_SHARED);
	(void)xtc_lwlock_acquire(&g_dash_lock, XTC_LWLOCK_EXCLUSIVE);
	shared_ok = xtc_lwlock_held_by_me_in_mode(&g_stats_lock,
	    XTC_LWLOCK_SHARED) && !xtc_lwlock_held_by_me_in_mode(&g_stats_lock,
	    XTC_LWLOCK_EXCLUSIVE);
	/* A writer cannot get in while a reader holds the lock. */
	try_rc = xtc_lwlock_try_acquire(&g_stats_lock, XTC_LWLOCK_EXCLUSIVE);
	xtc_lwlock_release(&g_dash_lock);
	xtc_lwlock_release(&g_stats_lock);
	other_ok = !xtc_lwlock_held_by_me(&g_stats_lock) &&
	    !xtc_lwlock_held_by_me(&g_dash_lock);

	/* A careless path that takes them the other way round. */
	(void)xtc_lwlock_acquire(&g_dash_lock, XTC_LWLOCK_SHARED);
	if (xtc_lwlock_try_acquire(&g_stats_lock, XTC_LWLOCK_SHARED) == XTC_OK)
		xtc_lwlock_release(&g_stats_lock);
	xtc_lwlock_release(&g_dash_lock);

	printf("stats lock: held in shared mode: %s; exclusive try while "
	    "shared: %s; released: %s; order inversions found: %ld\n",
	    shared_ok ? "yes" : "no", try_rc == XTC_E_AGAIN ? "refused" :
	    "GRANTED", other_ok ? "yes" : "no", xtc_lwlock_track_violations());
	check(shared_ok && try_rc == XTC_E_AGAIN && other_ok,
	    "the stats lock's diagnostics agree with what this thread holds");
	check(xtc_lwlock_track_violations() == 1 && g_inversions == 1,
	    "the tracker caught the one reversed order");
	xtc_lwlock_track_enable(0);
	xtc_lwlock_track_set_handler(NULL, NULL);
	xtc_lwlock_track_reset();
}

/* ---- phase 5: the price change, and the end of the day ---------------- */

/*
 * A dashboard reader holds a read side in the default domain across a
 * park, as a long report would.  Closing the receipts domain needs a
 * grace period of its own only, so it does not wait for that reader.
 */
static int g_reader_in, g_reader_out;

static void
dash_reader_proc(void *arg)
{
	struct dash *d;

	(void)arg;
	xtc_rcu_read_lock();
	d = xtc_atomic_load_ptr(&g_dash, xtc_mo_acquire);
	g_reader_in = 1;
	(void)xtc_proc_sleep(40 * MS);          /* a long report */
	check(d != NULL && d->orders == g_stats.orders &&
	    d->epoch <= xtc_rcu_current_epoch(),
	    "the dashboard reader's snapshot stayed valid");
	xtc_rcu_read_unlock();
	g_reader_out = 1;
}

static void
close_day_proc(void *arg)
{
	uint64_t e0;
	int i, early;

	(void)arg;
	while (!g_reader_in)
		(void)xtc_proc_sleep(MS);
	/* A price change while the reader runs: readers never wait. */
	set_price(GEAR, 1150);
	/* Close the day: retire every receipt into its own domain and wait
	 * for that domain's grace period only. */
	e0 = xtc_rcu_domain_current_epoch(g_receipts);
	for (i = 0; i < N_SKU; i++) {
		struct receipt *r = xtc_atomic_exchange_ptr(&g_receipt[i], NULL,
		    xtc_mo_acq_rel);
		if (r != NULL) {
			(void)xtc_atomic_i64_add(&g_retired, 1);
			xtc_rcu_domain_retire(g_receipts, r, rec_free);
		}
	}
	/* A read of its own ends first. */
	xtc_rcu_domain_read_lock(g_receipts);
	xtc_rcu_domain_read_unlock(g_receipts);
	xtc_rcu_domain_synchronize(g_receipts);
	early = !g_reader_out;
	printf("close of day: receipts reclaimed while the dashboard reader "
	    "was still in its report: %s (receipts epoch advanced: %s)\n",
	    early ? "yes" : "no",
	    xtc_rcu_domain_current_epoch(g_receipts) > e0 ? "yes" : "no");
	check(early, "the receipts domain did not wait for a dashboard reader");
}

/* ---- setup, report, main ------------------------------------------- */

static int
setup(void)
{
	xtc_lockmgr_opts_t lo = XTC_LOCKMGR_OPTS_INIT;
	xtc_lrlock_opts_t co = XTC_LRLOCK_OPTS_INIT;
	xtc_lrlock_opts_t to = XTC_LRLOCK_OPTS_INIT;
	struct catalog *c;
	int *tax, k, rc;

	lo.detect_mode = XTC_LOCK_DETECT_NONE;   /* the store drives it */
	lo.victim = XTC_LOCK_VICTIM_YOUNGEST;
	co.name = "catalog";
	co.data_size = sizeof(struct catalog);
	co.apply_fn = catalog_apply;
	co.sync_fn = lr_copy;
	if ((rc = xtc_lockmgr_create(&lo, &g_mgr)) != XTC_OK ||
	    (rc = xtc_alrlock_create(&co, &g_catalog)) != XTC_OK)
		return rc;
	to.name = "tax";
	to.data_size = sizeof(int);
	to.sync_fn = lr_copy;
	to.flags = XTC_LRLOCK_COW;               /* one copy while idle */
	if ((rc = xtc_alrlock_create(&to, &g_tax)) != XTC_OK)
		return rc;
	/* Both copies of the catalog start equal: write one, full-sync. */
	c = xtc_lrlock_write_begin(g_catalog);
	for (k = 0; k < N_SKU; k++)
		c->price[k] = k == GEAR ? 1200 : 25 - 5 * k;
	c->version = 1;
	xtc_lrlock_publish_full_sync(g_catalog);
	xtc_lrlock_write_end(g_catalog);
	tax = xtc_lrlock_write_begin(g_tax);
	*tax = 825;                               /* 8.25% */
	xtc_lrlock_publish_full_sync(g_tax);
	xtc_lrlock_write_end(g_tax);
	if ((rc = xtc_lwlock_init(&g_stats_lock, T_STATS)) != XTC_OK ||
	    (rc = xtc_lwlock_init(&g_dash_lock, T_DASH)) != XTC_OK ||
	    (rc = xtc_rcu_domain_create(&g_receipts)) != XTC_OK)
		return rc;
	memcpy(g_stock, sku_stock0, sizeof g_stock);
	return XTC_OK;
}

static void
teardown(void)
{
	struct dash *d = xtc_atomic_exchange_ptr(&g_dash, NULL, xtc_mo_acq_rel);
	int64_t retired;

	if (d != NULL) {
		(void)xtc_atomic_i64_add(&g_retired, 1);
		xtc_rcu_retire(d, rec_free);
	}
	xtc_rcu_synchronize();
	/* Destroying the receipts domain drains what it still holds;
	 * xtc_rcu_fini then runs whatever the reclaimer has pending. */
	check(xtc_rcu_domain_destroy(g_receipts) == XTC_OK,
	    "the receipts domain closed");
	xtc_rcu_fini();
	retired = xtc_atomic_i64_load(&g_retired);
	printf("reclaim: %lld records retired, %lld freed\n",
	    (long long)retired, (long long)xtc_atomic_i64_load(&g_freed));
	check(xtc_atomic_i64_load(&g_freed) == retired,
	    "every retired record was freed");
	xtc_lwlock_destroy(&g_dash_lock);
	xtc_lwlock_destroy(&g_stats_lock);
	xtc_lrlock_destroy(g_tax);
	xtc_lrlock_destroy(g_catalog);
	xtc_lockmgr_destroy(g_mgr);
}

static void
report(void)
{
	const struct catalog *c;
	xtc_lockmgr_stat_t st = XTC_LOCKMGR_STAT_INIT;
	int k, units = 0;

	for (k = 0; k < N_SKU; k++) {
		printf("  %-7s on hand %4d, shipped %3d\n", sku_name[k],
		    g_stock[k], g_shipped[k]);
		units += g_shipped[k];
	}
	c = xtc_lrlock_read_begin(g_catalog);
	printf("catalog: version %d, gear now %d cents\n",
	    c != NULL ? c->version : -1, c != NULL ? c->price[GEAR] : -1);
	check(c != NULL && c->version == 2 && c->price[GEAR] == 1150,
	    "the price change was published");
	if (c != NULL)
		xtc_lrlock_read_end(g_catalog);
	printf("stats: %d orders, %d units, revenue %lld cents\n",
	    g_stats.orders, g_stats.units, (long long)g_stats.revenue);
	check(g_stats.units == units, "the stats match what shipped");
	(void)xtc_lockmgr_stat(g_mgr, &st);
	printf("lock manager: %llu acquires, %llu deadlock victims, %llu "
	    "timed-out waits, %d held now\n",
	    (unsigned long long)st.n_acquires,
	    (unsigned long long)st.n_deadlocks_found,
	    (unsigned long long)st.n_timeouts, xtc_lockmgr_n_held(g_mgr));
}

int
main(int argc, char **argv)
{
	struct sup sv = { NULL, 0 };
	xtc_loop_t *loop;
	int rc;

	if (argc > 1) {
		printf("usage: %s\n"
		    "Runs a small warehouse store's transactions under a lock "
		    "manager (all-or-none orders, an upgrade with a deadline, a "
		    "deadlock and its victim, a failed client), with left-right "
		    "catalog reads, a lightweight stats lock, and two RCU "
		    "domains.  Exit 0 iff every check holds.\n", argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	if ((rc = setup()) != XTC_OK || (rc = xtc_loop_create(&loop)) != XTC_OK) {
		printf("setup failed: %s\n", xtc_strerror(rc));
		return 1;
	}
	stats_selfcheck();
	phase_orders(loop);
	dash_publish();
	(void)xtc_proc_spawn(loop, reader_proc, NULL, NULL, NULL);
	(void)xtc_proc_spawn(loop, checker_proc, NULL, NULL, NULL);
	(void)run_loop(loop);
	phase_deadlock(loop);
	sv.loop = loop;
	(void)xtc_proc_spawn(loop, supervisor_proc, &sv, NULL, NULL);
	(void)run_loop(loop);
	check(sv.ok, "failchk released the dead client's lock");
	dash_publish();
	(void)xtc_proc_spawn(loop, dash_reader_proc, NULL, NULL, NULL);
	(void)xtc_proc_spawn(loop, close_day_proc, NULL, NULL, NULL);
	(void)run_loop(loop);
	report();
	xtc_loop_destroy(loop);
	teardown();
	if (failures != 0) {
		printf("FAIL: %d check(s) failed\n", failures);
		return 1;
	}
	printf("OK\n");
	return 0;
}
