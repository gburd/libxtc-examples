/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/21_logship/logship.c -- a log shipper built from the six
 * xtc_chan kinds, one per hop, each chosen for the shape of that hop.
 *
 * Three request handlers write log records.  A shipper forwards them to a
 * collector (the "sink", standing in for a remote log service that takes
 * records only as fast as it can index them).  ERROR records also raise
 * an alert, which an on-call pager and a dashboard both receive.  When an
 * error first appears, the shipper turns on DEBUG logging for a while, so
 * the records around an incident carry more detail.
 *
 * The request handlers are coroutines: a handler waits in the middle of
 * its work (for a buffer, then for room in the queue), so it parks in a
 * channel call and carries on from there.  Every other stage is a plain
 * xtc_task (a step function that returns DONE, RESCHED, or PENDING): it
 * registers its waker on the channel it waits for and returns PENDING
 * until a send wakes it.  Neither has a mailbox, so the stages talk
 * through channels.
 *
 *   hop                         kind       why this kind
 *   handlers -> shipper         mpsc       many writers, one reader, FIFO,
 *                                          and the reader parks on its waker
 *   free record buffers         mpmc       many takers (the handlers) and a
 *                                          giver (the sink): a buffer pool
 *   current log level           watch      readers want the latest value,
 *                                          never the history of changes
 *   alerts -> pager, dashboard  broadcast  every subscriber sees every
 *                                          alert; a slow one is told what
 *                                          it missed instead of stalling
 *                                          the shipper
 *   shipper -> sink             demand     the sink grants credit and the
 *                                          shipper sends only against it,
 *                                          so a slow sink slows the
 *                                          shipper, not the heap
 *   sink -> reporter            oneshot    exactly one final report
 *
 * Everything runs on one loop, so the run is deterministic and the
 * output is the same every time (expected.txt).  Every channel is safe
 * to use across threads too: the same stages work when the handlers run
 * on other loops of an xtc_exec.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>

#define N_HANDLERS   3
#define N_REQUESTS   40      /* per handler */
#define POOL_RECS    14      /* record buffers in the free list */
#define QUEUE_CAP    8       /* handlers -> shipper */
#define WIRE_CAP     8       /* shipper -> sink */
#define WIRE_WINDOW  6       /* the sink's credit window, <= WIRE_CAP */
#define SINK_BATCH   4       /* records per simulated network write */
#define ALERT_CAP    8       /* broadcast ring: alerts kept for laggards */
#define MAX_ALERTS   32
#define DEBUG_SPAN   24      /* records shipped at DEBUG after an error */
#define DASH_PERIOD_NS (1000LL * 1000 * 1000)         /* 1 s */
#define WATCHDOG_NS    (10LL * 1000 * 1000 * 1000)    /* 10 s */

enum level { L_DEBUG, L_INFO, L_WARN, L_ERROR, N_LEVEL };

static const char *const level_name[N_LEVEL] = { "debug", "info", "warn",
	"error" };

struct record {
	int  handler;
	int  seq;          /* per handler, in the order it was written */
	int  level;
	char text[40];
};

/* An alert outlives its record: the record goes back to the pool when the
 * sink has indexed it, so the broadcast carries a copy with its own
 * lifetime. */
struct alert {
	int  handler;
	int  seq;
	char text[40];
};

struct handler {
	int            id;
	int            next;   /* next record to write, 0 .. per_handler */
	struct record *rec;    /* taken from the pool, not yet queued */
};

struct report {
	long at_sink[N_LEVEL];
	long out_of_order;
};

static xtc_chan_mpsc_t      *queue;
static xtc_chan_mpmc_t      *freelist;
static xtc_chan_watch_t     *level_ch;
static xtc_chan_broadcast_t *alerts_ch;
static xtc_chan_demand_t    *wire;
static xtc_chan_oneshot_t   *report_ch;

static xtc_chan_broadcast_recv_t *pager_sub, *dash_sub;
static xtc_waker_t pager_waker;
static xtc_waker_t dash_waker;
static int         dash_armed;
static xtc_timer_t *watchdog;
static xtc_loop_t  *loop;

static struct record  pool_recs[POOL_RECS];
static struct alert   alert_log[MAX_ALERTS];
static struct handler handlers[N_HANDLERS];
static struct report  report;
static int            live_handlers = N_HANDLERS;
static int            done;      /* the reporter has the final report */
static int            failed;

/* Counters each stage keeps; main prints and checks them. */
static long produced[N_LEVEL], filtered[N_LEVEL];
static long queue_full, pool_empty, demand_waits, n_alerts;
static long pages, pager_lagged, dash_seen, dash_missed;
static size_t queue_peak;
static int  last_seq[N_HANDLERS];

static void
fail(const char *what, int rc)
{
	fprintf(stderr, "logship: %s: %s\n", what, xtc_strerror(rc));
	failed = 1;
}

/* The level of handler h's record i: a DEBUG and an INFO line per request,
 * a WARN every seventh request, and on handler 1 an upstream outage (ten
 * failed requests in a row) and, later, one more failure. */
static int
record_level(int h, int i)
{
	int req = i / 2;

	if (i % 2 == 0)
		return L_DEBUG;
	if (h == 1 && ((req >= 11 && req <= 20) || req == 33))
		return L_ERROR;
	if (req % 7 == 6)
		return L_WARN;
	return L_INFO;
}

static void
record_text(struct record *r)
{
	static const char *const what[N_LEVEL] = { "parsed request",
		"served request", "slow upstream", "upstream 503" };

	snprintf(r->text, sizeof r->text, "h%d req %d: %s", r->handler,
	    r->seq / 2, what[r->level]);
}

/*
 * A request handler, a coroutine.  It writes its records in order,
 * dropping those below the current level at the source (the cheapest
 * place to drop a log line is before it is formatted).  A record needs a
 * buffer from the pool and a slot in the queue.  The handler tries each
 * without waiting first, to count how often the pool or the queue
 * pushed back, and when one is exhausted it parks in the channel until
 * a buffer comes back or the shipper makes room.
 */
static intptr_t
handler_run(void *u)
{
	struct handler *h = u;
	void *v;
	int lvl, rc;

	while (h->next < 2 * N_REQUESTS) {
		lvl = record_level(h->id, h->next);
		if (xtc_chan_watch_recv(level_ch, &v) == XTC_OK &&
		    lvl < (int)(intptr_t)v) {
			produced[lvl]++;
			filtered[lvl]++;
			h->next++;
			continue;
		}
		rc = xtc_chan_mpmc_try_recv(freelist, &v);
		if (rc == XTC_E_AGAIN) {
			pool_empty++;
			rc = xtc_chan_mpmc_recv(freelist, XTC_FOREVER, &v);
		}
		if (rc != XTC_OK) {
			fail("take a record buffer", rc);
			return 0;
		}
		h->rec = v;
		h->rec->handler = h->id;
		h->rec->seq = h->next;
		h->rec->level = lvl;
		record_text(h->rec);
		rc = xtc_chan_mpsc_try_send(queue, h->rec);
		if (rc == XTC_E_AGAIN) {
			queue_full++;
			rc = xtc_chan_mpsc_send(queue, h->rec, XTC_FOREVER);
		}
		if (rc != XTC_OK) {
			fail("queue a record", rc);
			return 0;
		}
		produced[lvl]++;
		h->rec = NULL;
		h->next++;
		/* One request's two lines, then let the other handlers run. */
		if (h->next % 2 == 0)
			xtc_yield();
	}
	/* The last handler out closes the queue; the shipper drains what is
	 * left and then sees the close. */
	if (--live_handlers == 0 &&
	    (rc = xtc_chan_mpsc_shutdown(queue)) != XTC_OK)
		fail("close the queue", rc);
	return 0;
}

/* Raise an alert for an ERROR record: copy it and fan it out.  The send
 * fires the pager's waker; the dashboard polls instead. */
static void
raise_alert(const struct record *r)
{
	struct alert *a;
	int rc;

	if (n_alerts == MAX_ALERTS)
		return;
	a = &alert_log[n_alerts++];
	a->handler = r->handler;
	a->seq = r->seq;
	memcpy(a->text, r->text, sizeof a->text);
	if ((rc = xtc_chan_broadcast_send(alerts_ch, a)) != XTC_OK)
		fail("broadcast an alert", rc);
}

/*
 * The shipper.  It holds at most one record that the sink has not given
 * credit for yet.  One waker covers both of its waits: a record arriving
 * in the queue, and the sink granting credit.  Either one re-runs this
 * step, which simply tries again.
 */
static int
shipper_step(xtc_task_t *self, void *u)
{
	static struct record *held;
	static int armed, debug_left;
	static xtc_waker_t w;
	struct record *r;
	size_t depth;
	void *v;
	int rc;

	(void)u;
	if (!armed) {
		if ((rc = xtc_task_waker(self, &w)) != XTC_OK ||
		    (rc = xtc_chan_mpsc_set_waker(queue, &w)) != XTC_OK ||
		    (rc = xtc_chan_demand_set_producer_waker(wire, &w)) !=
		    XTC_OK) {
			fail("arm the shipper's waker", rc);
			return XTC_TASK_DONE;
		}
		armed = 1;
	}
	for (;;) {
		if (held == NULL) {
			depth = xtc_chan_mpsc_len(queue);
			if (depth > queue_peak)
				queue_peak = depth;
			rc = xtc_chan_mpsc_try_recv(queue, &v);
			if (rc == XTC_E_AGAIN)
				return XTC_TASK_PENDING;
			if (rc == XTC_E_INVAL) {
				/* Closed and drained: pass the close on. */
				if ((rc = xtc_chan_demand_shutdown(wire)) !=
				    XTC_OK)
					fail("close the wire", rc);
				return XTC_TASK_DONE;
			}
			r = held = v;
			if (r->level == L_ERROR) {
				raise_alert(r);
				/* Latest value wins: a handler reading the level
				 * between two changes never sees the first. */
				if (debug_left == 0)
					(void)xtc_chan_watch_send(level_ch,
					    (void *)(intptr_t)L_DEBUG);
				debug_left = DEBUG_SPAN;
			} else if (debug_left > 0 && --debug_left == 0) {
				(void)xtc_chan_watch_send(level_ch,
				    (void *)(intptr_t)L_INFO);
			}
		}
		rc = xtc_chan_demand_send(wire, held);
		if (rc == XTC_E_AGAIN) {
			demand_waits++;
			return XTC_TASK_PENDING;
		}
		if (rc != XTC_OK) {
			fail("ship a record", rc);
			return XTC_TASK_DONE;
		}
		held = NULL;
	}
}

/*
 * The sink.  It keeps WIRE_WINDOW records of credit outstanding, topping
 * the window up only when half of it is used, so credit goes out in
 * batches rather than one grant per record.  Indexing a batch of records
 * is a network write, so it yields after each batch.  When the wire is
 * closed and drained it hands its report over exactly once.
 */
static int
sink_step(xtc_task_t *self, void *u)
{
	static int armed;
	static xtc_waker_t w;
	struct record *r;
	size_t used;
	void *v;
	int n = 0, rc;

	(void)u;
	if (!armed) {
		if ((rc = xtc_task_waker(self, &w)) != XTC_OK ||
		    (rc = xtc_chan_demand_set_consumer_waker(wire, &w)) !=
		    XTC_OK) {
			fail("arm the sink's waker", rc);
			return XTC_TASK_DONE;
		}
		armed = 1;
	}
	for (;;) {
		used = xtc_chan_demand_len(wire) +
		    xtc_chan_demand_outstanding(wire);
		if (WIRE_WINDOW - used >= WIRE_WINDOW / 2) {
			rc = xtc_chan_demand_ask(wire, WIRE_WINDOW - used);
			/* INVAL: the shipper closed the wire; drain it. */
			if (rc != XTC_OK && rc != XTC_E_INVAL) {
				fail("grant credit", rc);
				return XTC_TASK_DONE;
			}
		}
		rc = xtc_chan_demand_try_recv(wire, &v);
		if (rc == XTC_E_AGAIN)
			return XTC_TASK_PENDING;
		if (rc == XTC_E_INVAL) {
			if ((rc = xtc_chan_oneshot_send(report_ch, &report)) !=
			    XTC_OK)
				fail("send the report", rc);
			return XTC_TASK_DONE;
		}
		r = v;
		report.at_sink[r->level]++;
		if (r->seq <= last_seq[r->handler])
			report.out_of_order++;
		last_seq[r->handler] = r->seq;
		if ((rc = xtc_chan_mpmc_try_send(freelist, r)) != XTC_OK) {
			fail("return a record buffer", rc);
			return XTC_TASK_DONE;
		}
		if (++n == SINK_BATCH)
			return XTC_TASK_RESCHED;
	}
}

/* The pager: its waker on its subscription fires on every alert, and it
 * pages at once. */
static int
pager_step(xtc_task_t *self, void *u)
{
	static int armed;
	struct alert *a;
	void *v;
	int lagged, rc;

	(void)u;
	if (!armed) {
		if ((rc = xtc_task_waker(self, &pager_waker)) != XTC_OK ||
		    (rc = xtc_chan_broadcast_recv_set_waker(pager_sub,
		    &pager_waker)) != XTC_OK) {
			fail("arm the pager's waker", rc);
			return XTC_TASK_DONE;
		}
		armed = 1;
	}
	while (xtc_chan_broadcast_recv(pager_sub, &v, &lagged) == XTC_OK) {
		a = v;
		pages++;
		pager_lagged += lagged;
		printf("page: %s\n", a->text);
	}
	if (done) {
		xtc_chan_broadcast_unsubscribe(pager_sub);
		pager_sub = NULL;
		return XTC_TASK_DONE;
	}
	return XTC_TASK_PENDING;
}

/*
 * The dashboard: it samples the alerts once a second, and once more when
 * the reporter wakes it at shutdown.  It falls behind by design: when more
 * than ALERT_CAP alerts arrive between two samples, the oldest are gone
 * and recv says how many it missed, while the shipper never waits for it.
 * (The run is far shorter than a second, so the final sample is the one
 * that sees the outage, and the output does not depend on timing.)
 */
static int
dashboard_step(xtc_task_t *self, void *u)
{
	void *v;
	int lagged, rc;

	(void)u;
	if (!dash_armed) {
		if ((rc = xtc_task_waker(self, &dash_waker)) != XTC_OK) {
			fail("arm the dashboard's waker", rc);
			return XTC_TASK_DONE;
		}
		dash_armed = 1;
	}
	while (xtc_chan_broadcast_recv(dash_sub, &v, &lagged) == XTC_OK) {
		dash_seen++;
		dash_missed += lagged;
	}
	if (done) {
		xtc_chan_broadcast_unsubscribe(dash_sub);
		dash_sub = NULL;
		return XTC_TASK_DONE;
	}
	/* Woken by the timer or by the reporter, whichever comes first; a
	 * task that ends with its timer still armed has it cancelled. */
	if ((rc = xtc_task_park_on_timer(self, DASH_PERIOD_NS)) != XTC_OK) {
		fail("park the dashboard", rc);
		return XTC_TASK_DONE;
	}
	return XTC_TASK_PENDING;
}

/* The reporter waits for the sink's one report, then ends the run: it
 * disarms the watchdog and tells the alert readers to finish. */
static int
reporter_step(xtc_task_t *self, void *u)
{
	static int armed;
	static xtc_waker_t w;
	void *v;
	int rc;

	(void)u;
	if (!armed) {
		/* If the report is already there the waker fires at once. */
		if ((rc = xtc_task_waker(self, &w)) != XTC_OK ||
		    (rc = xtc_chan_oneshot_set_waker(report_ch, &w)) !=
		    XTC_OK) {
			fail("arm the reporter's waker", rc);
			return XTC_TASK_DONE;
		}
		armed = 1;
	}
	if (xtc_chan_oneshot_try_recv(report_ch, &v) == XTC_E_AGAIN)
		return XTC_TASK_PENDING;
	if (v != &report)
		fail("the report", XTC_E_INTERNAL);
	(void)xtc_timer_cancel(watchdog);
	(void)xtc_timer_detach(watchdog);
	watchdog = NULL;
	done = 1;
	(void)xtc_waker_wake(&pager_waker);
	(void)xtc_waker_wake(&dash_waker);
	return XTC_TASK_DONE;
}

/* If the pipeline wedges, stop the loop rather than hang the program. */
static void
watchdog_fire(void *u)
{
	(void)u;
	fprintf(stderr, "logship: the pipeline did not drain in 10 s\n");
	failed = 1;
	(void)xtc_loop_stop(loop);
}

static int
setup(void)
{
	xtc_res_t *res;
	int i, rc;

	/* Every channel charges the loop's resource accountant, so the
	 * loop's caps bound how many channels and queued messages exist. */
	res = xtc_loop_res(loop);
	if ((rc = xtc_chan_mpsc_create(res, QUEUE_CAP, &queue)) != XTC_OK ||
	    (rc = xtc_chan_mpmc_create(res, POOL_RECS, &freelist)) != XTC_OK ||
	    (rc = xtc_chan_watch_create(res, &level_ch)) != XTC_OK ||
	    (rc = xtc_chan_broadcast_create(res, ALERT_CAP, &alerts_ch)) !=
	    XTC_OK ||
	    (rc = xtc_chan_demand_create(res, WIRE_CAP, &wire)) != XTC_OK ||
	    (rc = xtc_chan_oneshot_create(res, &report_ch)) != XTC_OK) {
		fail("create the channels", rc);
		return -1;
	}
	for (i = 0; i < POOL_RECS; i++) {
		if ((rc = xtc_chan_mpmc_try_send(freelist, &pool_recs[i])) !=
		    XTC_OK) {
			fail("fill the pool", rc);
			return -1;
		}
	}
	(void)xtc_chan_watch_send(level_ch, (void *)(intptr_t)L_INFO);
	/* Subscribe before the first send: a subscriber sees only what is
	 * sent after it joins. */
	if ((rc = xtc_chan_broadcast_subscribe(alerts_ch, &pager_sub)) !=
	    XTC_OK ||
	    (rc = xtc_chan_broadcast_subscribe(alerts_ch, &dash_sub)) !=
	    XTC_OK) {
		fail("subscribe", rc);
		return -1;
	}
	for (i = 0; i < N_HANDLERS; i++) {
		handlers[i].id = i;
		last_seq[i] = -1;
		if ((rc = xtc_coro_spawn(loop, handler_run, &handlers[i],
		    NULL)) != XTC_OK) {
			fail("spawn a handler", rc);
			return -1;
		}
	}
	if ((rc = xtc_task_spawn(loop, shipper_step, NULL, NULL)) != XTC_OK ||
	    (rc = xtc_task_spawn(loop, sink_step, NULL, NULL)) != XTC_OK ||
	    (rc = xtc_task_spawn(loop, pager_step, NULL, NULL)) != XTC_OK ||
	    (rc = xtc_task_spawn(loop, dashboard_step, NULL, NULL)) !=
	    XTC_OK ||
	    (rc = xtc_task_spawn(loop, reporter_step, NULL, NULL)) != XTC_OK) {
		fail("spawn a stage", rc);
		return -1;
	}
	if ((rc = xtc_timer_set(loop, WATCHDOG_NS, watchdog_fire, NULL,
	    &watchdog)) != XTC_OK) {
		fail("arm the watchdog", rc);
		return -1;
	}
	return 0;
}

static int
check(int ok, const char *what)
{
	printf("check: %s: %s\n", what, ok ? "ok" : "FAILED");
	if (!ok)
		failed = 1;
	return ok;
}

/* Close the pool and count what comes back: every buffer must be home. */
static int
pool_returned(void)
{
	void *v;
	int n = 0;

	(void)xtc_chan_mpmc_shutdown(freelist);
	while (xtc_chan_mpmc_try_recv(freelist, &v) == XTC_OK)
		n++;
	return n;
}

static void
report_and_check(void)
{
	long total = 0, at_sink = 0, dropped = 0;
	int l, all_kept = 1;

	for (l = 0; l < N_LEVEL; l++) {
		printf("%-5s produced %3ld, dropped at the source %3ld, "
		    "at the sink %3ld\n", level_name[l], produced[l],
		    filtered[l], report.at_sink[l]);
		total += produced[l];
		dropped += filtered[l];
		at_sink += report.at_sink[l];
		if (produced[l] != filtered[l] + report.at_sink[l])
			all_kept = 0;
	}
	printf("records: %ld produced, %ld dropped, %ld shipped\n", total,
	    dropped, at_sink);
	printf("alerts: %ld raised, %ld paged, the dashboard saw %ld and "
	    "missed %ld\n", n_alerts, pages, dash_seen, dash_missed);
	printf("backpressure: queue full %ld times, pool empty %ld, the "
	    "shipper waited for credit %ld\n", queue_full, pool_empty,
	    demand_waits);
	check(total == N_HANDLERS * 2 * N_REQUESTS, "every record produced");
	check(all_kept, "every record kept is at the sink");
	check(report.at_sink[L_DEBUG] > 0, "debug records shipped after an "
	    "error");
	check(report.out_of_order == 0, "each handler's records in order");
	check(pages == n_alerts && pager_lagged == 0, "every alert paged");
	check(dash_seen + dash_missed == n_alerts,
	    "the dashboard saw or counted every alert");
	check(queue_peak <= QUEUE_CAP, "the queue stayed within its bound");
	check(xtc_chan_mpmc_len(freelist) == POOL_RECS &&
	    pool_returned() == POOL_RECS, "every record buffer returned");
}

int
main(int argc, char **argv)
{
	int rc;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Ships the logs of %d request handlers to a slow sink "
		       "through the six xtc_chan kinds, raising alerts on "
		       "errors; prints the counts and exits 0 iff every check "
		       "holds.\n", argv[0], N_HANDLERS);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	if ((rc = xtc_loop_create(&loop)) != XTC_OK) {
		fail("create the loop", rc);
		return 1;
	}
	printf("logship: %d handlers, %d requests each, %d record buffers\n",
	    N_HANDLERS, N_REQUESTS, POOL_RECS);
	if (setup() == 0 && (rc = xtc_loop_run(loop)) != XTC_OK)
		fail("run the loop", rc);
	if (!failed)
		report_and_check();
	xtc_chan_oneshot_destroy(report_ch);
	xtc_chan_demand_destroy(wire);
	xtc_chan_broadcast_destroy(alerts_ch);
	xtc_chan_watch_destroy(level_ch);
	xtc_chan_mpmc_destroy(freelist);
	xtc_chan_mpsc_destroy(queue);
	xtc_loop_destroy(loop);
	return failed ? 1 : 0;
}
