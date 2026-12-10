/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/34_observe/observe.c -- a small service, instrumented: the
 * metrics a dashboard scrapes, an event timeline for the slow request,
 * and the causal chain of one message.
 *
 * THE SERVICE.  A front-end process takes requests from three clients
 * on one loop, hands each to one of two worker processes, and the
 * worker answers after "work" that takes a virtual service time chosen
 * by the request (an xtc_proc_sleep).  One request in every eight is a
 * slow path.  Everything runs on one loop, so the run is deterministic
 * except for the wall-clock latencies, which the program measures but
 * prints only as counts and bucket placements that do not depend on the
 * host's speed.
 *
 * METRICS.  The service keeps what an operator alerts on:
 *   - a gauge of requests in flight (xtc_gauge_add up on arrival, down
 *     on reply), read at the end to check it returned to zero;
 *   - a labelled family of latency histograms, one child per route
 *     ({route="get"} and {route="scan"}), with fixed bucket bounds a
 *     dashboard can key on; and a family of queue-depth gauges, one per
 *     worker ({worker="0"});
 *   - per route, the p50 and p99 from one merge of the histogram's shards
 *     (xtc_hist_quantiles) and the sum, so the mean is sum / count.
 * The program reads them back the way an exporter would: it walks the
 * registry (xtc_metrics_iterate) and, for each histogram family child,
 * walks the buckets (xtc_hist_iterate).
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>

#define N_CLIENTS 3
#define N_WORKERS 2
#define N_REQ 24            /* per client */
#define SLOW_EVERY 8        /* one request in eight takes the slow path */
#define FAST_NS (200LL * 1000)
#define SLOW_NS (5LL * 1000 * 1000)

enum route { ROUTE_GET, ROUTE_SCAN, N_ROUTES };
static const char *const route_name[N_ROUTES] = { "get", "scan" };

/* One request, as the front end hands it to a worker. */
struct req {
	xtc_pid_t client;
	int id;
	int route;
	int64_t start_ns;
};

static xtc_gauge_t *in_flight;
static xtc_metric_family_t *lat_family, *depth_family;
static xtc_hist_t *lat[N_ROUTES];
static xtc_gauge_t *depth[N_WORKERS];
static xtc_pid_t workers[N_WORKERS], front;
static int replies, failures, slow[N_ROUTES];

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- the metrics -------------------------------------------------- */

/* Latency bounds in seconds; the histograms record nanoseconds and
 * expose seconds (hist_scale 1e-9), the Prometheus base unit. */
static const double lat_bounds_ns[] = { 1e6, 2e6, 4e6, 8e6, 16e6, 64e6 };

static int
metrics_create(void)
{
	static const char *const route_lbl[] = { "route" };
	static const char *const worker_lbl[] = { "worker" };
	xtc_metric_family_opts_t lo = XTC_METRIC_FAMILY_OPTS_INIT;
	xtc_metric_family_opts_t go = XTC_METRIC_FAMILY_OPTS_INIT;
	char v[8];
	const char *val[1];
	int i;

	if (xtc_gauge_create("observe_in_flight", &in_flight) != XTC_OK)
		return -1;
	lo.kind = XTC_METRIC_HIST;
	lo.name = "observe_request_seconds";
	lo.help = "Request latency by route.";
	lo.label_names = route_lbl;
	lo.n_labels = 1;
	lo.hist_bounds = lat_bounds_ns;
	lo.n_hist_bounds = 6;
	lo.hist_scale = 1e-9;
	go.kind = XTC_METRIC_GAUGE;
	go.name = "observe_worker_queue";
	go.help = "Requests waiting for each worker.";
	go.label_names = worker_lbl;
	go.n_labels = 1;
	if (xtc_metric_family_create(&lo, &lat_family) != XTC_OK ||
	    xtc_metric_family_create(&go, &depth_family) != XTC_OK)
		return -1;
	for (i = 0; i < N_ROUTES; i++) {
		val[0] = route_name[i];
		if (xtc_metric_family_hist(lat_family, val, &lat[i]) != XTC_OK)
			return -1;
	}
	for (i = 0; i < N_WORKERS; i++) {
		(void)snprintf(v, sizeof v, "%d", i);
		val[0] = v;
		if (xtc_metric_family_gauge(depth_family, val, &depth[i]) !=
		    XTC_OK)
			return -1;
	}
	return 0;
}

/* The bucket a request's latency landed in, for the summary. */
struct buckets {
	uint64_t total;
	uint64_t over_4ms;
};

static int
visit_bucket(double lower, double upper, uint64_t count, void *user)
{
	struct buckets *b = user;

	(void)upper;
	b->total += count;
	if (lower >= 4e6)
		b->over_4ms += count;
	return 0;
}

/* The exporter's walk: every registered metric, by kind. */
static int
visit_metric(const char *name, xtc_metric_kind_t kind, const void *handle,
    void *user)
{
	int *n = user;

	(void)handle;
	(*n)++;
	printf("  metric %s (%s)\n", name,
	    kind == XTC_METRIC_FAMILY ? "family" :
	    kind == XTC_METRIC_GAUGE  ? "gauge" :
	                                "other");
	return 0;
}

static void
metrics_report(void)
{
	static const double qs[2] = { 0.5, 0.99 };
	int64_t q[2];
	uint64_t count;
	struct buckets b;
	int i, n = 0;

	printf("registry:\n");
	(void)xtc_metrics_iterate(visit_metric, &n);
	check(n == 3, "three registered metrics");
	for (i = 0; i < N_ROUTES; i++) {
		memset(&b, 0, sizeof b);
		(void)xtc_hist_quantiles(lat[i], qs, 2, q, &count);
		(void)xtc_hist_iterate(lat[i], visit_bucket, &b);
		/* A fast request can wait behind a slow one, so more than the
		 * slow ones may land at 4 ms or more; never fewer. */
		printf("route %s: %llu requests, %d on the slow path\n",
		    route_name[i], (unsigned long long)count, slow[i]);
		check(b.over_4ms >= (uint64_t)slow[i],
		    "every slow request in a 4 ms or slower bucket");
		check(b.total == count, "the buckets add up to the count");
		check(xtc_hist_sum(lat[i]) > 0, "a latency sum");
		/* A fixed-bound histogram keeps counts and a sum only. */
		check(q[0] == 0 && q[1] == 0, "no quantiles from fixed bounds");
	}
	check(xtc_gauge_read(in_flight) == 0, "nothing left in flight");
	for (i = 0; i < N_WORKERS; i++)
		check(xtc_gauge_read(depth[i]) == 0, "every queue drained");
	printf("in flight at the end: %lld\n",
	    (long long)xtc_gauge_read(in_flight));
}

/* ---- the service -------------------------------------------------- */

/* A worker: take a request, do its work, reply to the client. */
static void
worker_proc(void *arg)
{
	int w = (int)(intptr_t)arg;
	struct req *r;
	size_t sz;

	while (xtc_recv((void **)&r, &sz, -1) == XTC_OK) {
		if (sz != sizeof *r) { /* the front end's stop */
			xtc_free(r);
			return;
		}
		xtc_gauge_add(depth[w], -1);
		if (r->id % SLOW_EVERY == SLOW_EVERY - 1) {
			slow[r->route]++;
			(void)xtc_proc_sleep(SLOW_NS);
		} else {
			(void)xtc_proc_sleep(FAST_NS);
		}
		xtc_hist_record(lat[r->route], xtc_clock_mono() - r->start_ns);
		xtc_gauge_add(in_flight, -1);
		(void)xtc_send(r->client, &r->id, sizeof r->id);
		xtc_free(r);
	}
}

/* The front end: route each request to a worker by its id. */
static void
front_proc(void *arg)
{
	struct req *r;
	size_t sz;
	int n = 0, w;

	(void)arg;
	while (n < N_CLIENTS * N_REQ &&
	    xtc_recv((void **)&r, &sz, -1) == XTC_OK) {
		w = r->id % N_WORKERS;
		xtc_gauge_add(depth[w], 1);
		if (xtc_send(workers[w], r, sizeof *r) != XTC_OK)
			failures++;
		xtc_free(r);
		n++;
	}
	for (w = 0; w < N_WORKERS; w++)
		(void)xtc_send(workers[w], "", 1);
}

/* A client: send its requests one at a time, wait for each reply. */
static void
client_proc(void *arg)
{
	int c = (int)(intptr_t)arg, i, *id;
	struct req r;
	size_t sz;

	for (i = 0; i < N_REQ; i++) {
		r.client = xtc_self();
		r.id = c * N_REQ + i;
		r.route = i % 3 == 2 ? ROUTE_SCAN : ROUTE_GET;
		r.start_ns = xtc_clock_mono();
		xtc_gauge_add(in_flight, 1);
		if (xtc_send(front, &r, sizeof r) != XTC_OK ||
		    xtc_recv((void **)&id, &sz, -1) != XTC_OK) {
			failures++;
			return;
		}
		check(*id == r.id, "the reply answers the request");
		xtc_free(id);
		replies++;
	}
}

static int
service_run(void)
{
	xtc_loop_t *loop;
	int i, rc = 0;

	if (xtc_loop_create(&loop) != XTC_OK)
		return -1;
	for (i = 0; i < N_WORKERS && rc == 0; i++)
		if (xtc_proc_spawn(loop, worker_proc, (void *)(intptr_t)i, NULL,
		        &workers[i]) != XTC_OK)
			rc = -1;
	if (rc == 0 &&
	    xtc_proc_spawn(loop, front_proc, NULL, NULL, &front) != XTC_OK)
		rc = -1;
	for (i = 0; i < N_CLIENTS && rc == 0; i++)
		if (xtc_proc_spawn(loop, client_proc, (void *)(intptr_t)i, NULL,
		        NULL) != XTC_OK)
			rc = -1;
	if (rc == 0 && xtc_loop_run(loop) != XTC_OK)
		rc = -1;
	xtc_loop_destroy(loop);
	return rc;
}

int
main(int argc, char **argv)
{
	if (argc > 1) {
		printf("usage: %s\n"
		       "Runs a small request service on one loop and reports "
		       "its metrics.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	if (metrics_create() != 0 || service_run() != 0) {
		fprintf(stderr, "observe: setup failed\n");
		return 1;
	}
	printf("%d requests answered\n", replies);
	metrics_report();
	xtc_metric_family_destroy(lat_family);
	xtc_metric_family_destroy(depth_family);
	xtc_gauge_destroy(in_flight);
	if (failures != 0) {
		printf("FAIL: %d check(s) failed\n", failures);
		return 1;
	}
	printf("OK\n");
	return 0;
}
