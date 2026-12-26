/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License,
 * a copy of which is in the file LICENSE in the top-level directory
 * of this distribution.
 *
 * examples/07_kaka/kaka_load.c -- a load driver for a running kaka-broker.
 *
 *   kaka_load MODE [-h HOST] [-p PORT] [-t TOPIC] [-P PARTITIONS]
 *       [-c CONNECTIONS] [-C CONSUMERS] [-s SECS] [-w WARMUP_SECS]
 *       [-n RECORDS] [-v VALUE_BYTES] [-b BATCH] [-f FETCH_BYTES]
 *       [-i THINK_US]
 *
 * MODE is one of:
 *   produce  CONNECTIONS producers, producer i on partition i mod
 *            PARTITIONS.  Each sends PRODUCE frames of BATCH records
 *            (key 8 bytes, value VALUE_BYTES) and waits for every ack,
 *            for WARMUP_SECS + SECS seconds; or, with -n, until each
 *            producer has sent RECORDS records (a log of a known size
 *            for a consume or a restart measurement), and the whole run
 *            is counted.  With -i a producer waits a random time, THINK_US
 *            on average, between an ack and its next request: producers
 *            that are not waiting on the broker, as most real ones are
 *            not.
 *   consume  CONNECTIONS consumers, consumer i on partition i mod
 *            PARTITIONS.  Each reads its partition from offset 0 to the
 *            end, FETCH_BYTES per request, and checks every offset.
 *   tail     produce, while CONSUMERS consumers (default: one per
 *            partition) read the partitions as they grow.  Reports the
 *            time from a record's PRODUCE to its arrival at a consumer.
 *            The protocol has no blocking FETCH, so a consumer that
 *            reaches the end sleeps TAIL_POLL_US and asks again.  Needs
 *            a new topic: consumers start at offset 0.
 *   commit   CONNECTIONS clients, each committing offsets for a group
 *            of its own, for WARMUP_SECS + SECS seconds.
 *
 * Without -n only requests answered in the last SECS seconds are
 * counted.  Prints
 * one line of name=value pairs: the rate, and the latency quantiles of
 * one request (a PRODUCE to its ack, a FETCH to its RECORDS, a COMMIT to
 * its ack) in microseconds.  MiB_s counts key and value bytes.
 * client_cpu is the CPU time this program used over the run (warm-up
 * included), in cores: when it nears the cores the program was given, or
 * its thread count, the number measured is the load generator's, not
 * the broker's.
 *
 * A plain blocking client, one thread per connection (no libxtc beyond
 * the header-only xtc_atomic.h): it measures the broker.
 */

#define _POSIX_C_SOURCE 200809L
#define _DEFAULT_SOURCE

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "xtc_atomic.h"

#define MAX_PART      256       /* the broker's partition table */
#define TAIL_POLL_US  500

/* Latency histogram: HIST_SUB buckets per power of two of nanoseconds,
 * so a quantile is read to within 3%. */
#define HIST_SUB      32
#define HIST_N        (64 * HIST_SUB)

enum { PRODUCE, CONSUME, TAIL, COMMIT };

struct worker {
	pthread_t th;
	int       id, fd;
	uint64_t  reqs;         /* requests answered in the window */
	uint64_t  recs;         /* records consumed */
	uint64_t  bytes;        /* their key and value bytes */
	uint64_t  hist[HIST_N];
};

static const char *g_host = "127.0.0.1", *g_topic = "load";
static int g_port = 9092, g_parts = 1, g_conns = 1, g_cons, g_mode;
static uint32_t g_vlen = 100, g_batch = 1, g_fbytes = 1u << 20;
static double g_secs = 10, g_warm = 2;
static uint64_t g_count;              /* -n: records per producer */
static uint32_t g_think_us;           /* -i: mean wait between requests */
static uint64_t g_begin, g_end;       /* the measured window, ns */
static uint64_t g_acked[MAX_PART];    /* records acked per partition */
static int g_prod_done, g_err;

static void
put32(uint8_t *p, uint32_t v)
{
	p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16);
	p[2] = (uint8_t)(v >> 8);  p[3] = (uint8_t)v;
}

static void
put64(uint8_t *p, uint64_t v)
{
	put32(p, (uint32_t)(v >> 32));
	put32(p + 4, (uint32_t)v);
}

static uint32_t
get32(const uint8_t *p)
{
	return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
	    ((uint32_t)p[2] << 8) | p[3];
}

static uint64_t
get64(const uint8_t *p)
{
	return ((uint64_t)get32(p) << 32) | get32(p + 4);
}

static uint64_t
now_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000u + (uint64_t)ts.tv_nsec;
}

/* The last frame a connection read (buf is grown as needed). */
struct reply {
	int      type;          /* -1: the connection failed */
	uint8_t *buf;
	size_t   cap, len;
};

/* Count a failed request and, for the first few, say why: the broker's
 * ERROR frame (u16 code, message) when that is what came back. */
static void
fail(const char *what, int id, uint64_t at, const struct reply *r)
{
	char why[160] = "";

	if (xtc_atomic_fetch_add_i32(&g_err, 1, xtc_mo_seq_cst) >= 8)
		return;
	if (r != NULL && r->type == 0xff && r->len >= 2)
		snprintf(why, sizeof why, ": broker error %u: %.*s",
		    (unsigned)((r->buf[0] << 8) | r->buf[1]),
		    (int)(r->len - 2), (const char *)r->buf + 2);
	/* One call a message: the threads' failures must not interleave. */
	fprintf(stderr, "FAIL: %s (connection %d, at %llu)%s\n", what, id,
	    (unsigned long long)at, why);
}

static int
write_all(int fd, const uint8_t *p, size_t n)
{
	while (n > 0) {
		ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
		if (w <= 0)
			return -1;
		p += w;
		n -= (size_t)w;
	}
	return 0;
}

static int
read_all(int fd, uint8_t *p, size_t n)
{
	while (n > 0) {
		ssize_t r = recv(fd, p, n, 0);
		if (r <= 0)
			return -1;
		p += r;
		n -= (size_t)r;
	}
	return 0;
}

/* Read one response frame into *r; returns its type, -1 on failure. */
static int
read_frame(int fd, struct reply *r)
{
	uint8_t hdr[5];
	size_t n;
	r->type = -1;
	if (read_all(fd, hdr, 5) != 0)
		return -1;
	n = get32(hdr) - 1;
	if (n > r->cap) {
		uint8_t *nb = realloc(r->buf, n);
		if (nb == NULL)
			return -1;
		r->buf = nb;
		r->cap = n;
	}
	if (read_all(fd, r->buf, n) != 0)
		return -1;
	r->len = n;
	return r->type = hdr[4];
}

static int
dial(void)
{
	struct sockaddr_in sa;
	int fd, one = 1;

	memset(&sa, 0, sizeof sa);
	sa.sin_family = AF_INET;
	sa.sin_port = htons((uint16_t)g_port);
	if (inet_pton(AF_INET, g_host, &sa.sin_addr) != 1 ||
	    (fd = socket(AF_INET, SOCK_STREAM, 0)) < 0)
		return -1;
	if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
		close(fd);
		return -1;
	}
	(void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
	return fd;
}

/* ---- latency histogram ---- */

static unsigned
hist_slot(uint64_t ns)
{
	int e;
	if (ns < HIST_SUB)
		return (unsigned)ns;
	e = 63 - __builtin_clzll(ns);         /* floor(log2 ns), >= 5 */
	return (unsigned)((e - 4) * HIST_SUB +
	    ((ns >> (e - 5)) & (HIST_SUB - 1)));
}

/* The smallest latency that lands in `slot`. */
static uint64_t
hist_floor(unsigned slot)
{
	if (slot < HIST_SUB)
		return slot;
	return (uint64_t)(HIST_SUB + slot % HIST_SUB) <<
	    (slot / HIST_SUB - 1);
}

/* Record a request sent at t0 and answered at t1, if it was answered
 * inside the measured window. */
static void
sample(struct worker *w, uint64_t t0, uint64_t t1)
{
	if (t1 < g_begin || t1 > g_end)
		return;
	w->reqs++;
	w->hist[hist_slot(t1 - t0)]++;
}

/* CPU time this process has used so far (user and system), seconds. */
static double
cpu_s(void)
{
	struct rusage ru;
	getrusage(RUSAGE_SELF, &ru);
	return (double)(ru.ru_utime.tv_sec + ru.ru_stime.tv_sec) +
	    (double)(ru.ru_utime.tv_usec + ru.ru_stime.tv_usec) / 1e6;
}

static double
quantile_us(const uint64_t *hist, double q)
{
	uint64_t total = 0, seen = 0;
	unsigned i;
	for (i = 0; i < HIST_N; i++)
		total += hist[i];
	for (i = 0; i < HIST_N; i++) {
		seen += hist[i];
		if (seen > 0 && (double)seen >= q * (double)total)
			return (double)hist_floor(i) / 1000.0;
	}
	return 0;
}

/* ---- request frames ---- */

/* Frame header plus `u16 len, name`; returns the bytes written. */
static size_t
frame_start(uint8_t *p, uint8_t type, const char *name)
{
	size_t nl = strlen(name);
	p[4] = type;
	p[5] = (uint8_t)(nl >> 8);
	p[6] = (uint8_t)nl;
	memcpy(p + 7, name, nl);
	return 7 + nl;
}

/* ---- the workers ---- */

static void *
producer(void *arg)
{
	struct worker *w = arg;
	int part = w->id % g_parts;
	size_t rec = 16 + (size_t)g_vlen, hdr, len;
	struct reply r = { 0 };
	uint8_t *p;
	uint64_t t0, sent = 0;
	uint32_t k, seed = (uint32_t)w->id * 2654435761u + 1;

	if ((p = malloc(64 + strlen(g_topic) + g_batch * rec)) == NULL) {
		fail("out of memory", w->id, 0, NULL);
		return NULL;
	}
	/* The frame is built once; only the keys change (the send time). */
	hdr = frame_start(p, 0x01, g_topic);
	put32(p + hdr, (uint32_t)part);
	put32(p + hdr + 4, g_batch);
	hdr += 8;
	for (k = 0; k < g_batch; k++) {
		put32(p + hdr + k * rec, 8);
		put32(p + hdr + k * rec + 4, g_vlen);
		memset(p + hdr + k * rec + 16, 'v', g_vlen);
	}
	len = hdr + g_batch * rec;
	put32(p, (uint32_t)(len - 4));
	while ((t0 = now_ns()) < g_end && (g_count == 0 || sent < g_count)) {
		for (k = 0; k < g_batch; k++)
			put64(p + hdr + k * rec + 8, t0);
		if (write_all(w->fd, p, len) != 0 ||
		    read_frame(w->fd, &r) != 0x81) {
			fail("produce", w->id, sent, &r);
			break;
		}
		xtc_atomic_fetch_add_u64(&g_acked[part], g_batch,
		    xtc_mo_seq_cst);
		sent += g_batch;
		sample(w, t0, now_ns());
		if (g_think_us > 0) {           /* uniform in [0, 2 * mean) */
			seed = seed * 1664525u + 1013904223u;
			usleep((useconds_t)(((uint64_t)(seed >> 8) * 2 *
			    g_think_us) >> 24));
		}
	}
	free(p);
	free(r.buf);
	return NULL;
}

/* CONSUME reads to the end of the partition and samples each FETCH;
 * TAIL keeps reading until the producers are done and samples each
 * record's age (its key is the time it was sent). */
static void *
consumer(void *arg)
{
	struct worker *w = arg;
	int part = w->id % g_parts;
	size_t at, q;
	struct reply r = { 0 };
	uint8_t req[128];
	uint64_t off = 0, t0, t1;
	uint32_t n, k;

	at = frame_start(req, 0x02, g_topic);
	put32(req + at, (uint32_t)part);
	put32(req + at + 12, g_fbytes);
	put32(req, (uint32_t)(at + 16 - 4));
	for (;;) {
		if (g_mode == TAIL &&
		    xtc_atomic_load_i32(&g_prod_done, xtc_mo_seq_cst) &&
		    off >= xtc_atomic_load_u64(&g_acked[part], xtc_mo_seq_cst))
			break;
		put64(req + at + 4, off);
		t0 = now_ns();
		if (write_all(w->fd, req, at + 16) != 0 ||
		    read_frame(w->fd, &r) != 0x82 || r.len < 12) {
			fail("fetch", w->id, off, &r);
			break;
		}
		t1 = now_ns();
		n = get32(r.buf + 8);
		if (n == 0 && g_mode == CONSUME)
			break;                  /* the end */
		if (n == 0) {
			usleep(TAIL_POLL_US);
			continue;
		}
		if (g_mode == CONSUME)
			sample(w, t0, t1);
		for (q = 12, k = 0; k < n; k++) {
			uint32_t kv;
			if (q + 16 > r.len || get64(r.buf + q) != off) {
				fail("offset gap or reorder", w->id, off, NULL);
				goto out;
			}
			kv = get32(r.buf + q + 8) + get32(r.buf + q + 12);
			if (g_mode == TAIL && q + 24 <= r.len)
				sample(w, get64(r.buf + q + 16), t1);
			q += 16 + kv;
			w->bytes += kv;
			off++;
		}
		w->recs += n;
	}
out:
	free(r.buf);
	return NULL;
}

static void *
committer(void *arg)
{
	struct worker *w = arg;
	char group[32];
	size_t at, tl = strlen(g_topic);
	struct reply r = { 0 };
	uint8_t req[128];
	uint64_t off = 0, t0;

	snprintf(group, sizeof group, "load%d", w->id);
	at = frame_start(req, 0x03, group);
	req[at] = (uint8_t)(tl >> 8);
	req[at + 1] = (uint8_t)tl;
	memcpy(req + at + 2, g_topic, tl);
	at += 2 + tl;
	put32(req + at, (uint32_t)(w->id % g_parts));
	put32(req, (uint32_t)(at + 12 - 4));
	while ((t0 = now_ns()) < g_end) {
		put64(req + at + 4, off++);
		if (write_all(w->fd, req, at + 12) != 0 ||
		    read_frame(w->fd, &r) != 0x83) {
			fail("commit", w->id, off, &r);
			break;
		}
		sample(w, t0, now_ns());
	}
	free(r.buf);
	return NULL;
}

/* Start n workers running fn, each on its own connection. */
static struct worker *
start(int n, void *(*fn)(void *))
{
	struct worker *w = calloc((size_t)n, sizeof *w);
	int i;

	if (w == NULL)
		exit(1);
	for (i = 0; i < n; i++) {
		w[i].id = i;
		if ((w[i].fd = dial()) < 0) {
			perror("connect");
			exit(1);
		}
	}
	for (i = 0; i < n; i++)
		if (pthread_create(&w[i].th, NULL, fn, &w[i]) != 0)
			exit(1);
	return w;
}

/* Join n workers and add their counts into *sum. */
static void
finish(struct worker *w, int n, struct worker *sum)
{
	int i, k;

	for (i = 0; i < n; i++) {
		pthread_join(w[i].th, NULL);
		close(w[i].fd);
		sum->reqs += w[i].reqs;
		sum->recs += w[i].recs;
		sum->bytes += w[i].bytes;
		for (k = 0; k < HIST_N; k++)
			sum->hist[k] += w[i].hist[k];
	}
	free(w);
}

static void
print_quantiles(const char *prefix, const uint64_t *hist)
{
	printf(" %sp50_us=%.0f %sp99_us=%.0f %sp999_us=%.0f", prefix,
	    quantile_us(hist, 0.50), prefix, quantile_us(hist, 0.99), prefix,
	    quantile_us(hist, 0.999));
}

static int
usage(const char *prog)
{
	fprintf(stderr, "usage: %s produce|consume|tail|commit [-h HOST] "
	    "[-p PORT] [-t TOPIC]\n    [-P PARTITIONS] [-c CONNECTIONS] "
	    "[-C CONSUMERS] [-s SECS] [-w WARMUP_SECS]\n    [-n RECORDS] "
	    "[-v VALUE_BYTES] [-b BATCH] [-f FETCH_BYTES] [-i THINK_US]\n",
	    prog);
	return 2;
}

int
main(int argc, char **argv)
{
	static const char *const modes[] = { "produce", "consume", "tail",
	    "commit" };
	static struct worker prod, cons;      /* totals */
	const double mib = 1024.0 * 1024.0;
	uint64_t t0, t1;
	double secs, cpu0;
	int c;

	for (g_mode = 0; g_mode < 4; g_mode++)
		if (argc > 1 && strcmp(argv[1], modes[g_mode]) == 0)
			break;
	if (g_mode == 4)
		return usage(argv[0]);
	optind = 2;
	while ((c = getopt(argc, argv, "h:p:t:P:c:C:s:w:n:v:b:f:i:")) != -1) {
		switch (c) {
		case 'h': g_host = optarg; break;
		case 'p': g_port = atoi(optarg); break;
		case 't': g_topic = optarg; break;
		case 'P': g_parts = atoi(optarg); break;
		case 'c': g_conns = atoi(optarg); break;
		case 'C': g_cons = atoi(optarg); break;
		case 's': g_secs = atof(optarg); break;
		case 'w': g_warm = atof(optarg); break;
		case 'n': g_count = strtoull(optarg, NULL, 10); break;
		case 'v': g_vlen = (uint32_t)strtoul(optarg, NULL, 10); break;
		case 'b': g_batch = (uint32_t)strtoul(optarg, NULL, 10); break;
		case 'f': g_fbytes = (uint32_t)strtoul(optarg, NULL, 10); break;
		case 'i': g_think_us = (uint32_t)strtoul(optarg, NULL, 10); break;
		default: return usage(argv[0]);
		}
	}
	if (g_cons == 0)
		g_cons = g_parts;
	if (g_parts < 1 || g_parts > MAX_PART || g_conns < 1 || g_cons < 1 ||
	    g_batch < 1 || g_secs <= 0 || g_warm < 0 || strlen(g_topic) > 63 ||
	    (g_count > 0 && g_mode != PRODUCE && g_mode != TAIL))
		return usage(argv[0]);

	t0 = now_ns();
	cpu0 = cpu_s();
	g_begin = t0 + (uint64_t)(g_warm * 1e9);
	g_end = g_begin + (uint64_t)(g_secs * 1e9);
	if (g_count > 0) {                    /* count everything */
		g_begin = t0;
		g_end = UINT64_MAX;
	}
	printf("mode=%s conns=%d partitions=%d", modes[g_mode], g_conns,
	    g_parts);
	if (g_mode == PRODUCE || g_mode == TAIL) {
		struct worker *cw = NULL, *pw;
		if (g_mode == TAIL)
			cw = start(g_cons, consumer);
		pw = start(g_conns, producer);
		finish(pw, g_conns, &prod);
		t1 = now_ns();
		xtc_atomic_store_i32(&g_prod_done, 1, xtc_mo_seq_cst);
		secs = g_count > 0 ? (double)(t1 - t0) / 1e9 : g_secs;
		printf(" value=%u batch=%u secs=%.1f requests=%llu rec_s=%.0f "
		    "MiB_s=%.2f", g_vlen, g_batch, secs,
		    (unsigned long long)prod.reqs,
		    (double)prod.reqs * g_batch / secs,
		    (double)prod.reqs * g_batch * (8 + g_vlen) / mib / secs);
		print_quantiles("", prod.hist);
		if (g_mode == TAIL) {
			finish(cw, g_cons, &cons);
			printf(" consumers=%d consumed=%llu drain_s=%.3f",
			    g_cons, (unsigned long long)cons.recs,
			    (double)(now_ns() - t1) / 1e9);
			print_quantiles("age_", cons.hist);
		}
	} else if (g_mode == CONSUME) {
		g_begin = t0;
		g_end = UINT64_MAX;
		finish(start(g_conns, consumer), g_conns, &cons);
		secs = (double)(now_ns() - t0) / 1e9;
		printf(" fetch_bytes=%u secs=%.3f fetches=%llu records=%llu "
		    "rec_s=%.0f MiB_s=%.2f", g_fbytes, secs,
		    (unsigned long long)cons.reqs,
		    (unsigned long long)cons.recs, (double)cons.recs / secs,
		    (double)cons.bytes / mib / secs);
		print_quantiles("", cons.hist);
	} else {
		finish(start(g_conns, committer), g_conns, &prod);
		printf(" secs=%.1f commits=%llu commits_s=%.0f", g_secs,
		    (unsigned long long)prod.reqs, (double)prod.reqs / g_secs);
		print_quantiles("", prod.hist);
	}
	printf(" client_cpu=%.2f errors=%d\n",
	    (cpu_s() - cpu0) / ((double)(now_ns() - t0) / 1e9),
	    xtc_atomic_load_i32(&g_err, xtc_mo_seq_cst));
	return xtc_atomic_load_i32(&g_err, xtc_mo_seq_cst) ? 1 : 0;
}
