/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/bench/bench_sx_concurrency.c
 *	A Quack load generator for a running sqlxtc-server: many client
 *	connections, each on its own thread with a blocking socket, issuing
 *	one statement shape (or a mix) for a fixed time.  It is the
 *	concurrency gate of the storage redesign (REVIEW-phaseb B2): run
 *	against two builds with bench/run_concurrency.sh, which interleaves
 *	them.
 *
 *	usage: bench_sx_concurrency PORT CONNS SECONDS SHAPE [SEED]
 *	  load    create t(k INTEGER PRIMARY KEY, g, v, p) and an index on
 *	          g; insert NROWS rows of 200 B in 1000-row transactions
 *	          (NROWS in the environment, 200000 by default; give every
 *	          later run on the store the same value)
 *	  point   SELECT v, p FROM t WHERE k = ?            (any loaded row)
 *	  hot     the same over the first HOT rows (HOT=16 default)
 *	  range   SELECT count(*), sum(v) ... k BETWEEN ? AND ? + 99
 *	  update  UPDATE t SET v = v + 1, g = ? WHERE k = ?  (own slice)
 *	  insert  INSERT of new keys above every loaded one (own key space)
 *	  delete  DELETE of the keys insert wrote (DELN per connection), then
 *	          of the connection's slice of the loaded rows
 *	  mixed   50% point, 10% range, 15% insert, 17% update, 8% delete
 *	          (of rows this run inserted, oldest first, when DELBASE is
 *	          INSBASE; else as delete)
 *	  write   50% insert, 50% update (no delete): fills the nursery and
 *	          makes it flush and cycle, as a write load does
 *	  rw90    90% point, 10% update: the read-mostly OLTP mix
 *	  storage print the server's SHOW STORAGE row (nursery rows, runs,
 *	          flushes) as "storage now nursery N runs R flushes F" (-1
 *	          each from a server without the command)
 *	  ping    connect and read the banner: exit 0 once the server listens
 *	Every timed shape prints that line twice, "before" and "after" it ran,
 *	so a number is never read without the store's shape: rows in the
 *	row log's nursery are read slower than rows in runs (PHASE_B_SUMMARY).
 *	The environment sets the key spaces, so one store can take several
 *	runs: INSBASE (insert keys are INSBASE * 10^12 + conn * 10^9 + n),
 *	DELBASE and DELN (delete walks DELBASE's keys first).
 *
 *	Prints one line per shape: completed operations, operations per
 *	second, p50, p99 and p99.9 latency in microseconds (a uniform sample
 *	of up to 20000 per connection), errors, and no-ops (an UPDATE or
 *	DELETE that matched no row is not counted as an operation).
 *
 *	Each connection writes only its own keys, so the writes never
 *	conflict.  The client runs off any libxtc loop: it is plain POSIX.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define NSHAPE  5
#define LATCAP  20000

enum { S_POINT, S_RANGE, S_INSERT, S_UPDATE, S_DELETE };
static const char *const g_name[NSHAPE] = { "point", "range", "insert",
    "update", "delete" };

static int g_port, g_conns, g_secs, g_hot;
static int64_t g_nrows = 200000;     /* NROWS: the rows load inserts */
static const char *g_shape;
static volatile int g_stop;

struct conn {
	int       fd;
	int       id;
	char      buf[1 << 16];
	size_t    have, off;
	uint64_t  rng;
	uint64_t  ops[NSHAPE], errs[NSHAPE], noop[NSHAPE];
	uint32_t *lat[NSHAPE];
	size_t    nlat[NSHAPE];
	int64_t   next_ins, del_lo, del_hi, ins_end;
	long      done;               /* the last reply's row count */
	char      lasterr[200];
};

static uint64_t
now_ns(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static uint64_t
rnd(struct conn *c)
{
	c->rng ^= c->rng << 13;
	c->rng ^= c->rng >> 7;
	c->rng ^= c->rng << 17;
	return c->rng;
}

/* The next reply line, NUL-terminated in place: 0, or -1 when the
 * connection closed or a line overran the buffer. */
static int
rd_line(struct conn *c, char **line)
{
	char *nl;
	ssize_t n;

	for (;;) {
		nl = memchr(c->buf + c->off, '\n', c->have - c->off);
		if (nl != NULL) {
			*nl = '\0';
			*line = c->buf + c->off;
			c->off = (size_t)(nl - c->buf) + 1;
			return 0;
		}
		if (c->off > 0) {
			memmove(c->buf, c->buf + c->off, c->have - c->off);
			c->have -= c->off;
			c->off = 0;
		}
		if (c->have == sizeof c->buf)
			return -1;
		n = read(c->fd, c->buf + c->have, sizeof c->buf - c->have);
		if (n <= 0)
			return -1;
		c->have += (size_t)n;
	}
}

/* Send one request and read to its done or err line: 0 done (c->done
 * holds its row count), 1 an error reply, -1 the connection failed. */
static int
q(struct conn *c, const char *json)
{
	size_t n = strlen(json), w = 0;
	ssize_t k;
	char *l;

	while (w < n) {
		if ((k = write(c->fd, json + w, n - w)) <= 0)
			return -1;
		w += (size_t)k;
	}
	for (;;) {
		if (rd_line(c, &l) != 0)
			return -1;
		if (strncmp(l, "{\"done\"", 7) == 0) {
			c->done = strtol(l + 8, NULL, 10);
			return 0;
		}
		if (strncmp(l, "{\"err\"", 6) == 0) {
			snprintf(c->lasterr, sizeof c->lasterr, "%s", l);
			return 1;
		}
	}
}

static int
connect_one(struct conn *c)
{
	struct sockaddr_in a;
	char *l;
	int one = 1;

	if ((c->fd = socket(AF_INET, SOCK_STREAM, 0)) < 0)
		return -1;
	memset(&a, 0, sizeof a);
	a.sin_family = AF_INET;
	a.sin_port = htons((uint16_t)g_port);
	a.sin_addr.s_addr = htonl(0x7f000001);
	if (connect(c->fd, (struct sockaddr *)&a, sizeof a) != 0)
		return -1;
	(void)setsockopt(c->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
	return rd_line(c, &l);           /* the banner */
}

/* Record one operation's latency: a reservoir sample of LATCAP. */
static void
record(struct conn *c, int s, uint64_t t0)
{
	uint64_t us = (now_ns() - t0) / 1000, j;

	c->ops[s]++;
	if (us > UINT32_MAX)
		us = UINT32_MAX;
	if (c->nlat[s] < LATCAP) {
		c->lat[s][c->nlat[s]++] = (uint32_t)us;
		return;
	}
	if ((j = rnd(c) % c->ops[s]) < LATCAP)
		c->lat[s][j] = (uint32_t)us;
}

/* The request text of one operation of shape s. */
static void
request(struct conn *c, int s, char *m, size_t cap)
{
	int64_t k;

	switch (s) {
	case S_POINT:
		k = g_hot > 0 ? (int64_t)(rnd(c) % (uint64_t)g_hot) :
		    (int64_t)(rnd(c) % (uint64_t)g_nrows);
		snprintf(m, cap, "{\"q\":\"SELECT v, p FROM t WHERE k=?\","
		    "\"params\":[%lld]}\n", (long long)k);
		break;
	case S_RANGE:
		k = (int64_t)(rnd(c) % (uint64_t)(g_nrows - 100));
		snprintf(m, cap, "{\"q\":\"SELECT count(*), sum(v) FROM t WHERE "
		    "k BETWEEN ? AND ?\",\"params\":[%lld,%lld]}\n",
		    (long long)k, (long long)k + 99);
		break;
	case S_INSERT:
		k = c->next_ins++;
		snprintf(m, cap, "{\"q\":\"INSERT INTO t VALUES(?,?,?,?)\","
		    "\"params\":[%lld,%d,%lld,\"%0200lld\"]}\n", (long long)k,
		    (int)(k % 100), (long long)k, (long long)k);
		break;
	case S_UPDATE:
		k = (int64_t)c->id * (g_nrows / g_conns) +
		    (int64_t)(rnd(c) % (uint64_t)(g_nrows / g_conns));
		snprintf(m, cap, "{\"q\":\"UPDATE t SET v=v+1, g=? WHERE k=?\","
		    "\"params\":[%d,%lld]}\n", (int)(rnd(c) % 100), (long long)k);
		break;
	default:
		/* A mixed run deletes the rows it inserted (DELBASE ==
		 * INSBASE), so every delete removes a row that exists;
		 * otherwise the keys insert wrote, then the loaded slice. */
		if (strcmp(g_shape, "mixed") == 0 && c->del_lo < c->next_ins)
			k = c->del_lo++;
		else
			k = c->del_lo < c->ins_end ? c->del_lo++ : c->del_hi++;
		snprintf(m, cap, "{\"q\":\"DELETE FROM t WHERE k=?\","
		    "\"params\":[%lld]}\n", (long long)k);
		break;
	}
}

/* The shape of the next operation. */
static int
pick(struct conn *c)
{
	uint64_t r;

	if (strcmp(g_shape, "mixed") == 0) {
		r = rnd(c) % 100;
		return r < 50 ? S_POINT : r < 60 ? S_RANGE : r < 75 ? S_INSERT :
		    r < 92 ? S_UPDATE : S_DELETE;
	}
	if (strcmp(g_shape, "write") == 0)
		return rnd(c) % 2 ? S_INSERT : S_UPDATE;
	if (strcmp(g_shape, "rw90") == 0)
		return rnd(c) % 10 ? S_POINT : S_UPDATE;
	if (strcmp(g_shape, "point") == 0 || strcmp(g_shape, "hot") == 0)
		return S_POINT;
	if (strcmp(g_shape, "range") == 0)
		return S_RANGE;
	if (strcmp(g_shape, "insert") == 0)
		return S_INSERT;
	if (strcmp(g_shape, "update") == 0)
		return S_UPDATE;
	return S_DELETE;
}

static void *
worker(void *arg)
{
	struct conn *c = arg;
	char m[1024];
	uint64_t t0;
	int s, rc;

	if (connect_one(c) != 0) {
		fprintf(stderr, "conn %d: connect failed\n", c->id);
		return NULL;
	}
	while (!g_stop) {
		s = pick(c);
		request(c, s, m, sizeof m);
		t0 = now_ns();
		c->done = -1;
		if ((rc = q(c, m)) < 0) {
			g_stop = 1;
			break;
		}
		if (rc != 0)
			c->errs[s]++;
		else if ((s == S_DELETE || s == S_UPDATE) && c->done == 0)
			c->noop[s]++;        /* matched no row: not a write */
		else
			record(c, s, t0);
	}
	close(c->fd);
	return NULL;
}

/* Print the server's SHOW STORAGE row, tagged `when`.  0, or -1 if the
 * server could not be asked. */
static int
storage(const char *when)
{
	struct conn *c = calloc(1, sizeof *c);
	long long nursery = -1, runs = -1, flushes = -1;
	const char *msg = "{\"q\":\"SHOW STORAGE\"}\n";
	size_t w = 0;
	ssize_t k;
	char *l;
	int rc = -1;

	if (c == NULL || connect_one(c) != 0)
		goto out;
	while (w < strlen(msg)) {
		if ((k = write(c->fd, msg + w, strlen(msg) - w)) <= 0)
			goto out;
		w += (size_t)k;
	}
	while (rd_line(c, &l) == 0) {
		if (strncmp(l, "{\"row\":[", 8) == 0)
			(void)sscanf(l + 8, "%lld,%lld,%lld", &nursery, &runs,
			    &flushes);
		if (strncmp(l, "{\"done\"", 7) == 0 ||
		    strncmp(l, "{\"err\"", 6) == 0)
			break;
	}
	printf("storage %s nursery %lld runs %lld flushes %lld\n", when,
	    nursery, runs, flushes);
	rc = nursery >= 0 ? 0 : -1;
out:
	if (c != NULL && c->fd > 0)
		close(c->fd);
	free(c);
	return rc;
}

/* Create the table and its index, and insert NROWS rows. */
static int
load(void)
{
	struct conn *c = calloc(1, sizeof *c);
	char m[4096];
	int64_t i, j, x;
	int n, rc;

	if (c == NULL || connect_one(c) != 0)
		return 1;
	rc = q(c, "{\"q\":\"CREATE TABLE t(k INTEGER PRIMARY KEY, g INTEGER, "
	    "v INTEGER, p TEXT)\"}\n");
	rc |= q(c, "{\"q\":\"CREATE INDEX t_g ON t(g)\"}\n");
	for (i = 0; i < g_nrows && rc == 0; i += 1000) {
		rc |= q(c, "{\"q\":\"BEGIN\"}\n");
		for (j = i; j < i + 1000 && rc == 0; j += 8) {
			n = snprintf(m, sizeof m, "{\"q\":\"INSERT INTO t VALUES");
			for (x = j; x < j + 8; x++)
				n += snprintf(m + n, sizeof m - (size_t)n,
				    "%s(?,?,?,?)", x > j ? "," : "");
			n += snprintf(m + n, sizeof m - (size_t)n, "\",\"params\":[");
			for (x = j; x < j + 8; x++)
				n += snprintf(m + n, sizeof m - (size_t)n,
				    "%s%lld,%d,%lld,\"%0200lld\"", x > j ? "," : "",
				    (long long)x, (int)(x % 100), (long long)x,
				    (long long)x);
			(void)snprintf(m + n, sizeof m - (size_t)n, "]}\n");
			rc |= q(c, m);
		}
		rc |= q(c, "{\"q\":\"COMMIT\"}\n");
	}
	if (rc != 0)
		fprintf(stderr, "load: %s\n", c->lasterr);
	close(c->fd);
	free(c);
	return rc != 0;
}

static int
cmpu(const void *a, const void *b)
{
	uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;

	return x < y ? -1 : x > y;
}

/* Print shape s's line, merging every connection's counts and samples. */
static void
report(struct conn *cs, int s, double secs)
{
	uint64_t ops = 0, errs = 0, noop = 0;
	size_t n = 0, k = 0;
	uint32_t *all;
	int i;

	for (i = 0; i < g_conns; i++) {
		ops += cs[i].ops[s];
		errs += cs[i].errs[s];
		noop += cs[i].noop[s];
		n += cs[i].nlat[s];
	}
	if (ops == 0 && errs == 0 && noop == 0)
		return;
	if ((all = malloc((n + 1) * sizeof *all)) == NULL)
		return;
	for (i = 0; i < g_conns; i++) {
		memcpy(all + k, cs[i].lat[s], cs[i].nlat[s] * sizeof *all);
		k += cs[i].nlat[s];
	}
	qsort(all, n, sizeof *all, cmpu);
	printf("%-6s ops %9llu  %9.0f/s  p50 %6u us  p99 %7u us  p999 %7u us  "
	    "errs %llu noop %llu\n", g_name[s], (unsigned long long)ops,
	    (double)ops / secs, n ? all[n / 2] : 0, n ? all[n * 99 / 100] : 0,
	    n ? all[n * 999 / 1000] : 0,
	    (unsigned long long)errs, (unsigned long long)noop);
	free(all);
}

/* Set connection i's generator and key spaces (see the header). */
static int
conn_init(struct conn *c, int i, uint64_t seed)
{
	const char *e;
	int64_t ib, db, dn;
	int s;

	c->id = i;
	c->rng = seed * 0x9E3779B97F4A7C15ull + (uint64_t)i * 7919u + 1u;
	for (s = 0; s < NSHAPE; s++)
		if ((c->lat[s] = calloc(LATCAP, sizeof(uint32_t))) == NULL)
			return -1;
	ib = (e = getenv("INSBASE")) != NULL ? atoll(e) : 1;
	db = (e = getenv("DELBASE")) != NULL ? atoll(e) : ib;
	dn = (e = getenv("DELN")) != NULL ? atoll(e) : 0;
	c->next_ins = ib * 1000000000000ll + (int64_t)i * 1000000000ll;
	c->del_lo = db * 1000000000000ll + (int64_t)i * 1000000000ll;
	c->ins_end = c->del_lo + dn;
	c->del_hi = (int64_t)i * (g_nrows / g_conns);
	return 0;
}

int
main(int argc, char **argv)
{
	struct conn *cs;
	pthread_t *th;
	uint64_t seed = 1, t0;
	const char *e;
	double secs;
	int i, s;

	if (argc < 5) {
		fprintf(stderr, "usage: bench_sx_concurrency PORT CONNS SECONDS "
		    "SHAPE [SEED]\n");
		return 2;
	}
	g_port = atoi(argv[1]);
	g_conns = atoi(argv[2]);
	g_secs = atoi(argv[3]);
	g_shape = argv[4];
	if (argc > 5)
		seed = strtoull(argv[5], NULL, 10);
	if ((e = getenv("NROWS")) != NULL && (g_nrows = atoll(e)) < 1000) {
		fprintf(stderr, "NROWS=%s: want 1000 or more\n", e);
		return 2;
	}
	if (strcmp(g_shape, "load") == 0)
		return load();
	if (strcmp(g_shape, "storage") == 0)
		return storage("now") != 0;
	if (strcmp(g_shape, "ping") == 0) {
		struct conn *c = calloc(1, sizeof *c);
		i = c != NULL && connect_one(c) == 0 ? 0 : 1;
		if (c != NULL && c->fd > 0)
			close(c->fd);
		free(c);
		return i;
	}
	if (strcmp(g_shape, "hot") == 0)
		g_hot = (e = getenv("HOT")) != NULL ? atoi(e) : 16;
	/* Each connection updates and deletes its own slice of the rows. */
	if (g_conns < 1 || g_conns > g_nrows) {
		fprintf(stderr, "CONNS=%s: want 1 to NROWS (%lld)\n", argv[2],
		    (long long)g_nrows);
		return 2;
	}
	if ((cs = calloc((size_t)g_conns, sizeof *cs)) == NULL ||
	    (th = calloc((size_t)g_conns, sizeof *th)) == NULL)
		return 1;
	for (i = 0; i < g_conns; i++)
		if (conn_init(&cs[i], i, seed) != 0)
			return 1;
	(void)storage("before");
	t0 = now_ns();
	for (i = 0; i < g_conns; i++)
		(void)pthread_create(&th[i], NULL, worker, &cs[i]);
	while (!g_stop && now_ns() - t0 < (uint64_t)g_secs * 1000000000ull)
		(void)usleep(100000);
	g_stop = 1;
	for (i = 0; i < g_conns; i++)
		(void)pthread_join(th[i], NULL);
	secs = (double)(now_ns() - t0) / 1e9;
	for (s = 0; s < NSHAPE; s++)
		report(cs, s, secs);
	(void)storage("after");
	for (i = 0; i < g_conns; i++)
		if (cs[i].lasterr[0] != '\0') {
			printf("last error (conn %d): %s\n", i, cs[i].lasterr);
			break;
		}
	printf("elapsed %.1f s\n", secs);
	return 0;
}
