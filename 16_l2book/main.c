/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * 16_l2book/main.c -- l2book: the venue, its self-test and its benchmark.
 *
 *	l2book [options]            run the venue (Ctrl-C to stop)
 *	l2book --self-test          start it on loopback, drive orders over
 *	                            TCP, check the reports and the market
 *	                            data, exit 0 on success
 *	l2book --bench N            N orders round-trip over loopback TCP
 *	                            per client; prints the RTT percentiles
 *	                            and the per-stage breakdown
 */
#include <arpa/inet.h>
#include <errno.h>
#include <getopt.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include "xtc_atomic.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "venue.h"
#include "xtc_inject.h"

void venue_set_ready_fd(int fd);

static void
usage(FILE *f)
{
	fprintf(f,
	    "Usage: l2book [options]\n"
	    "\n"
	    "A level-2 limit order book venue on libxtc: one stackless Isolate\n"
	    "per symbol owns its book; supervised fibers run the sessions, the\n"
	    "market data and the web console.\n"
	    "\n"
	    "  -s, --shards=N     book shards (cores), 1..8 (default 2)\n"
	    "      --fiber-loops=L  loops (threads) for the session fibers, 1..64 (default 2)\n"
	    "  -y, --symbols=L    comma list (default AAPL,MSFT,NVDA,AMZN,GOOG,META,TSLA,SPY)\n"
	    "  -p, --oe-port=P    order entry TCP port (default 9000; 0 = off)\n"
	    "  -m, --md-port=P    market data TCP port (default 9001; 0 = off)\n"
	    "  -w, --web-port=P   web console HTTP port (default 8080; 0 = off)\n"
	    "  -r, --web-root=D   static files for the console (default ./web)\n"
	    "  -f, --flow         run the built-in market maker + noise flow\n"
	    "      --rate=R       flow commands/s per symbol (default 200)\n"
	    "      --ref=TICKS    reference price in cents (default 10000)\n"
	    "      --spin-us=U    busy-poll before parking: a shard for its next command,\n"
	    "                     a session for its report; 0 = park at once (default\n"
	    "                     50 with a CPU for every shard and fiber loop, else 0)\n"
	    "      --self-test    run the end-to-end self-test and exit\n"
	    "      --bench=N      loopback round-trip benchmark, N orders/client\n"
	    "      --clients=C    bench clients, 1..64, one symbol each (default 4)\n"
	    "      --help         show this help and exit\n");
}

/* ---- the self-test and bench client (plain threads, blocking TCP) -- */

static int g_oe_port;
static int g_ready_rd = -1;

/* How long the self-test waits for what must happen.  Only a failure takes
 * this long, so it is far more than a slow host needs. */
#define WAIT_MS		30000
#define WAIT_NS		(WAIT_MS * 1000000ull)

static uint64_t
mono_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

/* Block until the venue's boot fiber says the listeners are up. */
static void
wait_ready(void)
{
	char x;
	struct pollfd p = { g_ready_rd, POLLIN, 0 };
	if (g_ready_rd >= 0 && poll(&p, 1, WAIT_MS) > 0 &&
	    read(g_ready_rd, &x, 1) != 1)
		fprintf(stderr, "l2book: ready pipe\n");
}

/* Connect to port, with the TCP option opt on from the start (0: none). */
static int
dial_with(int port, int opt)
{
	struct sockaddr_in a;
	int fd = socket(AF_INET, SOCK_STREAM, 0), one = 1;
	memset(&a, 0, sizeof a);
	a.sin_family = AF_INET;
	a.sin_port = htons((uint16_t)port);
	a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	if (fd < 0 || (opt != 0 && setsockopt(fd, IPPROTO_TCP, opt, &one,
	    sizeof one) != 0) ||
	    connect(fd, (struct sockaddr *)&a, sizeof a) != 0) {
		if (fd >= 0)
			close(fd);
		return -1;
	}
	(void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
	return fd;
}

static int
dial(int port)
{
	return dial_with(port, 0);
}

static int
xwrite(int fd, const void *b, size_t n)
{
	size_t off = 0;
	while (off < n) {
		ssize_t r = write(fd, (const char *)b + off, n - off);
		if (r <= 0)
			return -1;
		off += (size_t)r;
	}
	return 0;
}

static int
xread(int fd, void *b, size_t n)
{
	size_t off = 0;
	while (off < n) {
		struct pollfd p = { fd, POLLIN, 0 };
		ssize_t r;
		if (poll(&p, 1, WAIT_MS) <= 0)
			return -1;
		r = read(fd, (char *)b + off, n - off);
		if (r <= 0)
			return -1;
		off += (size_t)r;
	}
	return 0;
}

static unsigned char *
p64(unsigned char *p, uint64_t v)
{
	int i;
	for (i = 0; i < 8; i++)
		*p++ = (unsigned char)(v >> (8 * i));
	return p;
}

static uint64_t
g64(const unsigned char *p)
{
	uint64_t v = 0;
	int i;
	for (i = 7; i >= 0; i--)
		v = (v << 8) | p[i];
	return v;
}

static int
send_rec(int fd, const unsigned char *rec, uint32_t n)
{
	unsigned char b[300];
	b[0] = (unsigned char)n;
	b[1] = (unsigned char)(n >> 8);
	b[2] = (unsigned char)(n >> 16);
	b[3] = (unsigned char)(n >> 24);
	memcpy(b + 4, rec, n);
	return xwrite(fd, b, 4 + n);
}

/* One reply frame into rec; returns its length or -1. */
static int
recv_rec(int fd, unsigned char *rec, size_t cap)
{
	unsigned char h[4];
	uint32_t n;
	if (xread(fd, h, 4) != 0)
		return -1;
	n = (uint32_t)h[0] | (uint32_t)h[1] << 8 | (uint32_t)h[2] << 16 |
	    (uint32_t)h[3] << 24;
	if (n > cap || xread(fd, rec, n) != 0)
		return -1;
	return (int)n;
}

static int
login(int fd, uint32_t account)
{
	unsigned char r[21] = { 'L' };
	r[1] = (unsigned char)account;
	r[2] = (unsigned char)(account >> 8);
	r[3] = (unsigned char)(account >> 16);
	r[4] = (unsigned char)(account >> 24);
	return send_rec(fd, r, sizeof r);
}

/* An order as the wire carries it (PROTOCOL.md, 'O'). */
struct oe {
	uint64_t cid, oco;
	uint16_t sym;
	uint8_t side, type, tif;
	int64_t price, stop, qty, display;
};

static int
send_order(int fd, struct oe o)
{
	unsigned char r[1 + 8 + 2 + 6 + 5 * 8 + 8 + 8], *p = r;
	memset(r, 0, sizeof r);
	*p++ = 'O';
	p = p64(p, o.cid);
	*p++ = (unsigned char)o.sym;
	*p++ = (unsigned char)(o.sym >> 8);
	*p++ = o.side;
	*p++ = o.type;
	*p++ = o.tif;
	p += 3;			/* stp, flags, peg */
	p = p64(p, (uint64_t)o.price);
	p = p64(p, (uint64_t)o.stop);
	p = p64(p, (uint64_t)o.qty);
	p = p64(p, (uint64_t)o.display);
	p += 8;			/* peg_offset */
	(void)p64(p, o.oco);
	return send_rec(fd, r, sizeof r);
}

static int
order(int fd, uint64_t cid, uint16_t sym, int side, int type, int tif,
    int64_t price, int64_t qty)
{
	return send_order(fd, (struct oe){ .cid = cid, .sym = sym,
	    .side = (uint8_t)side, .type = (uint8_t)type, .tif = (uint8_t)tif,
	    .price = price, .qty = qty });
}

static int
cancel(int fd, uint64_t cid, uint16_t sym)
{
	unsigned char r[11] = { 'X' };
	p64(r + 1, cid);
	r[9] = (unsigned char)sym;
	r[10] = (unsigned char)(sym >> 8);
	return send_rec(fd, r, sizeof r);
}

/*
 * The busy-poll a run uses: what --spin-us said (given_ns >= 0), or by
 * default 50 us when the process has a CPU for every shard and every
 * fiber loop, and none when it has fewer.  A thread that busy-polls
 * holds a CPU, a shard for its next command and a fiber loop for a
 * session's report (fibers.c, session_await); short of CPUs, the
 * thread that polls is in the way of the one it is waiting for.
 */
static int64_t
spin_ns_for(const venue_opts_t *o, int64_t given_ns, int ncpus)
{
	if (given_ns >= 0)
		return given_ns;
	return ncpus >= o->shards + o->fiber_loops ? 50000 : 0;
}

static int g_shards = 2;	/* the shard count the run started with */
static const venue_opts_t *g_vopts;	/* the options it started with */
static int64_t g_spin_arg = -1;	/* --spin-us in ns; -1: not given */
static int failures;
#define T(c) do { if (!(c)) { fprintf(stderr, "  self-test FAIL %s:%d: %s\n", \
	__func__, __LINE__, #c); failures++; goto done; } } while (0)

/* Wait for a reply of type `want` for client id cid (skipping others). */
static int
expect(int fd, char want, uint64_t cid, unsigned char *rec)
{
	int i;
	for (i = 0; i < 64; i++) {
		int n = recv_rec(fd, rec, 256);
		if (n < 0)
			return -1;
		if (rec[0] == want && (cid == 0 || g64(rec + 1) == cid))
			return n;
	}
	return -1;
}

/* Collect one `want` reply for each client id base..base+n-1, in any
 * order (a session with orders on several shards' books gets their
 * reports in whatever order the shards ran).  qty > 0: an 'E' must
 * report that fill quantity.  0 when every id was seen. */
static int
expect_all(int fd, char want, uint64_t base, int n, uint64_t qty)
{
	unsigned char rec[256], seen[64];
	int got = 0, i;
	if (n > 64)
		return -1;
	memset(seen, 0, sizeof seen);
	for (i = 0; i < 64 * n && got < n; i++) {
		uint64_t id;
		if (recv_rec(fd, rec, sizeof rec) < 0)
			return -1;
		id = g64(rec + 1);
		if (rec[0] != want || id < base || id >= base + (uint64_t)n ||
		    seen[id - base])
			continue;
		if (qty > 0 && g64(rec + 20) != qty)
			return -1;
		seen[id - base] = 1;
		got++;
	}
	return got == n ? 0 : -1;
}

/* Read what the venue has sent; 1 if it then closes the connection, 0 if
 * 3 seconds pass without a byte. */
static int
closed_by_venue(int fd)
{
	struct pollfd p = { fd, POLLIN, 0 };
	char x[4096];
	while (poll(&p, 1, WAIT_MS) == 1)
		if (read(fd, x, sizeof x) <= 0)
			return 1;
	return 0;
}

/* Log in as `account` on a connection of its own, try to cancel order
 * (1, symbol 0), and return 1 if the venue's answer is to close. */
static int
login_refused(uint32_t account)
{
	struct pollfd p = { dial(g_oe_port), POLLIN, 0 };
	char x;
	int closed = 0;

	if (p.fd < 0)
		return 0;
	if (login(p.fd, account) == 0) {
		(void)cancel(p.fd, 1, 0);
		/* A close with the cancel unread is a reset. */
		closed = poll(&p, 1, WAIT_MS) == 1 && read(p.fd, &x, 1) <= 0;
	}
	close(p.fd);
	return closed;
}

/* Count the times that an injection point is reached, in *user. */
static void
count_it(const char *name, void *user)
{
	(void)name;
	(void)xtc_atomic_fetch_add_i32((int *)user, 1, xtc_mo_seq_cst);
}

/* The self-test's loss of cancel-alls, or of the answers to them
 * (venue.c): how many, so far. */
static int g_lost;

/* Lose every cancel-all from now on. */
static int
lose_cancel_alls(void)
{
	xtc_atomic_store_i32(&g_lost, 0, xtc_mo_seq_cst);
	return xtc_inject_attach("l2book.cancel_all.lost", count_it, &g_lost);
}

/* The commands all books have done. */
static uint64_t
commands_done(void)
{
	uint64_t n = 0;
	int i;
	for (i = 0; i < venue_nsyms(); i++)
		n += xtc_atomic_load_u64(&venue_sym_stats(i)->commands,
		    xtc_mo_seq_cst);
	return n;
}

/* Wait until n are lost; 0, or -1 when they are not. */
static int
wait_lost(int n)
{
	uint64_t until = mono_ns() + WAIT_NS;
	while (xtc_atomic_load_i32(&g_lost, xtc_mo_seq_cst) < n) {
		if (mono_ns() > until)
			return -1;
		(void)usleep(1000);
	}
	return 0;
}

/* Log in as `account`, as soon as the venue lets it, and rest order cid
 * (buy 7 at 9100, symbol 0).  Returns the socket, or -1. */
static int
login_when_free(uint32_t account, uint64_t cid)
{
	unsigned char rec[256];
	uint64_t until = mono_ns() + WAIT_NS;
	int fd;
	while (mono_ns() < until) {
		if ((fd = dial(g_oe_port)) < 0)
			return -1;
		if (login(fd, account) == 0 && order(fd, cid, 0, BOOK_BUY,
		    BOOK_LIMIT, BOOK_GTC, 9100, 7) == 0 &&
		    expect(fd, 'A', cid, rec) > 0)
			return fd;
		close(fd);
		(void)usleep(1000);
	}
	return -1;
}

/* One session after another, each asking for a number: how many of n
 * get a report for their order. */
static int
assigned_sessions(int n)
{
	int i, fd;

	for (i = 0; i < n && (fd = login_when_free(0, 1)) >= 0; i++)
		close(fd);
	return i;
}

/* Read until n `want` reports came; 0, or -1 when they stop coming. */
static int
expect_n(int fd, char want, int n)
{
	unsigned char rec[256];
	while (n > 0) {
		if (recv_rec(fd, rec, sizeof rec) < 0)
			return -1;
		n -= rec[0] == want;
	}
	return 0;
}

/* Rest n sells of one share on symbol 2, client ids from base. */
static int
rest_many(int fd, uint64_t base, int n)
{
	int i, j;
	for (i = 0; i < n; i += 64) {
		for (j = i; j < i + 64; j++)
			if (order(fd, base + (uint64_t)j, 2, BOOK_SELL, BOOK_LIMIT,
			    BOOK_GTC, 10400, 1) != 0)
				return -1;
		if (expect_all(fd, 'A', base + (uint64_t)i, 64, 0) != 0)
			return -1;
	}
	return 0;
}

#define DEAF_ICEBERGS	40	/* of 1000 shares, one shown */
#define DEAF_ORDERS	1000000	/* sent before giving up */

/* FreeBSD rounds the window a client offers up to the unit of its window
 * scale, 256 bytes, so reports of 41 bytes never close it: the client's
 * kernel takes them without end.  Without TCP options there is no scale.
 * Linux has no such option, and does not need it. */
#ifdef TCP_NOOPT
#define DEAF_TCP	TCP_NOOPT
#else
#define DEAF_TCP	0
#endif

/* Times that a session's write has waited 200 ms for its client and found
 * no room (fibers.c). */
static int g_write_stuck;

/* Hold a session that has sent a cancel-all until a report did not fit in
 * its mailbox.  Runs in the session's fiber, and ends with its detach. */
static void
hold_until_lost(const char *name, void *user)
{
	xtc_mailbox_stats_t st = XTC_MAILBOX_STATS_INIT;
	(void)user;
	while (xtc_proc_mailbox_stats(xtc_self(), &st) == XTC_OK &&
	    st.drop_total == 0 && xtc_inject_has_attachment(name))
		(void)xtc_proc_sleep(1000 * 1000);
}

/* A session, account 20, that rests icebergs on symbol 3, then sends
 * orders and cancels on symbol 0 and never reads a report, until the
 * venue's write to it is stuck: two waits in a row found no room.  One can
 * be a busy host that is late to say there is some.  It sends no more than
 * the book has done, so few reports wait for it then.  Returns its socket,
 * or -1. */
static int
deaf_session(void)
{
	const uint64_t *done = &venue_sym_stats(0)->commands;
	uint64_t cid = 0, want, until;
	int fd = dial_with(g_oe_port, DEAF_TCP), i;

	if (fd < 0 || login(fd, 20) != 0)
		goto fail;
	while (cid < DEAF_ICEBERGS)
		if (send_order(fd, (struct oe){ .cid = ++cid, .sym = 3,
		    .side = BOOK_SELL, .price = 10450, .qty = 1000,
		    .display = 1 }) != 0)
			goto fail;
	while (cid < DEAF_ORDERS) {
		want = xtc_atomic_load_u64(done, xtc_mo_seq_cst) + 128;
		xtc_atomic_store_i32(&g_write_stuck, 0, xtc_mo_seq_cst);
		for (i = 0; i < 64; i++)
			if (order(fd, ++cid, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC,
			    9400, 1) != 0 || cancel(fd, cid, 0) != 0)
				goto fail;
		until = mono_ns() + WAIT_NS;
		while (xtc_atomic_load_u64(done, xtc_mo_seq_cst) < want) {
			if (xtc_atomic_load_i32(&g_write_stuck,
			    xtc_mo_seq_cst) >= 2)
				return fd;
			if (mono_ns() > until)
				goto fail;
			(void)usleep(10);
		}
	}
	fprintf(stderr, "  self-test: this kernel takes the reports of %d "
	    "orders that nobody reads\n", DEAF_ORDERS);
fail:
	if (fd >= 0)
		close(fd);
	return -1;
}

/* GET /stats on port; 1 if the reply is a whole document, one object for
 * each symbol in order. */
static int
stats_ok(int port)
{
	static const char req[] = "GET /stats HTTP/1.1\r\n\r\n";
#define Q3 "{\"p50\":%*u,\"p99\":%*u,\"p999\":%*u}"
	static const char obj[] = "{\"sym\":\"%7[A-Z]\",\"bid\":%*d,"
	    "\"ask\":%*d,\"last\":%*d,\"commands\":%*u,\"trades\":%*u,"
	    "\"volume\":%*u,\"rejects\":%*u,\"drops\":%*u,"
	    "\"match_ns\":" Q3 ",\"queue_ns\":" Q3 "}%n";
	char b[20000], *p, sym[VENUE_SYM_LEN];
	size_t n = 0;
	ssize_t r = -1;
	int fd = dial(port), i, len;

	if (fd >= 0 && xwrite(fd, req, sizeof req - 1) == 0)
		while (n < sizeof b - 1 &&
		    (r = read(fd, b + n, sizeof b - 1 - n)) > 0)
			n += (size_t)r;
	if (fd >= 0)
		close(fd);
	b[n] = '\0';
	if (r != 0 || (p = strstr(b, "\"symbols\":[")) == NULL)
		return 0;
	p += strlen("\"symbols\":[");
	for (i = 0; i < venue_nsyms(); i++) {
		len = 0;	/* set at the end of a match only */
		if (i > 0 && *p++ != ',')
			return 0;
		if (sscanf(p, obj, sym, &len) != 1 || len == 0 ||
		    strcmp(sym, venue_sym_name(i)) != 0)
			return 0;
		p += len;
	}
	return strcmp(p, "]}\n") == 0;
}

/* Ask for /stats 400 times; the number of bad replies. */
static void *
stats_reader(void *arg)
{
	intptr_t bad = 0;
	int i;
	(void)arg;
	for (i = 0; i < 400; i++)
		bad += !stats_ok(g_vopts->web_port);
	return (void *)bad;
}

/* A connection made with one descriptor left: the client's end takes it
 * and the venue cannot accept the other.  Returns the client's end once the
 * venue has tried 30 times and the limit is back, or -1.  It has three
 * listeners, and each waits 10 ms after it fails, so that takes 90 ms or
 * more: a venue that did it in less was spinning. */
static int
dial_out_of_fds(void)
{
	static int failed;
	struct rlimit was, one;
	uint64_t t0 = mono_ns();
	int fd = dup(0), c;	/* fd: the lowest free number */

	if (fd < 0 || getrlimit(RLIMIT_NOFILE, &was) != 0 ||
	    xtc_inject_attach("l2book.accept.failed", count_it, &failed) !=
	    XTC_OK)
		return -1;
	close(fd);
	one = was;
	one.rlim_cur = (rlim_t)fd + 1;
	if (setrlimit(RLIMIT_NOFILE, &one) != 0)
		return -1;
	c = dial(g_oe_port);
	while (xtc_atomic_load_i32(&failed, xtc_mo_seq_cst) < 30 &&
	    mono_ns() - t0 < WAIT_NS)
		(void)usleep(1000);
	t0 = mono_ns() - t0;
	(void)setrlimit(RLIMIT_NOFILE, &was);
	(void)xtc_inject_detach("l2book.accept.failed");
	if (c >= 0 && (t0 < 90000000 || t0 >= WAIT_NS)) {
		close(c);
		c = -1;
	}
	return c;
}

static void *
self_test(void *arg)
{
	static const venue_opts_t v22 = { .shards = 2, .fiber_loops = 2 };
	int a = -1, b = -1, md = -1, deaf = -1;
	unsigned char rec[256];
	int n, i, saw_level = 0, saw_trade = 0, burst;
	pthread_t readers[4];
	void *bad = NULL;
	uint64_t shard_cmds[VENUE_MAX_SHARDS], done;
	(void)arg;

	wait_ready();
	/* Busy-polling is the default only with a CPU for every shard and
	 * fiber loop, --spin-us wins either way, and this run got what
	 * that rule gives it. */
	T(spin_ns_for(&v22, -1, 3) == 0);
	T(spin_ns_for(&v22, -1, 4) == 50000);
	T(spin_ns_for(&v22, 0, 8) == 0);
	T(spin_ns_for(&v22, 50000, 1) == 50000);
	T(g_vopts->spin_ns == spin_ns_for(g_vopts, g_spin_arg, xtc_ncpus()));
	a = dial(g_oe_port);
	b = dial(g_oe_port);
	T(a >= 0 && b >= 0);
	T(login(a, 11) == 0 && login(b, 12) == 0);
	/* Account 11 rests a sell; 12 crosses it. */
	T(order(a, 1, 0, BOOK_SELL, BOOK_LIMIT, BOOK_GTC, 10050, 300) == 0);
	n = expect(a, 'A', 1, rec);
	T(n > 0);
	T(order(b, 7, 0, BOOK_BUY, BOOK_LIMIT, BOOK_IOC, 10050, 100) == 0);
	n = expect(b, 'E', 7, rec);
	T(n > 0 && (int64_t)g64(rec + 12) == 10050 && g64(rec + 20) == 100 &&
	    rec[28] == 'R');
	n = expect(a, 'E', 1, rec);			/* the maker's fill */
	T(n > 0 && g64(rec + 20) == 100 && rec[28] == 'A');
	/* An account has one session at a time, so a second one cannot
	 * cancel A's order; and its number is below VENUE_MAX_ACCTS. */
	T(login_refused(11));
	T(login_refused(1));
	T(login_refused(VENUE_MAX_ACCTS));
	T(login_refused((1u << 24) + 12));
	/* One login: a second one on the same connection ends it. */
	deaf = dial(g_oe_port);
	T(deaf >= 0 && login(deaf, 30) == 0 && login(deaf, 31) == 0);
	T(closed_by_venue(deaf));
	close(deaf);
	deaf = -1;
	/* A cannot cancel B's orders; A cancels its own remainder. */
	T(cancel(a, 7, 0) == 0);
	n = expect(a, 'J', 7, rec);
	T(n > 0);
	T(cancel(a, 1, 0) == 0);
	n = expect(a, 'D', 1, rec);
	T(n > 0 && g64(rec + 11) == 200);
	/* A side that is neither buy nor sell is refused, and the book
	 * goes on. */
	T(order(a, 3, 0, 255, BOOK_LIMIT, BOOK_GTC, 9990, 50) == 0);
	n = expect(a, 'J', 3, rec);
	T(n > 0 && rec[11] == BOOK_R_BAD_PRICE);
	/* Market data: a subscriber sees the snapshot of each book and
	 * later changes. */
	md = dial(g_oe_port + 1);
	T(md >= 0);
	for (i = 0; i < venue_nsyms(); i += rec[0] == 'S')
		T(recv_rec(md, rec, sizeof rec) > 0);
	T(order(a, 2, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9990, 50) == 0);
	T(expect(a, 'A', 2, rec) > 0);
	T(order(b, 8, 0, BOOK_SELL, BOOK_MARKET, BOOK_IOC, 0, 50) == 0);
	T(expect(b, 'E', 8, rec) > 0);
	for (i = 0; i < 200 && !(saw_level && saw_trade); i++) {
		n = recv_rec(md, rec, sizeof rec);
		if (n < 0)
			break;
		if (rec[0] == 'B' && (int64_t)g64(rec + 4) == 9990)
			saw_level = 1;
		if (rec[0] == 'T' && (int64_t)g64(rec + 4) == 9990)
			saw_trade = 1;
	}
	T(saw_level && saw_trade);
	/* Cancel on disconnect: B rests, disconnects, the level clears. */
	T(order(b, 9, 1, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9000, 10) == 0);
	T(expect(b, 'A', 9, rec) > 0);
	close(b);
	b = -1;
	for (i = 0; i < 200; i++) {
		n = recv_rec(md, rec, sizeof rec);
		T(n > 0);
		if (rec[0] == 'B' && (int64_t)g64(rec + 4) == 9000 &&
		    g64(rec + 12) == 0)
			break;
	}
	T(i < 200);
	/* A burst on one book: the feed puts every update that is waiting
	 * into one write, and each must still arrive, in the order the
	 * book made them. */
	for (i = 0; i < 32; i++)
		T(order(a, 300 + (uint64_t)i, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC,
		    9900 - i, 10) == 0);
	T(expect_all(a, 'A', 300, 32, 0) == 0);
	for (i = 0, burst = 0; i < 400 && burst < 32; i++) {
		n = recv_rec(md, rec, sizeof rec);
		T(n > 0);
		if (rec[0] == 'B' && rec[1] == 0 && rec[2] == 0 &&
		    (int64_t)g64(rec + 4) <= 9900 &&
		    (int64_t)g64(rec + 4) > 9900 - 32) {
			T((int64_t)g64(rec + 4) == 9900 - burst);
			burst++;
		}
	}
	T(burst == 32);
	/* Every symbol, so every shard: A rests a sell on each book, B
	 * crosses each, all sent before any reply is read, so the books on
	 * different shards run at the same time; every fill comes back to
	 * the session that sent the order. */
	b = dial(g_oe_port);
	T(b >= 0 && login(b, 13) == 0);
	for (i = 0; i < venue_nsyms(); i++)
		T(order(a, 100 + (uint64_t)i, (uint16_t)i, BOOK_SELL, BOOK_LIMIT,
		    BOOK_GTC, 10100, 10) == 0);
	/* Books on different shards answer in any order. */
	T(expect_all(a, 'A', 100, venue_nsyms(), 0) == 0);
	for (i = 0; i < venue_nsyms(); i++)
		T(order(b, 200 + (uint64_t)i, (uint16_t)i, BOOK_BUY, BOOK_LIMIT,
		    BOOK_IOC, 10100, 10) == 0);
	T(expect_all(b, 'E', 200, venue_nsyms(), 10) == 0);
	/* A number the venue hands out comes back when its session ends. */
	T(assigned_sessions(VENUE_MAX_ACCTS) == VENUE_MAX_ACCTS);
	for (i = 0; i < VENUE_MAX_SHARDS; i++)
		shard_cmds[i] = 0;
	for (i = 0; i < venue_nsyms(); i++)
		shard_cmds[venue_sym_shard(i)] +=
		    xtc_atomic_load_u64(&venue_sym_stats(i)->commands,
		        xtc_mo_seq_cst);
	for (i = 0; i < g_shards; i++)
		T(shard_cmds[i] > 0);
	/* One command that fills 5120 orders, then one that cancels 5120:
	 * every fill and every cancel is reported, to each side. */
	T(rest_many(a, 10000, 5120) == 0);
	T(order(b, 250, 2, BOOK_BUY, BOOK_LIMIT, BOOK_IOC, 10400, 5120) == 0);
	T(expect_n(b, 'E', 5120) == 0 && expect_n(a, 'E', 5120) == 0);
	T(rest_many(a, 20000, 5120) == 0);
	T(send_rec(a, (const unsigned char *)"C", 1) == 0);
	T(expect_n(a, 'D', 5120) == 0);
	/* 2048 stop-limits above the last trade, which one trade fires, and
	 * 2048 orders that cancel one another, which one cancel takes out.
	 * A shard's stack is small: neither may need more of it. */
	for (i = 1; i <= 2048; i++) {
		T(send_order(a, (struct oe){ .cid = 70000 + (uint64_t)i, .sym = 4,
		    .type = BOOK_STOP_LIMIT, .price = 10200, .stop = 10200,
		    .qty = 1 }) == 0);
		T(send_order(a, (struct oe){ .cid = 80000 + (uint64_t)i, .sym = 5,
		    .price = 9000, .qty = 1,
		    .oco = 80001 + (uint64_t)i }) == 0);
		if (i % 64 == 0)	/* or the ring to the books fills */
			T(expect_n(a, 'A', 128) == 0);
	}
	T(order(b, 260, 4, BOOK_SELL, BOOK_LIMIT, BOOK_GTC, 10200, 1) == 0);
	T(order(b, 261, 4, BOOK_BUY, BOOK_LIMIT, BOOK_IOC, 10200, 1) == 0);
	T(expect_n(a, 'A', 2048) == 0);		/* they rest now */
	T(cancel(a, 80001, 5) == 0);
	T(expect_n(a, 'D', 2048) == 0);
	T(send_rec(a, (const unsigned char *)"C", 1) == 0);
	T(expect_n(a, 'D', 2048) == 0);
	/* A cancel-all that the books lose is sent again, and a later
	 * order waits for it: the cancel's report comes first.  A late
	 * answer to an earlier one does not stand for it. */
	T(order(a, 40000, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9100, 5) == 0);
	T(expect(a, 'A', 40000, rec) > 0);
	T(lose_cancel_alls() == XTC_OK);
	T(send_rec(a, (const unsigned char *)"C", 1) == 0);
	T(order(a, 40001, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9100, 6) == 0);
	T(wait_lost(venue_nsyms()) == 0);
	(void)xtc_inject_detach("l2book.cancel_all.lost");
	T(recv_rec(a, rec, sizeof rec) > 0 && rec[0] == 'D' &&
	    g64(rec + 1) == 40000);
	T(recv_rec(a, rec, sizeof rec) > 0 && rec[0] == 'A' &&
	    g64(rec + 1) == 40001);
	/* One that the books do, but whose answers are lost, is sent again
	 * as well.  The books answer the copies and do it once only: each
	 * time costs a walk over the orders. */
	done = commands_done();
	xtc_atomic_store_i32(&g_lost, 0, xtc_mo_seq_cst);
	T(xtc_inject_attach("l2book.cancel_all.unanswered", count_it,
	    &g_lost) == XTC_OK);
	T(send_rec(a, (const unsigned char *)"C", 1) == 0);
	T(wait_lost(3 * venue_nsyms()) == 0);
	(void)xtc_inject_detach("l2book.cancel_all.unanswered");
	T(expect(a, 'D', 40001, rec) > 0);
	/* This order waits until every book has done it. */
	T(order(a, 40004, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9100, 5) == 0);
	T(expect(a, 'A', 40004, rec) > 0);
	T(commands_done() - done == (uint64_t)venue_nsyms() + 1);
	/* The one of a session that ends is too, and until the books have
	 * done it no other session gets its number, or its order.  The
	 * connection closes at once. */
	close(a);
	a = login_when_free(11, 40002);
	T(a >= 0);
	T(lose_cancel_alls() == XTC_OK);
	T(shutdown(a, SHUT_WR) == 0 && closed_by_venue(a));
	close(a);
	a = -1;
	T(wait_lost(venue_nsyms()) == 0);
	T(login_refused(11));
	(void)xtc_inject_detach("l2book.cancel_all.lost");
	a = login_when_free(11, 40003);
	T(a >= 0 && cancel(a, 40002, 0) == 0);
	T(expect(a, 'J', 40002, rec) > 0);
	/* A client that does not read its reports holds up its own session
	 * only, also while more reports wait for it: two connections in a
	 * row are on the two loops, and both are answered. */
	close(b);
	T(xtc_inject_attach("l2book.session.write_stuck", count_it,
	    &g_write_stuck) == XTC_OK);
	deaf = deaf_session();
	(void)xtc_inject_detach("l2book.session.write_stuck");
	T(deaf >= 0);
	T(order(a, 90000, 3, BOOK_BUY, BOOK_LIMIT, BOOK_IOC, 10450, 1000) == 0);
	T(expect_n(a, 'E', 1000) == 0);
	b = dial(g_oe_port);
	T(b >= 0 && login(b, 0) == 0);
	T(order(b, 1, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9300, 1) == 0);
	T(expect(b, 'A', 1, rec) > 0);
	close(b);
	b = dial(g_oe_port);
	T(b >= 0 && login(b, 0) == 0);
	T(order(b, 1, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9300, 1) == 0);
	T(expect(b, 'A', 1, rec) > 0);
	/* The rest of its icebergs fill, one share and one report at a
	 * time, until it is too far behind.  Then it is disconnected,
	 * though it still reads nothing, and another session can have its
	 * number. */
	T(login_refused(20));
	for (i = 0, rec[0] = 0; rec[0] != 'D'; i++) {
		T(order(b, 1000 + (uint64_t)i, 3, BOOK_BUY, BOOK_LIMIT, BOOK_IOC,
		    10450, 1000) == 0);
		for (n = 0; n < 1000 && rec[0] != 'D'; n++)
			T(recv_rec(b, rec, sizeof rec) > 0);
	}
	close(b);
	b = login_when_free(20, 1);
	T(b >= 0);
	/* So is one that does read, when a command of its own makes many
	 * more reports than the session can write in time.  Some hosts can
	 * write them in time, so the session starts when it is too late. */
	T(rest_many(b, 60000, 1 << 16) == 0);
	T(xtc_inject_attach("l2book.cancel_all.sent", hold_until_lost,
	    NULL) == XTC_OK);
	n = send_rec(b, (const unsigned char *)"C", 1) == 0 &&
	    closed_by_venue(b);
	(void)xtc_inject_detach("l2book.cancel_all.sent");
	T(n);
	/* Four browsers ask for /stats at once, on both fiber loops, while
	 * the numbers in it change: each gets a whole document. */
	for (i = 0; i < 4; i++)
		T(pthread_create(&readers[i], NULL, stats_reader, NULL) == 0);
	for (i = 0; i < 4000; i++)
		if (order(a, 30000 + (uint64_t)i, (uint16_t)(i % venue_nsyms()),
		    BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9200, 1) != 0 ||
		    expect(a, 'A', 30000 + (uint64_t)i, rec) < 0)
			break;
	T(i == 4000);
	for (i = 0; i < 4; i++) {
		T(pthread_join(readers[i], &bad) == 0);
		T(bad == NULL);
	}
	/* Out of descriptors, the listener waits; it does not spin, and it
	 * accepts the connection when it can.  Not under valgrind: its
	 * accept() takes a connection over the limit and drops it. */
	if (getenv("XTC_UNDER_VALGRIND") == NULL) {
		close(b);
		b = dial_out_of_fds();
		T(b >= 0);
		T(login(b, 0) == 0);
		T(order(b, 1, 0, BOOK_BUY, BOOK_LIMIT, BOOK_GTC, 9300, 1) == 0);
		T(expect(b, 'A', 1, rec) > 0);
	}
	fprintf(stderr, "  self-test: order entry, fills both sides, "
	    "ownership, cancel, market data, cancel-on-disconnect, every "
	    "symbol on %d shard(s): OK\n", g_shards);
done:
	if (a >= 0)
		close(a);
	if (b >= 0)
		close(b);
	if (md >= 0)
		close(md);
	if (deaf >= 0)
		close(deaf);
	xtc_tnt_stop();
	return NULL;
}

/* ---- bench: N round trips per client, over loopback TCP ------------ */

static long g_bench_n;
static int g_bench_clients = 4;
static hist_t g_rtt;
static pthread_mutex_t g_rtt_lock = PTHREAD_MUTEX_INITIALIZER;
static int g_bench_done;

struct bench_arg {
	int id;
};

static void *
bench_client(void *arg)
{
	struct bench_arg *ba = arg;
	static hist_t local[64];
	hist_t *h = &local[ba->id];
	int fd = dial(g_oe_port), sym = ba->id % venue_nsyms();
	unsigned char rec[256];
	long i;

	memset(h, 0, sizeof *h);
	if (fd < 0 || login(fd, (uint32_t)(200 + ba->id)) != 0)
		goto out;
	for (i = 0; i < g_bench_n; i++) {
		uint64_t cid = (uint64_t)i + 1, t0;
		int side = (int)(i & 1);
		/* A resting order away from the touch, then its cancel: two
		 * round trips, the cancel-heavy shape. */
		int64_t px = side == BOOK_BUY ? 9800 - (i % 50) : 10200 + (i % 50);
		t0 = mono_ns();
		if (order(fd, cid, (uint16_t)sym, side, BOOK_LIMIT, BOOK_GTC,
		    px, 100) != 0 || expect(fd, 'A', cid, rec) < 0)
			goto out;
		hist_record(h, mono_ns() - t0);
		t0 = mono_ns();
		if (cancel(fd, cid, (uint16_t)sym) != 0 ||
		    expect(fd, 'D', cid, rec) < 0)
			goto out;
		hist_record(h, mono_ns() - t0);
	}
out:
	pthread_mutex_lock(&g_rtt_lock);
	hist_merge(&g_rtt, h);
	pthread_mutex_unlock(&g_rtt_lock);
	if (fd >= 0)
		close(fd);
	if (xtc_atomic_fetch_add_i32(&g_bench_done, 1, xtc_mo_seq_cst) + 1 ==
	    g_bench_clients)
		xtc_tnt_stop();
	return NULL;
}

static void *
bench_main(void *arg)
{
	static struct bench_arg ba[64];
	pthread_t th[64];
	uint64_t t0, t1;
	int i;
	(void)arg;
	wait_ready();
	t0 = mono_ns();
	for (i = 0; i < g_bench_clients; i++) {
		ba[i].id = i;
		(void)pthread_create(&th[i], NULL, bench_client, &ba[i]);
	}
	for (i = 0; i < g_bench_clients; i++)
		(void)pthread_join(th[i], NULL);
	t1 = mono_ns();
	printf("l2book bench: %d clients x %ld order+cancel over loopback TCP, "
	    "%.0f round trips/s\n", g_bench_clients, g_bench_n,
	    (double)g_rtt.n / ((double)(t1 - t0) / 1e9));
	printf("  round trip (client send -> report read), ns: p50 %llu  "
	    "p99 %llu  p999 %llu  max %llu\n",
	    (unsigned long long)hist_q(&g_rtt, 0.50),
	    (unsigned long long)hist_q(&g_rtt, 0.99),
	    (unsigned long long)hist_q(&g_rtt, 0.999),
	    (unsigned long long)g_rtt.max);
	for (i = 0; i < venue_nsyms() && i < g_bench_clients; i++) {
		struct venue_stats *s = venue_sym_stats(i);
		printf("  %-5s queue (session -> book) p50 %llu p99 %llu | "
		    "match p50 %llu p99 %llu p999 %llu\n", venue_sym_name(i),
		    (unsigned long long)hist_q(&s->queue, 0.50),
		    (unsigned long long)hist_q(&s->queue, 0.99),
		    (unsigned long long)hist_q(&s->match, 0.50),
		    (unsigned long long)hist_q(&s->match, 0.99),
		    (unsigned long long)hist_q(&s->match, 0.999));
	}
	return NULL;
}

/* ---- main ---------------------------------------------------------- */

static void
on_signal(int sig)
{
	(void)sig;
	xtc_tnt_stop();
}

int
main(int argc, char **argv)
{
	enum { O_HELP = 1000, O_SELF, O_BENCH, O_RATE, O_REF, O_SPIN,
	    O_CLIENTS, O_FLOOPS };
	static const struct option lo[] = {
		{ "shards", required_argument, NULL, 's' },
		{ "symbols", required_argument, NULL, 'y' },
		{ "oe-port", required_argument, NULL, 'p' },
		{ "md-port", required_argument, NULL, 'm' },
		{ "web-port", required_argument, NULL, 'w' },
		{ "web-root", required_argument, NULL, 'r' },
		{ "flow", no_argument, NULL, 'f' },
		{ "rate", required_argument, NULL, O_RATE },
		{ "ref", required_argument, NULL, O_REF },
		{ "spin-us", required_argument, NULL, O_SPIN },
		{ "self-test", no_argument, NULL, O_SELF },
		{ "bench", required_argument, NULL, O_BENCH },
		{ "clients", required_argument, NULL, O_CLIENTS },
		{ "fiber-loops", required_argument, NULL, O_FLOOPS },
		{ "help", no_argument, NULL, O_HELP },
		{ NULL, 0, NULL, 0 }
	};
	venue_opts_t o;
	pthread_t driver;
	int c, rc, pfd[2];

	memset(&o, 0, sizeof o);
	o.shards = 2;
	o.fiber_loops = 2;
	o.oe_port = 9000;
	o.md_port = 9001;
	o.web_port = 8080;
	o.web_root = "web";
	o.symbols = "AAPL,MSFT,NVDA,AMZN,GOOG,META,TSLA,SPY";
	o.flow_rate = 200;
	o.ref_price = 10000;
	while ((c = getopt_long(argc, argv, "s:y:p:m:w:r:f", lo, NULL)) != -1) {
		switch (c) {
		case 's': o.shards = atoi(optarg); break;
		case 'y': o.symbols = optarg; break;
		case 'p': o.oe_port = atoi(optarg); break;
		case 'm': o.md_port = atoi(optarg); break;
		case 'w': o.web_port = atoi(optarg); break;
		case 'r': o.web_root = optarg; break;
		case 'f': o.flow = 1; break;
		case O_RATE: o.flow_rate = atof(optarg); break;
		case O_REF: o.ref_price = atoll(optarg); break;
		case O_SPIN:
			g_spin_arg = atoll(optarg) * 1000;
			if (g_spin_arg < 0) {
				fprintf(stderr, "l2book: --spin-us must be 0 "
				    "or more\n");
				return 2;
			}
			break;
		case O_SELF: o.self_test = 1; break;
		case O_BENCH: o.bench_ops = atol(optarg); break;
		case O_CLIENTS: g_bench_clients = atoi(optarg); break;
		case O_FLOOPS: o.fiber_loops = atoi(optarg); break;
		case O_HELP: usage(stdout); return 0;
		default: usage(stderr); return 2;
		}
	}
	g_shards = o.shards;
	if (g_bench_clients < 1 || g_bench_clients > 64) {
		fprintf(stderr, "l2book: --clients must be 1..64\n");
		return 2;
	}
	if (o.fiber_loops < 1 || o.fiber_loops > 64) {
		fprintf(stderr, "l2book: --fiber-loops must be 1..64\n");
		return 2;
	}
	if (o.shards < 1 || o.shards > VENUE_MAX_SHARDS) {
		fprintf(stderr, "l2book: --shards must be 1..%d\n",
		    VENUE_MAX_SHARDS);
		return 2;
	}
	o.spin_ns = spin_ns_for(&o, g_spin_arg, xtc_ncpus());
	g_vopts = &o;
	if (g_spin_arg < 0 && o.spin_ns == 0)
		fprintf(stderr, "l2book: fewer CPUs than %d shards + %d fiber "
		    "loops: no busy-polling (see --spin-us)\n", o.shards,
		    o.fiber_loops);
	if (o.self_test || o.bench_ops > 0) {
		/* Ephemeral-ish ports so a test does not collide with a
		 * running venue; no flow, and the web only for the test. */
		o.oe_port = 19000 + (int)(getpid() % 2000) * 3;
		o.md_port = o.oe_port + 1;
		o.web_port = o.self_test ? o.oe_port + 2 : 0;
		o.flow = 0;
	}
	g_oe_port = o.oe_port;
	g_bench_n = o.bench_ops;
	(void)signal(SIGINT, on_signal);
	(void)signal(SIGTERM, on_signal);
	(void)signal(SIGPIPE, SIG_IGN);
	if (o.self_test || o.bench_ops > 0) {
		/* The driver waits until the venue says it is up. */
		if (pipe(pfd) != 0)
			return 1;
		g_ready_rd = pfd[0];
		venue_set_ready_fd(pfd[1]);
		if (pthread_create(&driver, NULL, o.self_test ? self_test :
		    bench_main, NULL) != 0)
			return 1;
	}
	rc = venue_main(&o);
	if (o.self_test || o.bench_ops > 0)
		(void)pthread_join(driver, NULL);
	if (o.self_test) {
		if (failures) {
			fprintf(stderr, "l2book self-test: %d failure(s)\n",
			    failures);
			return 1;
		}
		fprintf(stderr, "l2book self-test: passed\n");
	}
	return rc;
}
