/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * 16_l2book/fibers.c -- everything that blocks: sessions, market data,
 * the web console, and the flow generator, as supervised fibers.
 *
 *	The fibers run on an xtc_exec of their own (--fiber-loops, default
 *	2), beside the book shards' exec.  The listeners and the boot fiber
 *	run on loop 0; each accepted connection goes to the next loop in
 *	turn and stays there for its life, so its socket, its parks and its
 *	mailbox are one thread's.  A book answers a session with xtc_send
 *	to the session's pid, which names the session's loop process-wide
 *	(through libxtc 2.1 a pid named an exec SLOT, so a book's reply to a
 *	fiber on a second exec reached the same slot of the book's own exec;
 *	this example ran its fibers on one standalone loop until 2.2 fixed
 *	it).  A session fiber does a recv, a decode and a ring push per
 *	command; the matching runs on the shards.  Each connection is one
 *	xtc_proc: straight-line code that reads a frame, sends a command to
 *	a book Isolate, and parks on xtc_proc_wait_fd -- which returns on
 *	socket readiness OR on a message in the proc's mailbox, so the same
 *	fiber writes back the execution reports the book sends it.  A
 *	listener per port accepts and spawns connection fibers under a
 *	simple_one_for_one supervisor; a crash in one session takes down
 *	that session only.
 */
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include "xtc_atomic.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "venue.h"
#include "xtc_exec.h"
#include "xtc_inject.h"
#include "xtc_loop.h"
#include "xtc_net.h"
#include "xtc_orc.h"


int venue_stopping;

static xtc_exec_t *g_exec;
static xtc_loop_t *g_loop;		/* loop 0: listeners, boot, stopper */
static pthread_t g_loop_thread;
static unsigned g_next_loop; /* round-robin for connections */

/* The loop the next connection runs on. */
static xtc_loop_t *
conn_loop(void)
{
	int n = xtc_exec_n_loops(g_exec);
	return xtc_exec_loop(g_exec,
	    (int)(xtc_atomic_fetch_add_u32(&g_next_loop, 1, xtc_mo_seq_cst) %
	        (unsigned)n));
}
static const venue_opts_t *g_opts;
static int g_ready_fd = -1;

/*
 * The accounts in use.  A session holds its number from login until every
 * book has confirmed that its orders are cancelled, so an order belongs to
 * one connection: the book knows its owner by this number only.
 */
#define ACCT_WEB	1u	/* the console's orders (web_order) */
#define ACCT_ASSIGNED	100u	/* the numbers from here up are handed out */
static int32_t g_acct_used[VENUE_MAX_ACCTS] = { [ACCT_WEB] = 1 };

/* Take account `want`, or any free one if it is 0.  Returns the number,
 * or 0 when it is out of range or in use (or none is free). */
static uint32_t
acct_take(uint32_t want)
{
	uint32_t a = want != 0 ? want : ACCT_ASSIGNED;

	for (; a < VENUE_MAX_ACCTS; a++) {
		int32_t unused = 0;
		if (xtc_atomic_cas_i32(&g_acct_used[a], &unused, 1,
		    xtc_mo_seq_cst, xtc_mo_seq_cst))
			return a;
		if (want != 0)
			break;
	}
	return 0;
}

int64_t venue_sym_best(int i, int side);
int64_t venue_sym_last(int i);

/* ---- small socket helpers (non-blocking fds, parked in fibers) ----- */

/* Did a report not fit in this session's mailbox?  The client would
 * never learn of it, so its session ends, and its orders with it. */
static int
session_lost_mail(void)
{
	xtc_mailbox_stats_t st = XTC_MAILBOX_STATS_INIT;
	return xtc_proc_mailbox_stats(xtc_self(), &st) != XTC_OK ||
	    st.drop_total != 0;
}

/* Write all n bytes, or return -1.  A session's write gives up when the
 * client is too far behind: one that reads nothing would keep it here. */
static int
write_all(int fd, const void *buf, size_t n, int is_session)
{
	size_t off = 0;
	while (off < n) {
		ssize_t r = send(fd, (const char *)buf + off, n - off,
		    MSG_NOSIGNAL);
		if (r > 0) {
			off += (size_t)r;
			continue;
		}
		if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
			uint32_t rev = 0;
			if (xtc_atomic_load_i32(&venue_stopping,
			        xtc_mo_seq_cst))
				return -1;
			/* Not woken by mail: the books keep sending reports
			 * while the client reads none, and a wait that each
			 * one ends at once would hold the whole loop. */
			(void)xtc_proc_wait_fd(fd,
			    XTC_IO_WRITABLE | XTC_WAIT_FD_ONLY,
			    200LL * 1000 * 1000, &rev);
			/* The self-test waits for this. */
			if (is_session && (rev & XTC_WAIT_TIMEOUT) != 0)
				XTC_INJECTION_POINT("l2book.session.write_stuck");
			if (is_session && session_lost_mail())
				return -1;
			continue;
		}
		if (r < 0 && errno == EINTR)
			continue;
		return -1;
	}
	return 0;
}

static int
write_full(int fd, const void *buf, size_t n)
{
	return write_all(fd, buf, n, 0);
}

/* One length-prefixed frame (u32 LE length, then the record), to a
 * session's client. */
static int
send_frame(int fd, const void *rec, uint32_t len)
{
	unsigned char hdr[4] = { (unsigned char)len, (unsigned char)(len >> 8),
	    (unsigned char)(len >> 16), (unsigned char)(len >> 24) };
	struct iovec v[2];
	ssize_t r;
	v[0].iov_base = (void *)hdr;
	v[0].iov_len = 4;
	v[1].iov_base = (void *)rec;
	v[1].iov_len = len;
	r = writev(fd, v, 2);
	if (r == (ssize_t)(4 + len))
		return 0;
	if (r < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
		return -1;
	/* Short or would-block: finish the rest the slow way. */
	if (r < 0)
		r = 0;
	if ((size_t)r < 4) {
		if (write_all(fd, hdr + r, 4 - (size_t)r, 1) != 0)
			return -1;
		r = 0;
	} else
		r -= 4;
	return write_all(fd, (const char *)rec + r, len - (size_t)r, 1);
}

/* Little-endian field access. */
static uint64_t
le64(const unsigned char *p)
{
	uint64_t v = 0;
	int i;
	for (i = 7; i >= 0; i--)
		v = (v << 8) | p[i];
	return v;
}

static uint32_t
le32(const unsigned char *p)
{
	return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 |
	    (uint32_t)p[3] << 24;
}

static uint16_t
le16(const unsigned char *p)
{
	return (uint16_t)(p[0] | p[1] << 8);
}

static unsigned char *
put64(unsigned char *p, uint64_t v)
{
	int i;
	for (i = 0; i < 8; i++)
		*p++ = (unsigned char)(v >> (8 * i));
	return p;
}

static unsigned char *
put16(unsigned char *p, uint16_t v)
{
	*p++ = (unsigned char)v;
	*p++ = (unsigned char)(v >> 8);
	return p;
}

/* ---- the order-entry session fiber ---------------------------------- */

#define REC_MAX 256

/* Encode one execution report (PROTOCOL.md, venue to client). */
static uint32_t
encode_report(const struct venue_report *r, unsigned char *b)
{
	unsigned char *p = b;
	switch (r->kind) {
	case BOOK_EV_ACCEPTED:
		*p++ = 'A';
		p = put64(p, r->client_id);
		p = put16(p, r->symbol);
		*p++ = r->side;
		p = put64(p, (uint64_t)r->price);
		p = put64(p, (uint64_t)r->qty);
		break;
	case BOOK_EV_TRADE:
		*p++ = 'E';
		p = put64(p, r->client_id);
		p = put16(p, r->symbol);
		*p++ = r->side;
		p = put64(p, (uint64_t)r->price);
		p = put64(p, (uint64_t)r->qty);
		*p++ = r->liquidity;
		break;
	case BOOK_EV_CANCELED:
		*p++ = 'D';
		p = put64(p, r->client_id);
		p = put16(p, r->symbol);
		p = put64(p, (uint64_t)r->qty);
		*p++ = r->reason;
		break;
	case BOOK_EV_REJECTED:
		*p++ = 'J';
		p = put64(p, r->client_id);
		p = put16(p, r->symbol);
		*p++ = r->reason;
		break;
	case BOOK_EV_REDUCED:
		*p++ = 'M';
		p = put64(p, r->client_id);
		p = put16(p, r->symbol);
		p = put64(p, (uint64_t)r->qty);
		break;
	case BOOK_EV_REPLACED:
		*p++ = 'P';
		p = put64(p, r->client_id);
		p = put16(p, r->symbol);
		p = put64(p, r->other);
		break;
	default:
		return 0;	/* TRIGGERED etc.: not on the wire */
	}
	p = put64(p, r->seq);
	return (uint32_t)(p - b);
}

/* Decode one client record into a command.  Returns the tag, or 0. */
static uint16_t
decode_cmd(const unsigned char *b, uint32_t n, uint32_t account,
    struct venue_cmd *c, int *sym)
{
	memset(c, 0, sizeof *c);
	c->account = account;
	c->reply = xtc_self();
	if (n < 1)
		return 0;
	switch (b[0]) {
	case 'O':
		if (n < 1 + 8 + 2 + 6 + 5 * 8 + 8 + 8)
			return 0;
		c->client_id = le64(b + 1);
		*sym = le16(b + 9);
		c->side = b[11];
		c->type = b[12];
		c->tif = b[13];
		c->stp = b[14];
		c->flags = b[15];
		c->peg = b[16];
		c->price = (int64_t)le64(b + 17);
		c->stop = (int64_t)le64(b + 25);
		c->qty = (int64_t)le64(b + 33);
		c->display = (int64_t)le64(b + 41);
		/* peg_offset (b + 49) rides in stop for pegged orders */
		if (c->type == BOOK_PEGGED)
			c->stop = (int64_t)le64(b + 49);
		c->aux = le64(b + 57);
		return VT_ORDER;
	case 'X':
		if (n < 11)
			return 0;
		c->client_id = le64(b + 1);
		*sym = le16(b + 9);
		return VT_CANCEL;
	case 'R':
		if (n < 19)
			return 0;
		c->client_id = le64(b + 1);
		*sym = le16(b + 9);
		c->qty = (int64_t)le64(b + 11);
		return VT_REDUCE;
	case 'U':
		if (n < 35)
			return 0;
		c->client_id = le64(b + 1);
		*sym = le16(b + 9);
		c->aux = le64(b + 11);
		c->price = (int64_t)le64(b + 19);
		c->qty = (int64_t)le64(b + 27);
		return VT_REPLACE;
	case 'C':
		*sym = -1;
		return VT_CANCEL_ALL;
	}
	return 0;
}

struct session {
	int		fd;		/* -1: the client is gone */
	uint32_t	account;	/* 0: not logged in */
	uint64_t	cancel_all;	/* the number of its last cancel-all */
	uint64_t	unconfirmed;	/* the books that have not done it yet, a
					 * bit for each symbol */
};

/* Drain the mailbox: every report the books sent, written back.  Waits
 * up to wait_ns for the first.  *wrote is set when there was one. */
static int
session_drain(struct session *s, int64_t wait_ns, int *wrote)
{
	void *m;
	size_t sz;
	unsigned char rec[REC_MAX];
	int n_recv = 0;
	while (xtc_recv(&m, &sz, wait_ns) == XTC_OK) {
		const struct venue_report *r = m;
		int rc = 0;
		wait_ns = 0;
		/* Thousands can wait here: let the loop's other fibers run
		 * between them. */
		if (++n_recv % 64 == 0)
			xtc_yield();
		if (sz == sizeof *r && r->kind == VENUE_RP_CANCEL_ALL_DONE) {
			/* An earlier one's second answer may come late. */
			if (r->seq == s->cancel_all)
				s->unconfirmed &= ~(1ull << r->symbol);
		} else if (sz == sizeof *r) {
			uint32_t n = encode_report(r, rec);
			if (n > 0 && s->fd >= 0)
				rc = send_frame(s->fd, rec, n);
			*wrote = 1;
		}
		xtc_free(m);
		if (rc != 0)
			return -1;
	}
	return 0;
}

/* How long a book has to confirm a cancel-all before it is sent again. */
#define CANCEL_ALL_RESEND_NS	(200LL * 1000 * 1000)

/*
 * Cancel every order of the session's account, and return when each book
 * has confirmed it: 0, or -1 if the client is gone.  A book with a full
 * mailbox loses the command, so it is sent again until it is answered.
 * Nothing else may be sent meanwhile, or a later copy would cancel an order
 * the client sent after the cancel-all.  A copy that turns out not to have
 * been needed is harmless: a ring is first in, first out, so it is done
 * before any command that is sent once this returns.
 *
 * NB: a book that stopped after it had started would hold the session
 * here until the venue stops, since the shard drops what is sent to it
 * without a word.  None does: book_handler() never crashes or stops its
 * Isolate.
 */
static int
cancel_all(struct session *s)
{
	struct venue_cmd c;
	int i, wrote = 0;

	memset(&c, 0, sizeof c);
	c.account = s->account;
	c.reply = xtc_self();
	c.aux = ++s->cancel_all;
	for (i = 0; i < venue_nsyms(); i++)
		s->unconfirmed |= 1ull << i;
	while (s->unconfirmed != 0) {
		int64_t until, left;
		c.t_ingress = venue_now_ns();
		for (i = 0; i < venue_nsyms(); i++)
			/* A book that never started has no orders. */
			if ((s->unconfirmed >> i & 1) != 0 &&
			    venue_to_book(i, VT_CANCEL_ALL, &c) ==
			    XTC_TNT_SEND_STALE_HANDLE)
				s->unconfirmed &= ~(1ull << i);
		/* The self-test holds the session here. */
		XTC_INJECTION_POINT("l2book.cancel_all.sent");
		until = (int64_t)c.t_ingress + CANCEL_ALL_RESEND_NS;
		while (s->unconfirmed != 0 &&
		    (left = until - (int64_t)venue_now_ns()) > 0) {
			if (xtc_atomic_load_i32(&venue_stopping,
			        xtc_mo_seq_cst) ||
			    session_drain(s, left, &wrote) != 0)
				return -1;
		}
	}
	return 0;
}

/*
 * Look for the report of a command just sent, before parking.  A book
 * answers in about a microsecond.  A session that parks first pays for
 * the park twice: the book's thread makes a system call to wake this
 * loop, and this thread has to be switched back in.  So keep looking,
 * yielding between looks so the loop's other sessions run, for as long
 * as --spin-us allows (the bound the shards' own busy-poll has; 0
 * parks at once).
 *
 * The look keeps this loop's thread on a CPU, as a shard's busy-poll
 * keeps the shard's, so it pays only when every shard and every fiber
 * loop has a CPU of its own.  With fewer, the session looks on the CPU
 * the book needs to produce the report, and the venue does about half
 * the work it does with no look at all.  So --spin-us defaults to 0
 * unless the process has a CPU for every shard and every fiber loop
 * (main.c, spin_ns_for).
 *
 * NB: this loop ends because the clock moves while it yields.  Under
 * the simulator (xtc_sim) the virtual clock stands still while a fiber
 * is runnable, so the same loop there never reaches `until`.
 */
static int
session_await(struct session *s)
{
	uint64_t until = venue_now_ns() + (uint64_t)g_opts->spin_ns;
	int wrote = 0, rc;

	while ((rc = session_drain(s, 0, &wrote)) == 0 && !wrote &&
	    venue_now_ns() < until)
		xtc_yield();
	return rc;
}

struct conn_args {
	int fd;
};

/* Handle one complete client record. 0 = ok, -1 = drop the session. */
static int
session_record(struct session *s, const unsigned char *rec, uint32_t len)
{
	struct venue_cmd c;
	unsigned char out[REC_MAX];
	int sym = -1;
	uint16_t tag;

	if (rec[0] == 'L' && len >= 5) {
		if (s->account != 0)
			return -1;	/* one login */
		s->account = acct_take(le32(rec + 1));
		return s->account != 0 ? 0 : -1;
	}
	if (s->account == 0)
		return -1;		/* login first */
	tag = decode_cmd(rec, len, s->account, &c, &sym);
	if (tag == 0)
		return -1;
	if (tag == VT_CANCEL_ALL)
		return cancel_all(s);
	c.t_ingress = venue_now_ns();
	if (venue_to_book(sym, tag, &c) != XTC_TNT_SEND_OK) {
		/* The book's ring is full (or the symbol is unknown): reject
		 * here, visibly, rather than queue without bound. */
		struct venue_report rj;
		memset(&rj, 0, sizeof rj);
		rj.kind = BOOK_EV_REJECTED;
		rj.client_id = c.client_id;
		rj.symbol = (uint16_t)(sym < 0 ? 0 : sym);
		rj.reason = BOOK_R_FULL;
		return send_frame(s->fd, out, encode_report(&rj, out));
	}
	return 0;
}

static void
session_fiber(void *arg)
{
	struct conn_args *ca = arg;
	struct session s = { .fd = ca->fd };
	int fd = ca->fd;
	/* Read buffer: frames are parsed out of it as they complete. */
	unsigned char buf[8192];
	size_t have = 0;

	xtc_free(ca);
	while (!xtc_atomic_load_i32(&venue_stopping, xtc_mo_seq_cst)) {
		uint32_t rev = 0;
		ssize_t r;
		size_t off;
		int wrote = 0;

		if (session_drain(&s, 0, &wrote) != 0 || session_lost_mail())
			break;
		r = recv(fd, buf + have, sizeof buf - have, 0);
		if (r == 0)
			break;
		if (r < 0) {
			if (errno != EAGAIN && errno != EWOULDBLOCK &&
			    errno != EINTR)
				break;
			/* Park on the socket AND the mailbox: a report from a
			 * book wakes us as readily as a client byte. */
			(void)xtc_proc_wait_fd(fd, XTC_IO_READABLE,
			    500LL * 1000 * 1000, &rev);
			continue;
		}
		have += (size_t)r;
		for (off = 0; have - off >= 4; ) {
			uint32_t len = le32(buf + off);
			if (len == 0 || len > REC_MAX)
				goto out;
			if (have - off < 4 + len)
				break;
			if (session_record(&s, buf + off + 4, len) != 0)
				goto out;
			off += 4 + len;
		}
		if (off > 0) {
			memmove(buf, buf + off, have - off);
			have -= off;
			if (session_await(&s) != 0)
				break;
		}
	}
out:
	/* Cancel on disconnect.  The number is free once no book holds an
	 * order of its last holder's.  A book that is behind can take a
	 * while to say so, and the client need not hold a descriptor here
	 * until then. */
	xtc_net_close(fd);
	s.fd = -1;
	if (s.account != 0 && cancel_all(&s) == 0)
		xtc_atomic_store_i32(&g_acct_used[s.account], 0,
		    xtc_mo_seq_cst);
}

/* ---- market-data subscriber fiber (binary, port md_port) ------------ */

static uint32_t
encode_md(const struct venue_md *m, unsigned char *b)
{
	unsigned char *p = b;
	*p++ = m->kind;
	p = put16(p, m->symbol);
	switch (m->kind) {
	case 'B':
		*p++ = m->side;
		p = put64(p, (uint64_t)m->price);
		p = put64(p, (uint64_t)m->qty);
		break;
	case 'T':
		*p++ = m->side;
		p = put64(p, (uint64_t)m->price);
		p = put64(p, (uint64_t)m->qty);
		break;
	case 'H':
		*p++ = (unsigned char)m->qty;
		break;
	case 'S':
		p = put64(p, (uint64_t)m->price);	/* last trade */
		break;
	}
	p = put64(p, m->seq);
	return (uint32_t)(p - b);
}

static void
subscribe_all(int on)
{
	struct venue_cmd c;
	int i;
	memset(&c, 0, sizeof c);
	c.reply = xtc_self();
	for (i = 0; i < venue_nsyms(); i++)
		(void)venue_to_book(i, on ? VT_SUBSCRIBE : VT_UNSUBSCRIBE, &c);
}

/* The largest framed update: a 4-byte length and encode_md's 28 bytes. */
#define MD_FRAME_MAX	32

/* Frame one update at b and free its message.  Returns the frame's
 * length. */
static size_t
md_put(unsigned char *b, void *m, size_t sz)
{
	uint32_t len = 0;

	if (sz == sizeof(struct venue_md)) {
		len = encode_md(m, b + 4);
		b[0] = (unsigned char)len;
		b[1] = b[2] = b[3] = 0;
		len += 4;
	}
	xtc_free(m);
	return len;
}

static void
md_fiber(void *arg)
{
	struct conn_args *ca = arg;
	int fd = ca->fd;
	unsigned char out[8192];

	xtc_free(ca);
	subscribe_all(1);
	while (!xtc_atomic_load_i32(&venue_stopping, xtc_mo_seq_cst)) {
		void *m;
		size_t sz, n;
		int rc = xtc_recv(&m, &sz, 500LL * 1000 * 1000);
		if (rc == XTC_E_TIMEDOUT)
			continue;
		if (rc != XTC_OK)
			break;
		n = md_put(out, m, sz);
		/* The books can publish faster than one write per update can
		 * carry, and a fiber that always finds a message waiting never
		 * parks, which would keep the sessions on its loop from
		 * running at all.  So let them run first, then frame every
		 * update that is waiting and write them all at once: one
		 * system call per turn, however many updates it holds. */
		xtc_yield();
		while (n + MD_FRAME_MAX <= sizeof out &&
		    xtc_recv(&m, &sz, 0) == XTC_OK)
			n += md_put(out + n, m, sz);
		if (write_full(fd, out, n) != 0)
			break;
	}
	subscribe_all(0);
	xtc_net_close(fd);
}

/* ---- the web console: HTTP + SSE ----------------------------------- */

static const char *
mime(const char *path)
{
	size_t n = strlen(path);
	if (n > 5 && strcmp(path + n - 5, ".wasm") == 0)
		return "application/wasm";
	if (n > 3 && strcmp(path + n - 3, ".js") == 0)
		return "text/javascript";
	if (n > 4 && strcmp(path + n - 4, ".css") == 0)
		return "text/css";
	return "text/html; charset=utf-8";
}

static void
http_reply(int fd, int code, const char *type, const void *body, size_t n)
{
	char hdr[256];
	int h = snprintf(hdr, sizeof hdr, "HTTP/1.1 %d %s\r\nContent-Type: %s"
	    "\r\nContent-Length: %zu\r\nCache-Control: no-store\r\n"
	    "Connection: close\r\n\r\n", code, code == 200 ? "OK" : "Error",
	    type, n);
	if (write_full(fd, hdr, (size_t)h) == 0 && n > 0)
		(void)write_full(fd, body, n);
}

static void
serve_file(int fd, const char *rel)
{
	char path[512];
	FILE *f;
	long n;
	char *buf;
	if (strstr(rel, "..") != NULL) {
		http_reply(fd, 403, "text/plain", "no\n", 3);
		return;
	}
	snprintf(path, sizeof path, "%s/%s", g_opts->web_root ?
	    g_opts->web_root : "web", *rel ? rel : "index.html");
	f = fopen(path, "rb");	/* XTC_BLOCKING_OK: small static files */
	if (f == NULL) {
		http_reply(fd, 404, "text/plain", "not found\n", 10);
		return;
	}
	(void)fseek(f, 0, SEEK_END);
	n = ftell(f);
	(void)fseek(f, 0, SEEK_SET);
	buf = xtc_malloc((size_t)(n > 0 ? n : 1));
	if (buf != NULL && fread(buf, 1, (size_t)n, f) == (size_t)n)
		http_reply(fd, 200, mime(path), buf, (size_t)n);
	else
		http_reply(fd, 500, "text/plain", "read\n", 5);
	xtc_free(buf);
	(void)fclose(f);
}

/* The /stats document, in a buffer the caller frees (NULL: no memory).
 * The web fibers run on several threads, so each needs its own, and it is
 * a quarter of a fiber's stack. */
static char *
stats_json(size_t *len)
{
	size_t n = 0, cap = 16384;
	char *b = xtc_malloc(cap);
	int i;

	if (b == NULL)
		return NULL;
	n += (size_t)snprintf(b + n, cap - n, "{\"shards\":%d,\"symbols\":[",
	    g_opts->shards);
	for (i = 0; i < venue_nsyms() && n < cap - 512; i++) {
		struct venue_stats *s = venue_sym_stats(i);
		n += (size_t)snprintf(b + n, cap - n,
		    "%s{\"sym\":\"%s\",\"bid\":%lld,\"ask\":%lld,\"last\":%lld,"
		    "\"commands\":%llu,\"trades\":%llu,\"volume\":%llu,"
		    "\"rejects\":%llu,\"drops\":%llu,"
		    "\"match_ns\":{\"p50\":%llu,\"p99\":%llu,\"p999\":%llu},"
		    "\"queue_ns\":{\"p50\":%llu,\"p99\":%llu,\"p999\":%llu}}",
		    i ? "," : "", venue_sym_name(i),
		    (long long)venue_sym_best(i, BOOK_BUY),
		    (long long)venue_sym_best(i, BOOK_SELL),
		    (long long)venue_sym_last(i),
		    (unsigned long long)xtc_atomic_load_u64(&s->commands,
		        xtc_mo_seq_cst),
		    (unsigned long long)xtc_atomic_load_u64(&s->trades,
		        xtc_mo_seq_cst),
		    (unsigned long long)xtc_atomic_load_u64(&s->volume,
		        xtc_mo_seq_cst),
		    (unsigned long long)xtc_atomic_load_u64(&s->rejects,
		        xtc_mo_seq_cst),
		    (unsigned long long)xtc_atomic_load_u64(&s->drops,
		        xtc_mo_seq_cst),
		    (unsigned long long)hist_q(&s->match, 0.50),
		    (unsigned long long)hist_q(&s->match, 0.99),
		    (unsigned long long)hist_q(&s->match, 0.999),
		    (unsigned long long)hist_q(&s->queue, 0.50),
		    (unsigned long long)hist_q(&s->queue, 0.99),
		    (unsigned long long)hist_q(&s->queue, 0.999));
	}
	n += (size_t)snprintf(b + n, cap - n, "]}\n");
	*len = n;
	return b;
}

static int
query_get(const char *q, const char *key, char *out, size_t cap)
{
	size_t k = strlen(key);
	while (q && *q) {
		if (strncmp(q, key, k) == 0 && q[k] == '=') {
			size_t n = strcspn(q + k + 1, "& \r\n");
			if (n >= cap)
				n = cap - 1;
			memcpy(out, q + k + 1, n);
			out[n] = '\0';
			return 1;
		}
		q = strchr(q, '&');
		if (q)
			q++;
	}
	return 0;
}

/* The console's SSE stream: one fiber per browser, subscribed to the
 * symbol's book, writing each update as a JSON event. */
static void
sse_stream(int fd, int sym)
{
	static const char hdr[] = "HTTP/1.1 200 OK\r\nContent-Type: "
	    "text/event-stream\r\nCache-Control: no-store\r\n"
	    "Connection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n"
	    "retry: 1000\n\n";
	struct venue_cmd c;
	char line[256];
	int64_t last_stats = 0;

	if (write_full(fd, hdr, sizeof hdr - 1) != 0)
		return;
	memset(&c, 0, sizeof c);
	c.reply = xtc_self();
	(void)venue_to_book(sym, VT_SUBSCRIBE, &c);
	while (!xtc_atomic_load_i32(&venue_stopping, xtc_mo_seq_cst)) {
		void *m;
		size_t sz;
		int n = 0, rc = xtc_recv(&m, &sz, 250LL * 1000 * 1000);
		int64_t now = xtc_clock_mono();
		if (rc == XTC_OK) {
			const struct venue_md *u = m;
			if (sz == sizeof *u) {
				if (u->kind == 'B')
					n = snprintf(line, sizeof line,
					    "event: level\ndata: {\"s\":%u,\"p\":%lld,"
					    "\"q\":%lld,\"seq\":%llu}\n\n", u->side,
					    (long long)u->price, (long long)u->qty,
					    (unsigned long long)u->seq);
				else if (u->kind == 'T')
					n = snprintf(line, sizeof line,
					    "event: trade\ndata: {\"s\":%u,\"p\":%lld,"
					    "\"q\":%lld,\"seq\":%llu}\n\n", u->side,
					    (long long)u->price, (long long)u->qty,
					    (unsigned long long)u->seq);
				else if (u->kind == 'S')
					n = snprintf(line, sizeof line,
					    "event: book\ndata: {\"sym\":\"%s\","
					    "\"last\":%lld,\"seq\":%llu}\n\n",
					    venue_sym_name(sym), (long long)u->price,
					    (unsigned long long)u->seq);
				else if (u->kind == 'H')
					n = snprintf(line, sizeof line,
					    "event: phase\ndata: {\"phase\":%lld}\n\n",
					    (long long)u->qty);
			}
			xtc_free(m);
		} else if (rc != XTC_E_TIMEDOUT)
			break;
		if (n > 0 && write_full(fd, line, (size_t)n) != 0)
			break;
		/* As in md_fiber: a busy symbol always has an update waiting,
		 * and a fiber that never parks keeps the sessions on its loop
		 * from running at all.  Give them the loop once an update. */
		if (rc == XTC_OK)
			xtc_yield();
		if (now - last_stats > 1000LL * 1000 * 1000) {
			size_t k;
			char *js = stats_json(&k);
			int bad;
			last_stats = now;
			if (js == NULL)
				continue;
			bad = write_full(fd, "event: stats\ndata: ", 19) != 0 ||
			    write_full(fd, js, k - 1) != 0 ||
			    write_full(fd, "\n\n", 2) != 0;
			xtc_free(js);
			if (bad)
				break;
		}
	}
	(void)venue_to_book(sym, VT_UNSUBSCRIBE, &c);
}

static void
web_order(int fd, const char *q)
{
	char v[32];
	struct venue_cmd c;
	int sym;
	static uint64_t next_cid = 1;
	char body[128];
	int n;

	memset(&c, 0, sizeof c);
	c.account = ACCT_WEB;	/* the console's "you" account */
	c.reply = XTC_PID_NONE;	/* reports go to the md stream only */
	sym = query_get(q, "sym", v, sizeof v) ? venue_sym_index(v) : 0;
	c.side = (uint8_t)(query_get(q, "side", v, sizeof v) && v[0] == 's');
	c.type = (uint8_t)(query_get(q, "type", v, sizeof v) && v[0] == 'm' ?
	    BOOK_MARKET : BOOK_LIMIT);
	c.tif = (uint8_t)(query_get(q, "tif", v, sizeof v) && v[0] == 'i' ?
	    BOOK_IOC : BOOK_GTC);
	c.price = query_get(q, "price", v, sizeof v) ? atoll(v) : 0;
	c.qty = query_get(q, "qty", v, sizeof v) ? atoll(v) : 100;
	c.client_id = xtc_atomic_fetch_add_u64(&next_cid, 1, xtc_mo_seq_cst);
	c.t_ingress = venue_now_ns();
	n = snprintf(body, sizeof body, "{\"ok\":%d,\"id\":%llu}\n",
	    sym >= 0 && venue_to_book(sym, VT_ORDER, &c) == XTC_TNT_SEND_OK,
	    (unsigned long long)c.client_id);
	http_reply(fd, 200, "application/json", body, (size_t)n);
}

static void
web_fiber(void *arg)
{
	struct conn_args *ca = arg;
	int fd = ca->fd;
	char req[2048];
	size_t have = 0;
	char *path, *q;

	xtc_free(ca);
	/* Read the request line and headers. */
	while (have < sizeof req - 1) {
		ssize_t r = recv(fd, req + have, sizeof req - 1 - have, 0);
		if (r > 0) {
			have += (size_t)r;
			req[have] = '\0';
			if (strstr(req, "\r\n\r\n") != NULL)
				break;
			continue;
		}
		if (r == 0 || (errno != EAGAIN && errno != EWOULDBLOCK &&
		    errno != EINTR))
			goto out;
		{
			uint32_t rev = 0;
			if (xtc_proc_wait_fd(fd, XTC_IO_READABLE,
			        5LL * 1000 * 1000 * 1000, &rev) != XTC_OK ||
			    xtc_atomic_load_i32(&venue_stopping,
			        xtc_mo_seq_cst))
				goto out;
		}
	}
	req[have] = '\0';
	if (strncmp(req, "GET ", 4) != 0 && strncmp(req, "POST ", 5) != 0)
		goto out;
	path = strchr(req, ' ') + 1;
	path[strcspn(path, " ")] = '\0';
	q = strchr(path, '?');
	if (q)
		*q++ = '\0';
	if (strcmp(path, "/healthz") == 0)
		http_reply(fd, 200, "text/plain", "ok\n", 3);
	else if (strcmp(path, "/readyz") == 0) {
		int i, ready = venue_nsyms() > 0;
		for (i = 0; i < venue_nsyms(); i++)
			if (venue_sym_book(i) == XTC_TNT_HANDLE_NONE)
				ready = 0;
		http_reply(fd, ready ? 200 : 503, "text/plain",
		    ready ? "ready\n" : "booting\n", ready ? 6 : 8);
	} else if (strcmp(path, "/stats") == 0) {
		size_t k;
		char *js = stats_json(&k);
		if (js != NULL)
			http_reply(fd, 200, "application/json", js, k);
		else
			http_reply(fd, 500, "text/plain", "memory\n", 7);
		xtc_free(js);
	} else if (strcmp(path, "/symbols") == 0) {
		char js[2048];
		size_t n = 0;
		int i;
		n += (size_t)snprintf(js, sizeof js, "[");
		for (i = 0; i < venue_nsyms(); i++)
			n += (size_t)snprintf(js + n, sizeof js - n, "%s\"%s\"",
			    i ? "," : "", venue_sym_name(i));
		n += (size_t)snprintf(js + n, sizeof js - n, "]\n");
		http_reply(fd, 200, "application/json", js, n);
	} else if (strcmp(path, "/md") == 0) {
		char v[16];
		int sym = query_get(q, "sym", v, sizeof v) ? venue_sym_index(v) : 0;
		if (sym < 0)
			sym = 0;
		sse_stream(fd, sym);
	} else if (strcmp(path, "/order") == 0)
		web_order(fd, q);
	else
		serve_file(fd, path + 1);
out:
	xtc_net_close(fd);
}

/* ---- listeners ------------------------------------------------------ */

struct listener {
	int		fd;
	xtc_proc_fn	fiber;
	const char	*name;
	size_t		mailbox_cap;	/* a connection's; 0 = the default */
};

static struct listener g_listeners[3];
static int g_nlisteners;

static void
listener_fiber(void *arg)
{
	struct listener *l = arg;
	while (!xtc_atomic_load_i32(&venue_stopping, xtc_mo_seq_cst)) {
		int cfd;
		int rc = xtc_net_accept(l->fd, &cfd);
		if (rc == XTC_OK) {
			struct conn_args *ca = xtc_malloc(sizeof *ca);
			xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;
			xtc_tcp_opts_t t = XTC_TCP_OPTS_INIT;
			xtc_pid_t pid;
			t.nodelay = 1;
			(void)xtc_net_apply_tcp_opts(cfd, &t, NULL);
			if (ca == NULL) {
				xtc_net_close(cfd);
				continue;
			}
			ca->fd = cfd;
			po.name = l->name;
			po.mailbox_cap = l->mailbox_cap;
			if (xtc_proc_spawn(conn_loop(), l->fiber, ca, &po, &pid) !=
			    XTC_OK) {
				xtc_free(ca);
				xtc_net_close(cfd);
			}
			continue;
		}
		if (rc == XTC_E_AGAIN) {
			uint32_t rev = 0;
			(void)xtc_proc_wait_fd(l->fd, XTC_IO_READABLE,
			    200LL * 1000 * 1000, &rev);
		} else {
			/* Out of descriptors, most likely.  The connection
			 * stays in the backlog, so a wait for the socket
			 * would return at once: give one of ours time to
			 * close.  The self-test counts these. */
			XTC_INJECTION_POINT("l2book.accept.failed");
			(void)xtc_proc_sleep(10LL * 1000 * 1000);
		}
	}
	xtc_net_close(l->fd);
}

/* ---- the flow generator: a market maker and noise traders ----------- */

/* Each symbol gets one market maker (an inventory-skewed ladder around
 * a wandering mid, re-quoted every 200 ms) and a noise trader (random
 * resting and marketable orders).  They are ordinary sessions: they
 * reach the books exactly as a TCP client would, through
 * venue_to_book, and read their reports from their mailbox. */
struct flow_args {
	int sym;
};

static uint64_t
xorshift(uint64_t *s)
{
	*s ^= *s << 13;
	*s ^= *s >> 7;
	*s ^= *s << 17;
	return *s;
}

static void
flow_fiber(void *arg)
{
	struct flow_args fa = *(struct flow_args *)arg;
	uint64_t rng = 0x9e3779b97f4a7c15ull * (uint64_t)(fa.sym + 1);
	uint32_t mm = acct_take(0), noise = acct_take(0);
	int64_t mid = g_opts->ref_price > 0 ? g_opts->ref_price : 10000;
	int64_t inventory = 0;
	uint64_t cid = 1, quote_ids[10] = { 0 };
	int64_t period = g_opts->flow_rate > 0 ?
	    (int64_t)(1e9 / g_opts->flow_rate) : 5000000;
	int64_t next_quote = 0;

	xtc_free(arg);
	if (mm == 0 || noise == 0)
		return;
	while (!xtc_atomic_load_i32(&venue_stopping, xtc_mo_seq_cst)) {
		struct venue_cmd c;
		int64_t now = xtc_clock_mono();
		void *m;
		size_t sz;
		int i;

		/* Read our reports: track the maker's inventory. */
		while (xtc_recv(&m, &sz, 0) == XTC_OK) {
			const struct venue_report *r = m;
			if (sz == sizeof *r && r->kind == BOOK_EV_TRADE &&
			    r->liquidity == 'A')
				inventory += r->side == BOOK_BUY ? -r->qty : r->qty;
			xtc_free(m);
		}
		memset(&c, 0, sizeof c);
		c.reply = xtc_self();
		c.symbol = (uint16_t)fa.sym;
		if (now >= next_quote) {
			/* Re-quote: cancel the ladder, walk the mid, lean
			 * against inventory, enter 5 levels each side. */
			int64_t skew = inventory / 200;
			next_quote = now + 200LL * 1000 * 1000;
			c.account = mm;
			for (i = 0; i < 10; i++)
				if (quote_ids[i]) {
					c.client_id = quote_ids[i];
					c.t_ingress = venue_now_ns();
					(void)venue_to_book(fa.sym, VT_CANCEL, &c);
				}
			mid += (int64_t)(xorshift(&rng) % 5) - 2;
			for (i = 0; i < 10; i++) {
				int side = i < 5 ? BOOK_BUY : BOOK_SELL;
				int lvl = i % 5;
				c.client_id = cid++;
				c.side = (uint8_t)side;
				c.type = BOOK_LIMIT;
				c.tif = BOOK_GTC;
				c.qty = 100 * (1 + lvl);
				c.price = side == BOOK_BUY ? mid - 2 - lvl - skew :
				    mid + 2 + lvl - skew;
				c.t_ingress = venue_now_ns();
				quote_ids[i] = venue_to_book(fa.sym, VT_ORDER, &c) ==
				    XTC_TNT_SEND_OK ? c.client_id : 0;
			}
		}
		/* Noise: a resting order near the touch, or a marketable
		 * one (25 %), or a cancel of an old resting order. */
		c.account = noise;
		c.client_id = cid++;
		c.side = (uint8_t)(xorshift(&rng) & 1);
		c.type = BOOK_LIMIT;
		c.qty = 100 * (1 + (int64_t)(xorshift(&rng) % 3));
		if (xorshift(&rng) % 4 == 0) {
			c.tif = BOOK_IOC;
			c.price = c.side == BOOK_BUY ? mid + 10 : mid - 10;
		} else {
			c.tif = BOOK_DAY;
			c.price = c.side == BOOK_BUY ?
			    mid - 1 - (int64_t)(xorshift(&rng) % 8) :
			    mid + 1 + (int64_t)(xorshift(&rng) % 8);
		}
		c.t_ingress = venue_now_ns();
		(void)venue_to_book(fa.sym, VT_ORDER, &c);
		if (cid > 50 && xorshift(&rng) % 2 == 0) {
			c.client_id = cid - 1 - xorshift(&rng) % 40;
			c.t_ingress = venue_now_ns();
			(void)venue_to_book(fa.sym, VT_CANCEL, &c);
		}
		(void)xtc_proc_sleep(period);
	}
}

/* ---- startup -------------------------------------------------------- */

static int
listen_on(int port, xtc_proc_fn fiber, const char *name)
{
	xtc_tcp_opts_t t = XTC_TCP_OPTS_INIT;
	int fd;
	if (port <= 0)
		return 0;
	t.reuseaddr = 1;
	t.nodelay = 1;
	if (xtc_net_listen(XTC_NET_INET, "0.0.0.0", port, &t, &fd) != XTC_OK) {
		fprintf(stderr, "l2book: cannot listen on %d\n", port);
		return -1;
	}
	g_listeners[g_nlisteners].fd = fd;
	g_listeners[g_nlisteners].fiber = fiber;
	g_listeners[g_nlisteners].name = name;
	/* One command can fill, or cancel, every order in a book, faster
	 * than a session writes the reports.  What waits costs about 300
	 * bytes a report. */
	g_listeners[g_nlisteners].mailbox_cap = fiber == session_fiber ?
	    VENUE_MAX_REPORTS : 0;
	g_nlisteners++;
	return 0;
}

/* The boot fiber on the fiber exec: wait for the books, then start the
 * listeners and the flow. */
static void
boot_fiber(void *arg)
{
	int i, up;
	xtc_pid_t pid;
	(void)arg;
	do {
		(void)xtc_proc_sleep(5LL * 1000 * 1000);
		for (up = 1, i = 0; i < venue_nsyms(); i++)
			if (venue_sym_book(i) == XTC_TNT_HANDLE_NONE)
				up = 0;
	} while (!up && !xtc_atomic_load_i32(&venue_stopping, xtc_mo_seq_cst));
	for (i = 0; i < g_nlisteners; i++) {
		xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;
		po.name = "listener";
		(void)xtc_proc_spawn(g_loop, listener_fiber,
		    &g_listeners[i], &po, &pid);
	}
	if (g_opts->flow)
		for (i = 0; i < venue_nsyms(); i++) {
			struct flow_args *fa = xtc_malloc(sizeof *fa);
			xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;
			if (fa == NULL)
				continue;
			fa->sym = i;
			po.name = "flow";
			(void)xtc_proc_spawn(conn_loop(), flow_fiber, fa, &po,
			    &pid);
		}
	if (g_ready_fd >= 0) {
		char b = 'r';
		if (write(g_ready_fd, &b, 1) != 1)	/* XTC_BLOCKING_OK: 1 byte */
			fprintf(stderr, "l2book: ready pipe\n");
	}
	fprintf(stderr, "l2book: %d symbols on %d shards; order entry :%d, "
	    "market data :%d, console http://0.0.0.0:%d/\n", venue_nsyms(),
	    g_opts->shards, g_opts->oe_port, g_opts->md_port, g_opts->web_port);
}

/* Stops the fibers' exec once the venue is stopping. */
static void
stopper_fiber(void *arg)
{
	(void)arg;
	while (!xtc_atomic_load_i32(&venue_stopping, xtc_mo_seq_cst))
		(void)xtc_proc_sleep(50LL * 1000 * 1000);
	(void)xtc_exec_stop(g_exec);
}

static void *
loop_thread(void *arg)
{
	(void)arg;
	(void)xtc_exec_run(g_exec);
	return NULL;
}

void venue_set_ready_fd(int fd);
void
venue_set_ready_fd(int fd)
{
	g_ready_fd = fd;
}

int
venue_fibers_start(const venue_opts_t *opts)
{
	xtc_pid_t pid;
	xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;

	g_opts = opts;
	if (listen_on(opts->oe_port, session_fiber, "session") != 0 ||
	    listen_on(opts->md_port, md_fiber, "md") != 0 ||
	    listen_on(opts->web_port, web_fiber, "web") != 0)
		return -1;
	if (xtc_exec_create(&(xtc_exec_opts_t){
	    .size = sizeof(xtc_exec_opts_t), .n_loops = opts->fiber_loops > 0 ?
	    opts->fiber_loops : 2 }, &g_exec) != XTC_OK)
		return -1;
	/* A service: the exec runs until the stopper stops it, not until it
	 * goes idle (a venue with no connections is idle, not finished). */
	xtc_exec_set_service_mode(g_exec, 1);
	g_loop = xtc_exec_loop(g_exec, 0);
	po.name = "boot";
	if (xtc_proc_spawn(g_loop, boot_fiber, NULL, &po, &pid) != XTC_OK)
		return -1;
	po.name = "stopper";
	if (xtc_proc_spawn(g_loop, stopper_fiber, NULL, &po, &pid) != XTC_OK)
		return -1;
	if (pthread_create(&g_loop_thread, NULL, loop_thread, NULL) != 0)
		return -1;
	return 0;
}

void
venue_fibers_join(void)
{
	if (g_exec == NULL)
		return;
	(void)pthread_join(g_loop_thread, NULL);
	xtc_exec_destroy(g_exec);
	g_exec = NULL;
	g_loop = NULL;
}
