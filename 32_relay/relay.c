/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/32_relay/relay.c -- a log relay built on libxtc's I/O layer
 * alone, without loops or procs.
 *
 * Some programs already have their own main loop: a game engine, a GUI
 * toolkit, a plugin host, an embedded runtime.  They cannot hand control
 * to xtc_loop_run, but they can call a poller once per frame.  xtc_io is
 * that poller: the same readiness or completion backend the loops use
 * (io_uring, epoll, kqueue, IOCP, ...), driven by the caller.
 *
 * The relay reads log lines from several producers (pipes here, sockets
 * in a real deployment), appends them to a spool file, and stops when a
 * control thread asks it to.
 *
 *   - Each producer's pipe is registered with xtc_io_reg_fd, tagged with
 *     its producer record, so an event names its producer directly.
 *   - A producer that sends more than its share in one frame is paused
 *     (xtc_io_mod_fd to WRITABLE on a pipe read end, which never fires)
 *     and resumed at the next frame, so one chatty producer cannot starve
 *     the others.
 *   - A producer that closes is unregistered (xtc_io_del_fd).
 *   - The control thread, which is not the loop's thread, wakes the poll
 *     (xtc_io_wakeup) to ask for a stop; the wake is an event of its own.
 *   - The spool is written with xtc_io_aio_submit where the backend
 *     completes file I/O itself (io_uring, kqueue AIO, IOCP), and with
 *     pwrite where it answers XTC_E_NOSYS (a readiness backend).
 *
 * Output is deterministic; exit 0 iff every check holds.  POSIX (pipes).
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "xtc.h"

#define MS (1000LL * 1000)
#define N_PROD 3
#define SHARE 4 /* lines a producer may relay per frame */

static int failures;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- the producers (threads that write their pipes) ---------------- */

struct producer {
	const char *name;
	int lines;   /* how many it writes */
	int fd[2];   /* the pipe: the relay reads fd[0] */
	int relayed; /* lines the relay took */
	int paused;  /* frames it spent paused */
	int open;    /* still registered */
	char buf[256];
	size_t have;
};

static void *
producer_thread(void *arg)
{
	struct producer *p = arg;
	char line[64];
	int i, n;

	for (i = 0; i < p->lines; i++) {
		n = snprintf(line, sizeof line, "%s %d\n", p->name, i);
		if (write(p->fd[1], line, (size_t)n) != n)
			break;
	}
	(void)close(p->fd[1]); /* end of this producer's log */
	return NULL;
}

/* ---- the spool ---------------------------------------------------- */

struct spool {
	int fd;
	int64_t off;
	int native; /* 1 once the backend took an aio write */
	int writes;
	int wakeups; /* seen while waiting for a completion */
};

/*
 * Append `len` bytes.  On a completion backend the write is submitted to
 * the poller and its completion arrives as an XTC_IO_AIO event tagged
 * with the request, which this waits for (the relay's frame is the only
 * thing running).  On a readiness backend xtc_io_aio_submit answers
 * XTC_E_NOSYS (a regular file is not pollable) and the relay writes it
 * directly.
 */
static int
spool_append(xtc_io_t *io, struct spool *s, const void *buf, size_t len)
{
	xtc_aio_t a = XTC_AIO_INIT;
	xtc_io_event_t ev[8];
	int n, i, rc;

	a.fd = s->fd;
	a.op = XTC_AIO_PWRITE;
	a.buf = (void *)(uintptr_t)buf;
	a.len = (uint32_t)len;
	a.off = s->off;
	a.tag = &a;
	rc = xtc_io_aio_submit(io, &a);
	if (rc == XTC_E_NOSYS) {
		if (pwrite(s->fd, buf, len, (off_t)s->off) != (ssize_t)len)
			return XTC_E_IO;
	} else if (rc != XTC_OK) {
		return rc;
	} else {
		s->native = 1;
		while (!a.done) {
			if ((rc = xtc_io_poll(io, ev, 8, 1000 * MS, &n)) !=
			    XTC_OK)
				return rc;
			/* Readiness events that arrive meanwhile are not
			 * lost: the registrations are level-triggered, so the
			 * next frame's poll reports them again.  A wakeup is
			 * not level-triggered, so keep it. */
			for (i = 0; i < n; i++)
				if ((ev[i].flags & XTC_IO_WAKEUP) != 0)
					s->wakeups++;
		}
		if (a.res != (int32_t)len)
			return XTC_E_IO;
	}
	s->off += (int64_t)len;
	s->writes++;
	return XTC_OK;
}

/* ---- the relay's frame -------------------------------------------- */

/*
 * Take the complete lines a producer has buffered, up to its share for
 * this frame, and append each to the spool.  Returns the number taken.
 */
static int
take_lines(xtc_io_t *io, struct spool *s, struct producer *p, int share)
{
	char *nl;
	size_t len;
	int taken = 0;

	while (taken < share &&
	    (nl = memchr(p->buf, '\n', p->have)) != NULL) {
		len = (size_t)(nl - p->buf) + 1;
		if (spool_append(io, s, p->buf, len) != XTC_OK)
			failures++;
		memmove(p->buf, p->buf + len, p->have - len);
		p->have -= len;
		p->relayed++;
		taken++;
	}
	return taken;
}

struct relay {
	xtc_io_t *io;
	struct spool spool;
	struct producer prod[N_PROD];
	int stop;   /* the control thread asked */
	int frames;
	int wakeups;
};

/* Read what is there from a producer's pipe into its buffer. */
static void
fill(struct relay *r, struct producer *p)
{
	ssize_t n = read(p->fd[0], p->buf + p->have, sizeof p->buf - p->have);

	if (n > 0) {
		p->have += (size_t)n;
		return;
	}
	if (n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK)) {
		/* Closed: relay what is left, then forget it. */
		(void)take_lines(r->io, &r->spool, p, 1 << 30);
		(void)xtc_io_del_fd(r->io, p->fd[0]);
		(void)close(p->fd[0]);
		p->open = 0;
	}
}

/*
 * One frame of the host program's loop: poll without blocking past the
 * frame's budget, serve what is ready, and resume anyone paused last
 * frame.  Returns 1 while there is anything left to do.
 */
static int
relay_frame(struct relay *r)
{
	xtc_io_event_t ev[16];
	struct producer *p;
	int n = 0, i, open = 0;

	r->frames++;
	for (i = 0; i < N_PROD; i++) {
		p = &r->prod[i];
		if (p->open && p->paused > 0 &&
		    xtc_io_mod_fd(r->io, p->fd[0], XTC_IO_READABLE, p) == XTC_OK)
			p->paused = -p->paused; /* resumed: negative = done */
	}
	if (xtc_io_poll(r->io, ev, 16, 50 * MS, &n) != XTC_OK)
		return 0;
	for (i = 0; i < n; i++) {
		if ((ev[i].flags & XTC_IO_WAKEUP) != 0) {
			r->wakeups++;
			r->stop = 1;
			continue;
		}
		p = ev[i].tag;
		if (p == NULL || !p->open)
			continue;
		fill(r, p);
		if (p->open && take_lines(r->io, &r->spool, p, SHARE) == SHARE &&
		    memchr(p->buf, '\n', p->have) != NULL) {
			/* Over its share: sit out the rest of this frame. */
			(void)xtc_io_mod_fd(r->io, p->fd[0], XTC_IO_WRITABLE, p);
			p->paused = p->paused < 0 ? 1 - p->paused : p->paused + 1;
		}
	}
	if (r->spool.wakeups > 0) {
		r->wakeups += r->spool.wakeups;
		r->spool.wakeups = 0;
		r->stop = 1;
	}
	for (i = 0; i < N_PROD; i++)
		open += r->prod[i].open;
	return open > 0 || !r->stop;
}

/* The control thread: ask the relay to stop.  It is not the relay's
 * thread, so it wakes the poll.  The relay keeps going until every
 * producer has closed, so the stop may come early or late. */
static void *
control_thread(void *arg)
{
	struct relay *r = arg;

	xtc_thrd_sleep_ns(200 * MS);
	(void)xtc_io_wakeup(r->io);
	return NULL;
}

/* Read the spool back: each producer's lines must appear in the order
 * it wrote them, whatever the interleaving between producers. */
static int
spool_in_order(struct relay *r)
{
	char buf[1024], name[16];
	int next[N_PROD] = { 0 }, i, k, ok = 1;
	ssize_t n = pread(r->spool.fd, buf, sizeof buf - 1, 0);
	char *line, *save = NULL;

	if (n != (ssize_t)r->spool.off)
		return 0;
	buf[n] = '\0';
	for (line = strtok_r(buf, "\n", &save); line != NULL;
	     line = strtok_r(NULL, "\n", &save)) {
		if (sscanf(line, "%15s %d", name, &k) != 2)
			return 0;
		for (i = 0; i < N_PROD; i++)
			if (strcmp(name, r->prod[i].name) == 0)
				break;
		if (i == N_PROD || k != next[i]++)
			ok = 0;
	}
	return ok;
}

int
main(int argc, char **argv)
{
	static const char *const names[N_PROD] = { "chatty", "steady",
		"quiet" };
	static const int lines[N_PROD] = { 40, 12, 3 };
	char tmpl[] = "spool.XXXXXX";
	struct relay r;
	pthread_t tp[N_PROD], tc;
	int i, total = 0, paused_frames = 0, fl;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Relays log lines from three producers into a spool "
		       "with xtc_io driven by the caller's own loop; exits 0 "
		       "iff every check holds.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	memset(&r, 0, sizeof r);
	if (xtc_io_create(&r.io) != XTC_OK ||
	    xtc_fs_mkstemp(tmpl, &r.spool.fd) != XTC_OK) {
		fprintf(stderr, "relay: set-up failed\n");
		return 1;
	}
	(void)xtc_fs_unlink(tmpl);
	for (i = 0; i < N_PROD; i++) {
		struct producer *p = &r.prod[i];

		p->name = names[i];
		p->lines = lines[i];
		if (pipe(p->fd) != 0 ||
		    (fl = fcntl(p->fd[0], F_GETFL)) < 0 ||
		    fcntl(p->fd[0], F_SETFL, fl | O_NONBLOCK) != 0 ||
		    xtc_io_reg_fd(r.io, p->fd[0], XTC_IO_READABLE, p) != XTC_OK) {
			fprintf(stderr, "relay: producer set-up failed\n");
			return 1;
		}
		p->open = 1;
	}
	for (i = 0; i < N_PROD; i++)
		(void)pthread_create(&tp[i], NULL, producer_thread, &r.prod[i]);
	(void)pthread_create(&tc, NULL, control_thread, &r);

	/* The host program's main loop: one relay frame per iteration. */
	while (relay_frame(&r))
		continue;

	for (i = 0; i < N_PROD; i++)
		(void)pthread_join(tp[i], NULL);
	(void)pthread_join(tc, NULL);
	for (i = 0; i < N_PROD; i++) {
		printf("%s: %d of %d lines relayed\n", r.prod[i].name,
		    r.prod[i].relayed, r.prod[i].lines);
		check(r.prod[i].relayed == r.prod[i].lines, "every line relayed");
		total += r.prod[i].relayed;
		paused_frames += r.prod[i].paused != 0;
	}
	printf("spool: %d appends, %lld bytes, stop requested by a wakeup\n",
	    r.spool.writes, (long long)r.spool.off);
	fprintf(stderr, "relay: backend %s, spool writes %s, %d frames, "
			"%d producer(s) paused at least once\n",
	    xtc_io_backend_name(), r.spool.native ? "native aio" : "pwrite",
	    r.frames, paused_frames);
	check(r.spool.writes == total, "one append per line");
	check(spool_in_order(&r), "each producer's lines in order in the spool");
	check(r.wakeups >= 1, "the control thread's wakeup arrived");
	xtc_io_destroy(r.io);
	(void)xtc_fs_close(r.spool.fd);
	printf("%s\n", failures == 0 ? "OK" : "FAIL");
	return failures == 0 ? 0 : 1;
}
