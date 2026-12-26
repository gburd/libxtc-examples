/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/30_sandbox/sandbox.c -- a document converter that runs its
 * untrusted parsers in separate OS processes.
 *
 * A document service takes uploads in formats it does not control and
 * parses them with code it did not write.  A parser that crashes on a
 * crafted file must not take the service down, and a parser that hangs
 * must not hold a connection forever.  A fiber cannot be stopped from
 * outside while it runs C code, and a fault in one corrupts the whole
 * process, so the parser runs in a child OS process instead and the
 * service talks to it over a socket.
 *
 * Part 1, the parser pool (xtc_osproc).  A forked worker serves framed
 * requests (xtc_osproc_isolated_spawn + xtc_osproc_serve); the service
 * sends one document per call (xtc_osproc_call) and parks for the reply,
 * never blocking its loop.  A document that crashes the parser kills only
 * the worker: the call fails, the service reaps the worker and learns the
 * signal (xtc_osproc_wait), answers that request with an error, and starts
 * a fresh worker for the next one.  A document that makes the parser spin
 * runs into the call's timeout; the service kills the worker
 * (xtc_osproc_signal) and replaces it.
 *
 * Part 2, an external tool (xtc_osproc_spawn with argv).  Some formats
 * are converted by a program the service did not write at all.  The
 * service runs it as an exec'd child with a control socket; the program
 * finds the socket's number in XTC_CTRL_FD, the service writes the
 * document to it and reads the result back, and the exit status says
 * whether the tool succeeded.  Here the "tool" is sh(1) running tr(1).
 *
 * Part 2b, a worker that needs a runtime inside (xtc_xproc_child_main).
 * The archive expander waits on timers and its mailbox, so it needs a
 * loop.  It runs as an xtc_osproc worker behind framed calls like the
 * parser, but its body calls xtc_xproc_child_main, which stands a
 * libxtc runtime up in the child and delivers each frame from the
 * parent to its root proc's mailbox.  The root expands an archive's
 * members side by side, a helper proc each, on the loop xtc_proc_loop
 * names, and answers with xtc_xproc_parent_send, which the parent's
 * xtc_osproc_call reads as the reply frame.
 *
 * Part 3, a thumbnailer with its own runtime (xtc_xproc).  The image
 * tier runs in a child that is a whole libxtc program: its own loop,
 * procs and mailboxes.  The service starts it by entry name
 * (xtc_xproc_spawn_entry, which re-execs this binary, so the child is a
 * fresh image with no inherited locks), sends it jobs as messages
 * (xtc_xproc_send) and gets results back as messages
 * (xtc_xproc_parent_send, delivered where xtc_xproc_recv_from said).  A
 * job carries the image by descriptor (xtc_xproc_send_fd: the file is
 * opened once, in the parent, and never named to the child), and the
 * child returns the thumbnail the same way (xtc_xproc_parent_send_fd).
 * A monitor (xtc_xproc_monitor) reports the child's end as an ordinary
 * DOWN, after every message it sent.  The child installs the crash
 * handler (xtc_crash_handler_install) and the service asks for an end
 * notice (xtc_xproc_notify_end), which comes after the last result and
 * before the DOWN; were the child to crash, the notice would come as it
 * crashed, before its core is written, and the DOWN after the core.
 *
 * Part 4, a preview renderer that lives as long as its session
 * (xtc_xproc_spawn + xtc_xproc_link).  An interactive preview keeps a
 * renderer process for one user's session.  The session proc forks it
 * (xtc_xproc_spawn: a function pointer, no re-exec, so it starts fast)
 * and LINKS to it, so a renderer crash reaches the session as an EXIT
 * message (it traps exits) with the signal decoded.  The session also
 * registers an at-exit hook (xtc_proc_at_exit) that destroys the
 * renderer, so however the session ends (it returns, or the service
 * kills it with xtc_exit_pid), its renderer process ends with it.
 *
 * Output is deterministic and exit 0 iff every check holds.  POSIX only:
 * a forked worker and a descriptor sent over a socketpair have no
 * Windows equivalent with this code (xtc_osproc's argv path and
 * xtc_xproc_spawn_entry do run there; this program is not ported).
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L /* pread, pwrite */
#endif

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/wait.h>

#include <fcntl.h>

#include "xtc.h"

#define MS (1000LL * 1000)
#define CALL_NS (500 * MS) /* a parse gets half a second */
#define REPLY_MAX 4096

static int failures;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- the children's crash ----------------------------------------- */

/*
 * Crash the calling process, as a bug in it would.  The crash is this
 * program's own doing and happens on every run, so the child first
 * gives up its core file: a demonstration should not leave one behind
 * in the directory it was run from.  A real worker keeps its core.
 */
static void
crash_on_purpose(void)
{
	struct rlimit none = { 0, 0 };

	(void)setrlimit(RLIMIT_CORE, &none);
	abort();
}

/* ---- the parser (runs in the child) ------------------------------- */

/*
 * The untrusted parser: turns "title: body" into "TITLE (n words)".  It
 * has two bugs a crafted document can reach, as real parsers do: a title
 * of "\x7f" crashes it (abort(), standing in for a wild pointer: a real
 * SIGSEGV is undefined behaviour, and a sanitizer build would catch it
 * in the child and exit instead of dying on the signal), and a title of
 * "loop" never returns.
 */
static int
parse(const void *req, size_t len, void **reply, size_t *reply_len,
    void *arg)
{
	const char *doc = req;
	const char *colon = memchr(doc, ':', len);
	size_t tlen = colon != NULL ? (size_t)(colon - doc) : len;
	size_t i, words = 0, out_cap = tlen + 32;
	char *out;

	(void)arg;
	if (tlen == 1 && doc[0] == 0x7f)
		crash_on_purpose();
	if (tlen == 4 && memcmp(doc, "loop", 4) == 0)
		for (;;)
			(void)getpid(); /* the hang */
	for (i = tlen; i < len; i++)
		if (doc[i] != ' ' && (i == tlen || doc[i - 1] == ' '))
			words++;
	/* xtc_osproc_serve frees the reply with free(). */
	if ((out = malloc(out_cap)) == NULL)
		return XTC_E_NOMEM;
	for (i = 0; i < tlen; i++)
		out[i] = (doc[i] >= 'a' && doc[i] <= 'z') ? doc[i] - 32 : doc[i];
	words -= colon != NULL; /* the title's own word */
	*reply_len = tlen + (size_t)snprintf(out + tlen, out_cap - tlen,
				 " (%zu word%s)", words, words == 1 ? "" : "s");
	*reply = out;
	return XTC_OK;
}

/* The worker's body: serve parse requests until the service closes the
 * socket.  Its return value is the worker's exit status. */
static int
worker_main(int ctrl_fd, void *arg)
{
	(void)arg;
	return xtc_osproc_serve(ctrl_fd, parse, NULL) == XTC_OK ? 0 : 1;
}

/* ---- the service (runs in the parent) ----------------------------- */

struct pool {
	xtc_loop_t *loop;
	xtc_osproc_t *worker;
	int started;  /* workers started, including replacements */
	int crashed;  /* workers that died on a document */
	int killed;   /* workers killed for running over */
};

static int
worker_start(struct pool *p)
{
	int rc = xtc_osproc_isolated_spawn("parser", worker_main, NULL,
	    &p->worker);

	if (rc == XTC_OK)
		p->started++;
	return rc;
}

/*
 * The worker failed a call.  Reap it (killing it first when it is still
 * running: it overran), say what happened, and start a replacement.
 */
static void
worker_replace(struct pool *p, int call_rc)
{
	int status = 0;

	if (xtc_err_is_timeout(call_rc) &&
	    xtc_osproc_try_wait(p->worker, &status) == XTC_E_AGAIN) {
		(void)xtc_osproc_signal(p->worker, SIGKILL);
		p->killed++;
	}
	if (xtc_osproc_wait(p->worker, &status, 2000 * MS) == XTC_OK) {
		if (WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL)
			printf("  worker killed after overrunning its time\n");
		else if (WIFSIGNALED(status)) {
			printf("  worker died on signal %s\n",
			    WTERMSIG(status) == SIGABRT ? "SIGABRT" : "other");
			p->crashed++;
		} else {
			printf("  worker exited %d\n", WEXITSTATUS(status));
		}
	}
	xtc_osproc_destroy(p->worker);
	p->worker = NULL;
	if (worker_start(p) != XTC_OK)
		printf("  could not start a replacement worker\n");
}

/* Convert one document.  Prints the result or the failure. */
static int
convert(struct pool *p, const char *doc, size_t len)
{
	void *reply = NULL;
	size_t n = 0;
	int rc;

	if (p->worker == NULL)
		return XTC_E_STATE;
	rc = xtc_osproc_call(p->worker, doc, len, &reply, &n, REPLY_MAX,
	    CALL_NS);
	if (rc == XTC_OK) {
		printf("converted: %.*s\n", (int)n, (const char *)reply);
		xtc_free(reply);
		return XTC_OK;
	}
	printf("conversion failed: %s\n",
	    xtc_err_is_timeout(rc) ? "timed out" : "the parser died");
	worker_replace(p, rc);
	return rc;
}

/*
 * Run the external converter on `doc`: spawn it with a control socket,
 * write the document, half-close, read the result until EOF, and reap.
 * The tool reads and writes the socket whose number it finds in
 * XTC_CTRL_FD; it never sees the service's other descriptors (the child
 * closes every one at or above 3 except that socket before the exec).
 */
static int
convert_external(const char *doc)
{
	char *const argv[] = { "/bin/sh", "-c",
		"tr a-z A-Z <&\"$XTC_CTRL_FD\" >&\"$XTC_CTRL_FD\"", NULL };
	xtc_osproc_opts_t o = XTC_OSPROC_OPTS_INIT;
	xtc_osproc_t *tool = NULL;
	char out[256];
	size_t got = 0;
	uint32_t rev;
	ssize_t n;
	int fd, rc, status = -1;

	o.name = "tr";
	o.argv = argv;
	o.ctrl_socket = 1;
	if ((rc = xtc_osproc_spawn(&o, &tool)) != XTC_OK)
		return rc;
	fd = xtc_osproc_ctrl_fd(tool);
	if (send(fd, doc, strlen(doc), MSG_NOSIGNAL) != (ssize_t)strlen(doc) ||
	    shutdown(fd, SHUT_WR) != 0) {
		rc = XTC_E_IO;
		goto out;
	}
	for (;;) {
		n = recv(fd, out + got, sizeof out - 1 - got, 0);
		if (n > 0 && (got += (size_t)n) < sizeof out - 1)
			continue;
		if (n == 0 || n > 0)
			break; /* EOF, or the buffer is full */
		if (errno != EAGAIN && errno != EWOULDBLOCK) {
			rc = XTC_E_IO;
			goto out;
		}
		if ((rc = xtc_proc_wait_fd(fd, XTC_IO_READABLE, CALL_NS,
			 &rev)) != XTC_OK)
			goto out;
	}
	out[got] = '\0';
	rc = xtc_osproc_wait(tool, &status, CALL_NS);
	if (rc == XTC_OK && WIFEXITED(status) && WEXITSTATUS(status) == 0)
		printf("converted by the external tool: %s", out);
	else
		rc = XTC_E_IO;
out:
	if (rc != XTC_OK) {
		(void)xtc_osproc_signal(tool, SIGKILL);
		(void)xtc_osproc_wait(tool, &status, CALL_NS);
	}
	xtc_osproc_destroy(tool);
	return rc;
}

static void thumbs(xtc_loop_t *loop);
static void previews(xtc_loop_t *loop);

/* ---- the archive expander (part 2b) ------------------------------ */

/*
 * One archive member, expanded by a helper proc of its own.  Expanding
 * takes a moment (a decompressor), which the helper waits out with
 * xtc_proc_sleep, a timer on the child's loop; then it reports the
 * member's size to the root.
 */
struct member {
	xtc_pid_t root;
	int       size;
};

struct member_done {
	char tag;                   /* 'M' */
	int  size;
};

static void
member_proc(void *arg)
{
	const struct member *m = arg;
	struct member_done d = { 'M', m->size };

	(void)xtc_proc_sleep((m->size % 7) * MS);
	(void)xtc_send(m->root, &d, sizeof d);
}

static int
is_member_done(const void *msg, size_t n, void *user)
{
	(void)user;
	return n == sizeof(struct member_done) && *(const char *)msg == 'M';
}

/*
 * The worker's root proc, inside the child's runtime.  An archive is a
 * list of member sizes ("3 5 8"), and the root expands them side by
 * side, one helper proc each.  xtc_xproc_child_main made the child's
 * loop itself, so the root asks for it with xtc_proc_loop, the loop the
 * calling fiber runs on.  The answer goes back with
 * xtc_xproc_parent_send, which the parent's xtc_osproc_call reads as
 * its reply frame.
 */
static void
expander_root(void *arg)
{
	struct member mem[16];
	char text[64], *req, *p, *end;
	size_t len, n;
	int members, total, i;
	long v;
	xtc_loop_t *loop = xtc_proc_loop();

	(void)arg;
	while (xtc_recv((void **)&req, &len, XTC_FOREVER) == XTC_OK) {
		n = len < sizeof text - 1 ? len : sizeof text - 1;
		memcpy(text, req, n);
		text[n] = '\0';
		xtc_free(req);
		members = 0;
		for (p = text; (v = strtol(p, &end, 10)), end != p &&
		    members < (int)(sizeof mem / sizeof mem[0]); p = end) {
			mem[members].root = xtc_self();
			mem[members].size = (int)v;
			if (xtc_proc_spawn(loop, member_proc, &mem[members], NULL,
			    NULL) == XTC_OK)
				members++;
		}
		/* mem[] outlives the helpers: each reports before this loop
		 * takes the next request. */
		total = 0;
		for (i = 0; i < members; i++) {
			struct member_done *d;
			if (xtc_recv_match(is_member_done, NULL, (void **)&d, &n,
			    -1) != XTC_OK)
				break;
			total += d->size;
			xtc_free(d);
		}
		n = (size_t)snprintf(text, sizeof text, "%d members, %d bytes",
		    members, total);
		(void)xtc_xproc_parent_send(text, n);
	}
}

/* The worker body: stand a libxtc runtime up in the child and run the
 * root in it until the service closes the socket. */
static int
expander_main(int ctrl_fd, void *arg)
{
	return xtc_xproc_child_main(ctrl_fd, expander_root, arg);
}

/* Expand one archive in the expander worker. */
static int
expand(xtc_osproc_t *w, const char *archive)
{
	void *reply = NULL;
	size_t n = 0;
	int rc;

	rc = xtc_osproc_call(w, archive, strlen(archive), &reply, &n,
	    REPLY_MAX, 2000 * MS);
	if (rc == XTC_OK) {
		printf("expanded \"%s\": %.*s\n", archive, (int)n,
		    (const char *)reply);
		xtc_free(reply);
	}
	return rc;
}

/* Two archives through one expander worker, then close it. */
static void
expanders(void)
{
	xtc_osproc_t *w = NULL;
	int status = -1;

	if (xtc_osproc_isolated_spawn("expander", expander_main, NULL, &w) !=
	    XTC_OK) {
		failures++;
		return;
	}
	check(expand(w, "3 5 8") == XTC_OK, "an archive expands");
	check(expand(w, "13 21") == XTC_OK, "and another, on the same worker");
	/* Closing the control socket ends the child's runtime cleanly. */
	(void)xtc_osproc_signal(w, SIGTERM);
	check(xtc_osproc_wait(w, &status, 3000 * MS) == XTC_OK,
	    "the expander ended");
	xtc_osproc_destroy(w);
}

/* The service's request loop: the documents an upload queue would hold. */
static void
service_proc(void *arg)
{
	static const char crash[] = { 0x7f, ':', 'x' };
	struct pool *p = arg;

	if (worker_start(p) != XTC_OK) {
		printf("could not start the parser\n");
		failures++;
		return;
	}
	printf("parser worker started (control socket %s)\n",
	    xtc_osproc_ctrl_fd(p->worker) >= 0 ? "open" : "missing");
	check(xtc_osproc_pid(p->worker) > 0, "the worker has a pid");
	check(convert(p, "report: three short words", 25) == XTC_OK,
	    "a good document converts");
	check(convert(p, crash, sizeof crash) != XTC_OK,
	    "a crafted document fails");
	check(convert(p, "minutes: met and agreed", 23) == XTC_OK,
	    "the next document converts on the new worker");
	check(xtc_err_is_timeout(convert(p, "loop: forever", 13)),
	    "a document that hangs the parser times out");
	check(convert(p, "memo: done", 10) == XTC_OK,
	    "and the service carries on");
	check(p->started == 3 && p->crashed == 1 && p->killed == 1,
	    "two workers replaced: one crashed, one killed");
	check(convert_external("plain text export\n") == XTC_OK,
	    "the external tool converts");
	expanders();
	thumbs(p->loop);
	previews(p->loop);
}

/* ---- the thumbnailer (part 3) ------------------------------------- */

/* A job and its result, as they cross the channel.  Same binary on both
 * sides, so a struct is a fine wire format here. */
struct thumb_msg {
	char op;     /* 'J' job, 'R' result, 'Q' quit */
	int id;
	int64_t len; /* bytes in the image (job) or the thumbnail (result) */
};

/*
 * The child's root proc.  Every job carries its image as a descriptor;
 * the "thumbnail" is every 16th byte of it, written to a new unlinked
 * file whose descriptor goes back with the result.  Owning a received
 * descriptor takes xtc_recv_match_info with a full xtc_msg_info_t.
 */
static int
any_msg(const xtc_msg_info_t *m, void *u)
{
	(void)m;
	(void)u;
	return 1;
}

static void
thumb_root(void *arg)
{
	struct thumb_msg *m, r;
	xtc_msg_info_t info = XTC_MSG_INFO_INIT;
	unsigned char img[4096], th[256];
	char tmpl[] = "thumb.XXXXXX";
	size_t len;
	ssize_t n;
	int out, i;

	(void)arg;
	/* A crash here then ends the service's view of this child at once,
	 * not once its core is written. */
	(void)xtc_crash_handler_install();
	for (;;) {
		info.fd = -1;
		if (xtc_recv_match_info(0, any_msg, NULL, (void **)&m, &len,
			&info, XTC_FOREVER) != XTC_OK)
			return;
		if (len != sizeof *m || m->op != 'J' || info.fd < 0) {
			int quit = len == sizeof *m && m->op == 'Q';
			if (info.fd >= 0)
				(void)xtc_fs_close(info.fd);
			xtc_free(m);
			if (quit)
				return;
			continue;
		}
		n = pread(info.fd, img, sizeof img, 0);
		(void)xtc_fs_close(info.fd);
		r.op = 'R';
		r.id = m->id;
		r.len = 0;
		xtc_free(m);
		for (i = 0; n > 0 && i < n && r.len < (int64_t)sizeof th;
		     i += 16)
			th[r.len++] = img[i];
		if (xtc_fs_mkstemp(tmpl, &out) != XTC_OK) {
			(void)xtc_xproc_parent_send(&r, sizeof r);
			continue;
		}
		(void)xtc_fs_unlink(tmpl);
		memcpy(tmpl + sizeof tmpl - 7, "XXXXXX", 6);
		if (pwrite(out, th, (size_t)r.len, 0) != r.len)
			r.len = 0;
		(void)xtc_xproc_parent_send_fd(&r, sizeof r, out);
		(void)xtc_fs_close(out); /* the parent has its own duplicate */
	}
}

/* An image to thumbnail: an unlinked temporary file of `len` bytes. */
static int
make_image(int64_t len)
{
	char tmpl[] = "image.XXXXXX";
	unsigned char b[4096];
	int fd, i;

	if (len > (int64_t)sizeof b || xtc_fs_mkstemp(tmpl, &fd) != XTC_OK)
		return -1;
	(void)xtc_fs_unlink(tmpl);
	for (i = 0; i < len; i++)
		b[i] = (unsigned char)(i * 7);
	if (pwrite(fd, b, (size_t)len, 0) != len) {
		(void)xtc_fs_close(fd);
		return -1;
	}
	return fd;
}

/* ---- the preview renderer (part 4) -------------------------------- */

/* The renderer's root proc: render each request; a request "crash"
 * takes the renderer down, as a bad scene file would. */
static void
render_root(void *arg)
{
	char *m;
	size_t len;

	(void)arg;
	while (xtc_recv((void **)&m, &len, XTC_FOREVER) == XTC_OK) {
		if (len == 5 && memcmp(m, "crash", 5) == 0) {
			xtc_free(m);
			crash_on_purpose();
		}
		(void)xtc_xproc_parent_send(m, len); /* the "rendered" frame */
		xtc_free(m);
	}
}

/* One session.  arg: 1 = the scene crashes the renderer. */
struct session {
	xtc_loop_t *loop;
	int crash;
	long os_pid;    /* the renderer's pid, for the check after */
	xtc_pid_t self;
};

/* The session's at-exit hook: terminate and reap its renderer. */
static void
session_end(void *arg)
{
	xtc_xproc_destroy(arg);
}

static void
session_proc(void *arg)
{
	struct session *ss = arg;
	xtc_xproc_t *r = NULL;
	xtc_down_info_t down = XTC_DOWN_INFO_INIT;
	char *m;
	size_t len;

	ss->self = xtc_self();
	if (xtc_xproc_spawn(ss->loop, "render", render_root, NULL, 0, &r) !=
		XTC_OK) {
		printf("session: no renderer\n");
		failures++;
		return;
	}
	ss->os_pid = xtc_xproc_os_pid(r);
	if (xtc_proc_at_exit(session_end, r) != XTC_OK) {
		xtc_xproc_destroy(r);
		failures++;
		return;
	}
	(void)xtc_proc_trap_exit(1);
	if (xtc_xproc_recv_from(r, XTC_PID_NONE, NULL) != XTC_OK ||
	    xtc_xproc_link(r) != XTC_OK ||
	    xtc_xproc_send(r, "frame 1", 7) != XTC_OK) {
		failures++;
		return;
	}
	if (xtc_recv((void **)&m, &len, 2000 * MS) == XTC_OK) {
		printf("session: rendered %.*s\n", (int)len, m);
		xtc_free(m);
	}
	if (!ss->crash) {
		/* The user leaves; the session waits to be ended. */
		(void)xtc_recv((void **)&m, &len, XTC_FOREVER);
		return;
	}
	(void)xtc_xproc_send(r, "crash", 5);
	while (xtc_recv((void **)&m, &len, 2000 * MS) == XTC_OK) {
		int is_exit = xtc_down_info(m, len, &down) == XTC_OK;
		xtc_free(m);
		if (is_exit)
			break;
	}
	printf("session: renderer died (%s), session reports the error\n",
	    down.kind == XTC_DOWN_KIND_SIGNAL && down.signal == SIGABRT ?
		"SIGABRT" : "other");
	check(down.kind == XTC_DOWN_KIND_SIGNAL, "the link reported the crash");
}

/* Is process `pid` gone (reaped or never ours)? */
static int
gone(long pid)
{
	return kill((pid_t)pid, 0) != 0;
}

/* Two sessions: one whose renderer crashes, one that is ended while
 * its renderer is alive. */
static void
previews(xtc_loop_t *loop)
{
	struct session a = { loop, 1, -1, XTC_PID_NONE };
	struct session b = { loop, 0, -1, XTC_PID_NONE };
	uint64_t ref;
	void *m;
	size_t len;
	int i;

	if (xtc_proc_spawn_monitor(loop, session_proc, &a, NULL, NULL,
		&ref) != XTC_OK ||
	    xtc_recv(&m, &len, 5000 * MS) != XTC_OK)
		failures++;
	else
		xtc_free(m);
	if (xtc_proc_spawn_monitor(loop, session_proc, &b, NULL, NULL,
		&ref) != XTC_OK) {
		failures++;
		return;
	}
	for (i = 0; i < 200 && b.os_pid <= 0; i++)
		(void)xtc_proc_sleep(10 * MS);
	(void)xtc_proc_sleep(100 * MS); /* let it render its first frame */
	/* End the session: its at-exit hook ends the renderer process. */
	(void)xtc_exit_pid(b.self, 9);
	if (xtc_recv(&m, &len, 5000 * MS) == XTC_OK)
		xtc_free(m);
	for (i = 0; i < 300 && !gone(b.os_pid); i++)
		(void)xtc_proc_sleep(10 * MS);
	printf("session ended: its renderer process %s\n",
	    gone(b.os_pid) ? "is gone" : "is STILL RUNNING");
	check(gone(b.os_pid), "no renderer outlives its session");
}

/* The service side: start the thumbnailer, send three jobs, take three
 * results, ask it to quit, and see its DOWN after the last result.  Runs
 * on the service's proc, which is the one the results come to. */
static void
thumbs(xtc_loop_t *loop)
{
	xtc_xproc_t *child = NULL;
	xtc_msg_info_t info = XTC_MSG_INFO_INIT;
	xtc_down_info_t down = XTC_DOWN_INFO_INIT;
	struct thumb_msg job, *r;
	static const int64_t sizes[] = { 1600, 4096, 160 };
	unsigned char th[256];
	xtc_pid_t from = XTC_PID_NONE;
	uint64_t ref = 0;
	size_t len;
	int i, fd, got = 0, ended = -1, rc;

	rc = xtc_xproc_spawn_entry(loop, "thumbs", "thumb_root", NULL, 0,
	    &child);
	if (rc != XTC_OK) {
		printf("thumbnailer: could not start (%s)\n", xtc_strerror(rc));
		failures++;
		return;
	}
	/* Ask to be told when the child stops sending, then have results
	 * come to this proc, then watch the child.  In that order: the
	 * relay's target is fixed once the monitor starts it. */
	if ((rc = xtc_xproc_notify_end(child)) != XTC_OK ||
	    (rc = xtc_xproc_recv_from(child, XTC_PID_NONE, &from)) != XTC_OK ||
	    (rc = xtc_xproc_monitor(child, &ref)) != XTC_OK) {
		printf("thumbnailer: %s\n", xtc_strerror(rc));
		failures++;
		xtc_xproc_destroy(child);
		return;
	}
	printf("thumbnailer started (a process of its own: %s)\n",
	    xtc_xproc_os_pid(child) > 0 &&
		xtc_xproc_os_pid(child) != (long)getpid() ? "yes" : "no");
	for (i = 0; i < 3; i++) {
		job.op = 'J';
		job.id = i + 1;
		job.len = sizes[i];
		if ((fd = make_image(sizes[i])) < 0 ||
		    xtc_xproc_send_fd(child, &job, sizeof job, fd) != XTC_OK)
			failures++;
		if (fd >= 0)
			(void)xtc_fs_close(fd); /* the child got a duplicate */
	}
	job.op = 'Q';
	(void)xtc_xproc_send(child, &job, sizeof job);

	/* Results, then the end notice, then the DOWN: one sender, so they
	 * come in that order.  A service would stop sending this child work
	 * at the notice; this one has sent its last job already. */
	for (;;) {
		info.fd = -1;
		if (xtc_recv_match_info(0, any_msg, NULL, (void **)&r, &len,
			&info, 5000 * MS) != XTC_OK)
			break;
		if ((info.flags & XTC_MSG_SYS) != 0 &&
		    xtc_down_info(r, len, &down) == XTC_OK) {
			xtc_free(r);
			break;
		}
		if ((info.flags & XTC_MSG_SYS) != 0 &&
		    xtc_xproc_end_info(r, len, NULL) == XTC_OK) {
			ended = got;
			xtc_free(r);
			continue;
		}
		if (len == sizeof *r && r->op == 'R' && info.fd >= 0 &&
		    xtc_pid_eq(info.from, from) &&
		    pread(info.fd, th, sizeof th, 0) == r->len) {
			printf("thumbnail %d: %lld bytes, first byte %u\n",
			    r->id, (long long)r->len, th[0]);
			got++;
		}
		if (info.fd >= 0)
			(void)xtc_fs_close(info.fd);
		xtc_free(r);
	}
	printf("thumbnailer ended: %s, after %d result(s)\n",
	    down.kind == XTC_DOWN_KIND_CLEAN ? "clean exit" : "abnormal",
	    ended);
	check(got == 3, "three thumbnails, each by descriptor");
	check(ended == 3, "the end notice after the last result");
	check(down.kind == XTC_DOWN_KIND_CLEAN && down.ref == ref,
	    "the monitor's DOWN after the last result");
	xtc_xproc_destroy(child);
}

int
main(int argc, char **argv)
{
	struct pool pool;
	xtc_loop_t *loop = NULL;
	int status;
	int rc;

	/*
	 * A re-exec'd xproc child lands here too: register the entries it
	 * may run, then let xtc_xproc_win_child_maybe take over (it never
	 * returns in a child).  Both before anything else in main.
	 */
	if (xtc_xproc_register_entry("thumb_root", thumb_root) != XTC_OK)
		return 1;
	(void)xtc_xproc_win_child_maybe(argc, argv);

	if (argc > 1) {
		printf("usage: %s\n"
		       "Converts documents with an untrusted parser in a child "
		       "process, surviving a parser that crashes or hangs; "
		       "exits 0 iff every check holds.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	memset(&pool, 0, sizeof pool);
	if ((rc = xtc_loop_create(&loop)) != XTC_OK ||
	    (pool.loop = loop) == NULL ||
	    (rc = xtc_proc_spawn(loop, service_proc, &pool, NULL, NULL)) !=
		XTC_OK) {
		fprintf(stderr, "sandbox: %s\n", xtc_strerror(rc));
		return 1;
	}
	(void)xtc_loop_run(loop);
	if (pool.worker != NULL) {
		/* Closing the control socket ends the worker's serve loop. */
		xtc_osproc_destroy(pool.worker);
	}
	xtc_loop_destroy(loop);
	status = failures == 0 ? 0 : 1;
	printf("%s\n", status == 0 ? "OK" : "FAIL");
	return status;
}
