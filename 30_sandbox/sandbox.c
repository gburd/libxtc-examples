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
 * Output is deterministic and exit 0 iff every check holds.  POSIX only
 * (a forked worker has no Windows equivalent); elsewhere it says
 * "skipped".
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/wait.h>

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

/* ---- the parser (runs in the child) ------------------------------- */

/*
 * The untrusted parser: turns "title: body" into "TITLE (n words)".  It
 * has two bugs a crafted document can reach, as real parsers do: a title
 * of "\x7f" dereferences NULL, and a title of "loop" never returns.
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
	volatile int *nowhere = NULL;

	(void)arg;
	if (tlen == 1 && doc[0] == 0x7f)
		return *nowhere; /* the crash */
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

	if (call_rc == XTC_E_AGAIN &&
	    xtc_osproc_try_wait(p->worker, &status) == XTC_E_AGAIN) {
		(void)xtc_osproc_signal(p->worker, SIGKILL);
		p->killed++;
	}
	if (xtc_osproc_wait(p->worker, &status, 2000 * MS) == XTC_OK) {
		if (WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL)
			printf("  worker killed after overrunning its time\n");
		else if (WIFSIGNALED(status)) {
			printf("  worker died on signal %s\n",
			    WTERMSIG(status) == SIGSEGV ? "SIGSEGV" : "other");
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
	    rc == XTC_E_AGAIN ? "timed out" : "the parser died");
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
	check(convert(p, "loop: forever", 13) == XTC_E_AGAIN,
	    "a document that hangs the parser times out");
	check(convert(p, "memo: done", 10) == XTC_OK,
	    "and the service carries on");
	check(p->started == 3 && p->crashed == 1 && p->killed == 1,
	    "two workers replaced: one crashed, one killed");
	check(convert_external("plain text export\n") == XTC_OK,
	    "the external tool converts");
}

int
main(int argc, char **argv)
{
	struct pool pool;
	xtc_loop_t *loop = NULL;
	int status;
	int rc;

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
