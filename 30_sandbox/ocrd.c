/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/30_sandbox/ocrd.c -- an OCR service whose engine is a
 * supervised child PROCESS.
 *
 * The OCR engine is a large third-party library that leaks and, now and
 * then, crashes.  It runs in a child process that a supervisor treats
 * like any other child: xtc_xproc_child_body as the child spec's body
 * makes the supervised child BE a process (re-exec'd from this binary by
 * entry name), so the restart policy, the restart budget and the backoff
 * apply to the process unchanged.  The service finds the engine by its
 * registered name, sends it work through the body (forward = 1), and
 * gets answers back on a router proc named in the spec (recv_to).  The
 * router is told each incarnation's pid as it starts (notify_up), that
 * it has stopped answering (notify_end) and its end after its last
 * answer (notify_down), so it knows which engine every answer came from
 * before the engine has said anything.
 *
 * The run: three pages are recognised, the fourth crashes the engine,
 * the supervisor restarts it after its backoff, a client waiting for the
 * engine's next incarnation (xtc_reg_whereis_wait with the dead pid)
 * resends, and the last page goes through.  Then the service drains
 * (xtc_app_shutdown): the engine is asked to stop and exits cleanly
 * within the drain window.  The supervisor's counters (xtc_sup_*) and
 * the drain report are printed and checked.
 *
 * Output is deterministic; exit 0 iff every check holds.  POSIX only, as
 * the rest of 30_sandbox.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>

#include "xtc.h"

#define MS (1000LL * 1000)
#define ENGINE "ocr-engine" /* the registered name of the engine body */

static int failures;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- the engine (a child process) --------------------------------- */

/* A page to recognise, and the text that comes back. */
struct page {
	int no;
	char text[48]; /* "SMUDGE" makes the engine crash */
};

/*
 * The engine's root proc in the child: "recognise" a page (upper-case
 * it), answer the parent, repeat.  XTC_APP_SHUTDOWN_MSG, forwarded by
 * the body during a drain, ends it cleanly.  The crash handler writes a
 * dump to stderr when the engine crashes, and first ends its channel,
 * so the router hears that the engine has stopped (notify_end) before
 * the dump and any core are written.
 */
static void
engine_root(void *arg)
{
	struct page *pg;
	size_t len, i;

	(void)arg;
	(void)xtc_crash_handler_install();
	while (xtc_recv((void **)&pg, &len, XTC_FOREVER) == XTC_OK) {
		if (xtc_app_is_shutdown_msg(pg, len)) {
			xtc_free(pg);
			return; /* drained: a clean exit */
		}
		if (len != sizeof *pg) {
			xtc_free(pg);
			continue;
		}
		if (strcmp(pg->text, "SMUDGE") == 0) {
			/* The engine's crash.  It is this program's own doing
			 * and happens on every run, so the engine first gives
			 * up its core file: a demonstration should not leave
			 * one behind.  A real engine keeps its core. */
			(void)setrlimit(RLIMIT_CORE, &(struct rlimit){ 0, 0 });
			abort();
		}
		for (i = 0; pg->text[i] != '\0'; i++)
			if (pg->text[i] >= 'a' && pg->text[i] <= 'z')
				pg->text[i] -= 32;
		(void)xtc_xproc_parent_send(pg, sizeof *pg);
		xtc_free(pg);
	}
}

/* ---- the service (the parent) ------------------------------------- */

/* What the router collects: the answers, by page number, and per
 * incarnation of the engine how many answers it gave and whether its end
 * was reported before the next one started. */
struct inbox {
	char text[8][48];
	int n;
	int ups;        /* incarnations the router was told of */
	int answers[4]; /* answers per incarnation */
	int ended[4];   /* 1: its end notice came before its DOWN */
	int down[4];    /* 1: its DOWN came after its answers */
	int strays;     /* answers from a pid no start named */
	int misorder;   /* a start before the previous one's DOWN */
};

static struct inbox inbox;
static xtc_app_t *app;
static int32_t client_done; /* set by the client, read by the operator */

/*
 * The engine's answers arrive here (the spec's recv_to).  It outlives
 * every incarnation of the engine, as recv_to requires.
 *
 * It is a router: it must know which incarnation sent each answer, so
 * that when one dies it can tell the pages that incarnation answered
 * from those it took down with it.  A frame's sender (xtc_msg_info_t
 * .from) names the incarnation, but only once it has spoken.  With
 * notify_up the body sends the router the pid each incarnation will
 * speak from before that incarnation runs, and with notify_down the
 * DOWN from that pid after its last answer.  Both are library messages
 * (XTC_MSG_SYS), which no xtc_send can forge, so the router takes every
 * message with xtc_recv_match_info and checks the flag before it
 * decodes one.
 */
static void
inbox_proc(void *arg)
{
	struct page *pg;
	size_t len;
	xtc_pid_t engine = XTC_PID_NONE; /* the incarnation speaking now */
	int cur = -1;                    /* and its number, from 0 */

	(void)arg;
	for (;;) {
		xtc_msg_info_t mi = XTC_MSG_INFO_INIT;
		xtc_down_info_t di = XTC_DOWN_INFO_INIT;
		xtc_pid_t from = XTC_PID_NONE;

		if (xtc_recv_match_info(0, NULL, NULL, (void **)&pg, &len, &mi,
			XTC_FOREVER) != XTC_OK)
			break;
		if ((mi.flags & XTC_MSG_SYS) != 0 &&
		    xtc_xproc_up_info(pg, len, &from) == XTC_OK) {
			/* A new incarnation: the previous one must be over. */
			if (cur >= 0 && !inbox.down[cur])
				inbox.misorder++;
			engine = from;
			cur = inbox.ups < 4 ? inbox.ups : 3;
			inbox.ups++;
		} else if ((mi.flags & XTC_MSG_SYS) != 0 &&
		    xtc_xproc_end_info(pg, len, &from) == XTC_OK) {
			/* The engine will answer nothing more: a router stops
			 * routing to it here.  An engine that installed the
			 * crash handler sends this as it crashes, before its
			 * core is written; its DOWN waits for the core. */
			if (cur >= 0 && xtc_pid_eq(from, engine))
				inbox.ended[cur] = 1;
		} else if ((mi.flags & XTC_MSG_SYS) != 0 &&
		    xtc_down_info(pg, len, &di) == XTC_OK) {
			/* Every answer of this incarnation is in hand. */
			if (cur >= 0 && xtc_pid_eq(mi.from, engine) &&
			    inbox.ended[cur])
				inbox.down[cur] = 1;
			engine = XTC_PID_NONE;
		} else if (!xtc_pid_eq(mi.from, engine) || cur < 0) {
			inbox.strays++;
		} else if (len == sizeof *pg && pg->no >= 0 && pg->no < 8) {
			memcpy(inbox.text[pg->no], pg->text, sizeof pg->text);
			inbox.n++;
			inbox.answers[cur]++;
		}
		xtc_free(pg);
	}
}

/* Wait until page `no` is answered, or `ms` pass. */
static int
answered(int no, int ms)
{
	int i;

	for (i = 0; i < ms / 10 && inbox.text[no][0] == '\0'; i++)
		(void)xtc_proc_sleep(10 * MS);
	return inbox.text[no][0] != '\0';
}

/* Send page `no` to whichever incarnation of the engine holds the name,
 * waiting for one if none does. */
static int
submit(int no, const char *text)
{
	struct page pg;

	memset(&pg, 0, sizeof pg);
	pg.no = no;
	(void)xtc_strlcpy(pg.text, text, sizeof pg.text);
	return xtc_reg_send_wait(xtc_app_registry(app), ENGINE, &pg, sizeof pg,
	    2000 * MS);
}

/* The client: the scanned pages of one document. */
static void
client_proc(void *arg)
{
	static const char *const pages[] = { "invoice", "net 30", "total",
		"SMUDGE", "thank you" };
	xtc_supervisor_t *sup = xtc_app_supervisor(app);
	xtc_reg_t *reg = xtc_app_registry(app);
	xtc_pid_t engine = XTC_PID_NONE, next = XTC_PID_NONE;
	int i, restarts = -1;

	(void)arg;
	if (xtc_reg_whereis_wait(reg, ENGINE, XTC_PID_NONE, 5000 * MS,
		&engine) != XTC_OK) {
		printf("client: the engine never came up\n");
		failures++;
		return;
	}
	for (i = 0; i < 3; i++)
		check(submit(i, pages[i]) == XTC_OK && answered(i, 2000),
		    "a clean page is recognised");
	/* This page crashes the engine; its answer never comes. */
	check(submit(3, pages[3]) == XTC_OK, "the smudged page is sent");
	if (xtc_reg_whereis_wait(reg, ENGINE, engine, 5000 * MS, &next) ==
	    XTC_OK)
		printf("client: the engine restarted under a new pid\n");
	check(!xtc_pid_eq(next, engine), "a new incarnation");
	check(submit(4, pages[4]) == XTC_OK && answered(4, 2000),
	    "the next page goes to the new engine");
	(void)xtc_sup_child_restarts(sup, 1, &restarts);
	printf("supervisor: %d children, %d alive, %d restart(s), engine "
	       "restarted %d time(s), supervisor %s\n",
	    xtc_sup_n_children(sup), xtc_sup_n_alive(sup),
	    xtc_sup_n_restarts(sup), restarts,
	    xtc_sup_alive(sup) ? "running" : "stopped");
	check(restarts == 1 && xtc_sup_n_restarts(sup) == 1,
	    "one restart, of the engine");
	xtc_atomic_store_i32(&client_done, 1, xtc_mo_release);
}

/* The operator: once the client is done, drain the service. */
static void *
operator_thread(void *arg)
{
	xtc_app_drain_report_t rep = XTC_APP_DRAIN_REPORT_INIT;
	int rc;

	(void)arg;
	/* The operator's SIGTERM comes once the document is done (a plain
	 * thread: xtc_app_shutdown must not run on one of the app's
	 * children).  10 s is the bound if the client never finishes. */
	for (rc = 0; rc < 1000 &&
	     !xtc_atomic_load_i32(&client_done, xtc_mo_acquire); rc++)
		xtc_thrd_sleep_ns(10 * MS);
	rc = xtc_app_shutdown(app, 2000 * MS, 1000 * MS, &rep);
	printf("drain: %s; %d children, %d drained, %d forced, %d survived\n",
	    rc == XTC_OK ? "complete" : xtc_strerror(rc), rep.n_children,
	    rep.n_drained, rep.n_forced, rep.n_survivors);
	check(rc == XTC_OK && rep.n_survivors == 0, "nothing survived the "
						    "drain");
	return NULL;
}

int
main(int argc, char **argv)
{
	xtc_app_opts_t ao = XTC_APP_OPTS_INIT;
	xtc_sup_opts_t so = XTC_SUP_OPTS_INIT;
	xtc_xproc_sup_t xs = XTC_XPROC_SUP_INIT;
	xtc_child_spec_t kids[2] = { XTC_CHILD_SPEC_INIT, XTC_CHILD_SPEC_INIT };
	xtc_pid_t inbox_pid = XTC_PID_NONE;
	pthread_t op;
	int i;

	/* The engine's process is this binary, re-exec'd: register its
	 * entry and let a child image take over, before anything else. */
	if (xtc_xproc_register_entry("engine_root", engine_root) != XTC_OK)
		return 1;
	(void)xtc_xproc_win_child_maybe(argc, argv);

	if (argc > 1) {
		printf("usage: %s\n"
		       "Runs an OCR engine as a supervised child process, "
		       "crashes it once, and drains the service; exits 0 iff "
		       "every check holds.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	ao.name = "ocrd";
	ao.sup = &so;
	ao.no_tuning_check = 1;
	if (xtc_app_create(&ao, &app) != XTC_OK ||
	    xtc_proc_spawn(xtc_app_loop(app), inbox_proc, NULL, NULL,
		&inbox_pid) != XTC_OK) {
		fprintf(stderr, "ocrd: set-up failed\n");
		return 1;
	}

	/* Child 0: the client, run once.  Child 1: the engine process. */
	kids[0].name = "client";
	kids[0].fn = client_proc;
	kids[0].policy = XTC_RESTART_TEMPORARY;
	xs.entry = "engine_root";
	xs.name = "ocr";
	xs.recv_to = inbox_pid;
	xs.forward = 1;
	xs.notify_up = 1;   /* the router learns each engine's pid first */
	xs.notify_end = 1;  /* that it has stopped answering, at once */
	xs.notify_down = 1; /* and its end, after its last answer */
	kids[1].name = ENGINE;
	kids[1].fn = xtc_xproc_child_body;
	kids[1].arg = &xs;
	kids[1].policy = XTC_RESTART_TRANSIENT;
	kids[1].reg_name = ENGINE;
	kids[1].restart_delay_ns = 50 * MS;
	if (xtc_app_start(app, kids, 2) != XTC_OK ||
	    pthread_create(&op, NULL, operator_thread, NULL) != 0) {
		fprintf(stderr, "ocrd: start failed\n");
		return 1;
	}
	(void)xtc_app_run(app);
	(void)pthread_join(op, NULL);

	for (i = 0; i < 5; i++)
		printf("page %d: %s\n", i,
		    inbox.text[i][0] != '\0' ? inbox.text[i] : "(no answer)");
	check(inbox.n == 4, "four pages answered, the smudged one not");
	printf("router: %d engine incarnations; the first gave %d answer(s) "
	       "and ended%s, the second gave %d\n",
	    inbox.ups, inbox.answers[0],
	    inbox.down[0] ? " before the second started" : " unreported",
	    inbox.answers[1]);
	check(inbox.ups == 2 && inbox.down[0] && inbox.misorder == 0,
	    "each engine was named before it spoke, the first ended first");
	check(inbox.strays == 0, "every answer came from a named engine");
	xtc_app_destroy(app);
	printf("%s\n", failures == 0 ? "OK" : "FAIL");
	return failures == 0 ? 0 : 1;
}
