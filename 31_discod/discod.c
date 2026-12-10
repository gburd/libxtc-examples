/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/31_discod/discod.c -- a service-discovery daemon: heartbeats
 * over UDP, a local control socket that knows who is asking, and a
 * registry of what is alive.
 *
 * Services on a host announce themselves to discod with a UDP heartbeat
 * every few hundred milliseconds ("svc NAME PORT"); discod keeps one
 * proc per live instance and forgets an instance whose heartbeats stop.
 * Local tools ask discod over a UNIX socket ("who serves NAME?"), and
 * discod checks who is asking from the kernel's credentials, not from
 * anything the client says.
 *
 * Part 1: the UDP heartbeat listener (xtc_net_udp_socket,
 * xtc_net_udp_recvfrom), the instances as procs under a supervisor that
 * adds one per new announcement (xtc_sup_add_child), and the name
 * registry the instances register in (one key per service, many
 * instances: XTC_REG_DUP, with XTC_REG_MONITOR so a dead instance's entry
 * goes with it, which takes the registry's reaper, xtc_reg_reaper).
 *
 * Output is deterministic; exit 0 iff every check holds.  POSIX only
 * (UNIX-domain credentials).
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <netinet/in.h>

#include "xtc.h"

#define MS (1000LL * 1000)
#define BEAT_NS (100 * MS) /* a service beats this often */
#define LEASE_NS (500 * MS) /* and is forgotten after this long silent */
#define MAX_INST 16

static int failures;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- the instances ------------------------------------------------ */

/* One live instance of a service, as discod knows it. */
struct inst {
	char svc[32];  /* the registry key: "svc:" + name */
	char name[24]; /* the service's name */
	int port;      /* where it serves */
	xtc_pid_t pid; /* its proc while alive */
	int beats;     /* heartbeats seen */
};

/* The daemon. */
struct discod {
	xtc_loop_t *loop;
	xtc_reg_t *reg;
	xtc_supervisor_t *sup;
	int udp_fd, udp_port;
	struct inst inst[MAX_INST];
	int n_inst;
	int expired; /* instances forgotten for silence */
};

static struct discod D;

/*
 * An instance's proc: register under the service's key, then wait for
 * heartbeats; each one renews the lease.  When the lease runs out the
 * proc returns, and the registry's reaper removes its entry (it was put
 * with XTC_REG_MONITOR).  The instance's own record stays, for the
 * report.
 */
static void
inst_proc(void *arg)
{
	struct inst *in = arg;
	void *m;
	size_t len;

	in->pid = xtc_self();
	if (xtc_reg_put(D.reg, in->svc, in->pid, in,
		XTC_REG_DUP | XTC_REG_MONITOR) != XTC_OK)
		return;
	while (xtc_recv(&m, &len, LEASE_NS) == XTC_OK) {
		in->beats++;
		xtc_free(m);
	}
	/* Every proc runs on the one loop, so the listener sees this
	 * before it can look the instance up again. */
	in->pid = XTC_PID_NONE;
	D.expired++;
}

/* The instance record for (name, port), or a new one with a proc. */
static struct inst *
inst_for(const char *name, int port)
{
	xtc_child_spec_t k = XTC_CHILD_SPEC_INIT;
	struct inst *in;
	xtc_pid_t pid;
	int i;

	for (i = 0; i < D.n_inst; i++) {
		in = &D.inst[i];
		if (in->port == port && strcmp(in->name, name) == 0 &&
		    !xtc_pid_is_none(in->pid))
			return in;
	}
	if (D.n_inst == MAX_INST)
		return NULL;
	in = &D.inst[D.n_inst++];
	memset(in, 0, sizeof *in);
	(void)snprintf(in->name, sizeof in->name, "%s", name);
	(void)snprintf(in->svc, sizeof in->svc, "svc:%s", name);
	in->port = port;
	/* A dynamic child: TEMPORARY, because an instance that went silent
	 * is gone until it announces itself again. */
	k.name = "instance";
	k.fn = inst_proc;
	k.arg = in;
	k.policy = XTC_RESTART_TEMPORARY;
	if (xtc_sup_add_child(D.sup, &k, &pid) != XTC_OK)
		return NULL;
	in->pid = pid;
	return in;
}

/* ---- the heartbeat listener --------------------------------------- */

/* Parse "svc NAME PORT".  1 on success. */
static int
parse_beat(const char *b, size_t n, char *name, size_t cap, int *port)
{
	char buf[64], fmt[32];

	if (n >= sizeof buf)
		return 0;
	memcpy(buf, b, n);
	buf[n] = '\0';
	(void)snprintf(fmt, sizeof fmt, "svc %%%zus %%d", cap - 1);
	return sscanf(buf, fmt, name, port) == 2 && *port > 0 && *port < 65536;
}

/* Take datagrams until woken; pass each beat to its instance proc. */
static void
udp_proc(void *arg)
{
	char buf[64], from[64], name[24];
	struct inst *in;
	uint32_t rev;
	size_t n;
	int fport, port;

	(void)arg;
	for (;;) {
		if (xtc_net_udp_recvfrom(D.udp_fd, buf, sizeof buf, from,
			sizeof from, &fport, &n) == XTC_E_AGAIN) {
			if (xtc_proc_wait_fd(D.udp_fd, XTC_IO_READABLE, -1,
				&rev) != XTC_OK ||
			    (rev & XTC_WAIT_WAKE) != 0)
				return;
			continue;
		}
		/* Only this host's services may announce themselves. */
		if (strcmp(from, "127.0.0.1") != 0 ||
		    !parse_beat(buf, n, name, sizeof name, &port))
			continue;
		if ((in = inst_for(name, port)) != NULL)
			(void)xtc_send(in->pid, "beat", 4);
	}
}

/* ---- the scenario -------------------------------------------------- */

/* A service instance's heartbeat sender, for `beats` beats. */
struct svc {
	const char *name;
	int port, beats;
};

static void
svc_proc(void *arg)
{
	struct svc *s = arg;
	char b[48];
	int fd, i, n;

	if (xtc_net_udp_socket(XTC_NET_INET, "127.0.0.1", 0, &fd) != XTC_OK)
		return;
	n = snprintf(b, sizeof b, "svc %s %d", s->name, s->port);
	for (i = 0; i < s->beats; i++) {
		(void)xtc_net_udp_sendto(fd, b, (size_t)n, "127.0.0.1",
		    D.udp_port);
		(void)xtc_proc_sleep(BEAT_NS);
	}
	xtc_net_close(fd);
}

/* Count the live instances of a service by walking its registry key. */
static int
count_visit(xtc_pid_t pid, void *value, void *user)
{
	(void)pid;
	(void)value;
	(void)user;
	return 0;
}

static int
live(const char *name)
{
	char key[32];
	int n = 0;

	(void)snprintf(key, sizeof key, "svc:%s", name);
	if (xtc_reg_visit(D.reg, key, count_visit, NULL, &n) != XTC_OK)
		return 0;
	return n;
}

struct run {
	xtc_pid_t udp;
	xtc_pid_t reaper;
};

/* Two instances of "search" and one of "auth" beat; one search instance
 * stops early and must be forgotten while the others stay. */
static void
driver_proc(void *arg)
{
	static struct svc s[] = { { "search", 7001, 12 },
		{ "search", 7002, 3 }, { "auth", 7101, 12 } };
	struct run *r = arg;
	int i;

	for (i = 0; i < 3; i++)
		(void)xtc_proc_spawn(D.loop, svc_proc, &s[i], NULL, NULL);
	/* Timings: a long-lived sender beats until 1.1 s; the short one
	 * stops at 0.2 s, so its lease ends at 0.7 s. */
	(void)xtc_proc_sleep(3 * BEAT_NS);
	printf("after 0.3 s: search %d live, auth %d live\n", live("search"),
	    live("auth"));
	check(live("search") == 2 && live("auth") == 1, "all three announced");
	(void)xtc_proc_sleep(7 * BEAT_NS);
	printf("after 1.0 s: search %d live, auth %d live\n", live("search"),
	    live("auth"));
	check(live("search") == 1, "the silent instance was forgotten");
	check(D.expired == 1, "one lease expired");
	printf("supervisor: %d instance procs running\n",
	    xtc_sup_n_children(D.sup));
	(void)xtc_proc_sleep(10 * BEAT_NS); /* every lease has run out */
	check(live("search") == 0 && live("auth") == 0,
	    "every instance forgotten once the beats stop");
	(void)xtc_sup_stop(D.sup);
	(void)xtc_exit_pid(r->reaper, 0);
	(void)xtc_proc_wake(r->udp);
}

int
main(int argc, char **argv)
{
	xtc_sup_opts_t so = XTC_SUP_OPTS_INIT;
	struct sockaddr_in sa;
	socklen_t sl = sizeof sa;
	struct run r;
	int rc;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Runs a service-discovery daemon against simulated "
		       "services on loopback; exits 0 iff every check "
		       "holds.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	memset(&D, 0, sizeof D);
	so.max_children = MAX_INST;
	if ((rc = xtc_loop_create(&D.loop)) != XTC_OK ||
	    (rc = xtc_reg_create(&D.reg)) != XTC_OK ||
	    (rc = xtc_net_udp_socket(XTC_NET_INET, "127.0.0.1", 0,
		 &D.udp_fd)) != XTC_OK ||
	    getsockname(D.udp_fd, (struct sockaddr *)&sa, &sl) != 0 ||
	    (rc = xtc_sup_start(D.loop, &so, NULL, 0, &D.sup)) != XTC_OK ||
	    (rc = xtc_proc_spawn(D.loop, xtc_reg_reaper, D.reg, NULL,
		 &r.reaper)) != XTC_OK ||
	    (rc = xtc_proc_spawn(D.loop, udp_proc, NULL, NULL, &r.udp)) !=
		XTC_OK ||
	    (rc = xtc_proc_spawn(D.loop, driver_proc, &r, NULL, NULL)) !=
		XTC_OK) {
		fprintf(stderr, "discod: set-up: %s\n", xtc_strerror(rc));
		return 1;
	}
	D.udp_port = ntohs(sa.sin_port);
	(void)xtc_loop_run(D.loop);
	(void)xtc_sup_join(D.sup, 1000 * MS);
	xtc_loop_destroy(D.loop);
	xtc_net_close(D.udp_fd);
	xtc_reg_destroy(D.reg);
	printf("%s\n", failures == 0 ? "OK" : "FAIL");
	return failures == 0 ? 0 : 1;
}
