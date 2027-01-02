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
 * Part 2: the control socket.  Local tools connect to a UNIX socket in
 * the current directory (xtc_net_unix_listen / xtc_net_unix_dial) and
 * send one framed query (xtc_net_send_frame: a 4-byte length, then the
 * bytes), "who NAME" or "drop NAME PORT".  The first message on a
 * connection is read with xtc_net_unix_recv_creds, which reports the
 * peer's uid and gid from the kernel; "drop" is allowed only to the
 * user discod runs as.  The answer goes back as a frame from pieces
 * that live apart (xtc_net_send_framev: a header on the stack, each
 * instance's line from its record), without assembling them first.
 *
 * Part 3: health checks.  Before discod lists an instance as healthy it
 * opens a TCP connection to it: the address comes from the resolver
 * (xtc_dns_resolve for a name like "localhost", which on a loop runs on
 * the blocking pool so the loop keeps serving; and
 * xtc_dns_resolve_deadline for a name that may hang, bounded by the
 * check's deadline), and the probe connection asks for keepalive with a
 * short idle time.  Which of those knobs the platform actually took is
 * reported by xtc_net_apply_tcp_opts, so "keepalive 5 s" in the log
 * is a fact and not a hope.
 *
 * Part 4: watchers.  A load balancer that routes to "search" wants to
 * hear when its instances change rather than poll.  It joins the
 * process group "watch:search" (xtc_pg_subscribe); discod tells the
 * group of every change with one message to all members (xtc_pg_send),
 * and the report shows the group's size (xtc_pg_count) and its members
 * (xtc_pg_members).  A change that has no payload worth copying (the
 * periodic "re-check your view" after a sweep) is a bare wake to every
 * member (xtc_pg_wake), which costs no message per member.  The registry
 * summary at the end counts every entry (xtc_reg_count) and lists the
 * members of one key (xtc_reg_members).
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
#include <unistd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/uio.h>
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
	int ctl_fd;          /* the control socket's listener */
	char ctl_path[64];
	struct inst inst[MAX_INST];
	int n_inst;
	int expired; /* instances forgotten for silence */
};

static struct discod D;

/* Tell the watchers of in's service that it came (+) or went (-).  One
 * copy per member; a group with no members costs nothing. */
static void
notify(const struct inst *in, char what)
{
	char key[32], msg[48];
	int n;

	(void)snprintf(key, sizeof key, "watch:%s", in->name);
	n = snprintf(msg, sizeof msg, "%c %s:%d", what, in->name, in->port);
	(void)xtc_pg_send(D.reg, key, msg, (size_t)n);
}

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
	notify(in, '+');
	while (xtc_recv(&m, &len, LEASE_NS) == XTC_OK) {
		in->beats++;
		xtc_free(m);
	}
	/* Every proc runs on the one loop, so the listener sees this
	 * before it can look the instance up again. */
	in->pid = XTC_PID_NONE;
	D.expired++;
	notify(in, '-');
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

/* Forget (name, port) now: end its proc, which drops its entry. */
static int
drop_instance(const char *name, int port)
{
	int i;

	for (i = 0; i < D.n_inst; i++)
		if (D.inst[i].port == port &&
		    strcmp(D.inst[i].name, name) == 0 &&
		    !xtc_pid_is_none(D.inst[i].pid))
			return xtc_exit_pid(D.inst[i].pid, 0);
	return XTC_E_NOTFOUND;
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
			if (xtc_proc_wait_fd(D.udp_fd, XTC_IO_READABLE,
				XTC_FOREVER, &rev) != XTC_OK ||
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

/* ---- the control socket ------------------------------------------ */

/* Collect the lines of a service's instances for the answer. */
struct answer {
	struct iovec iov[1 + MAX_INST];
	char line[MAX_INST][40];
	int n;
};

static int
answer_visit(xtc_pid_t pid, void *value, void *user)
{
	struct answer *a = user;
	struct inst *in = value;
	int len;

	(void)pid;
	if (a->n == MAX_INST)
		return 1;
	len = snprintf(a->line[a->n], sizeof a->line[a->n], "%s 127.0.0.1:%d\n",
	    in->name, in->port);
	a->iov[1 + a->n].iov_base = a->line[a->n];
	a->iov[1 + a->n].iov_len = (size_t)len;
	a->n++;
	return 0;
}

/*
 * One control connection: read the query and the peer's credentials,
 * answer, close.  The query is a frame (u32 length, then the text); the
 * first read takes the credentials and as much of the frame as is there.
 */
static void
ctl_conn_proc(void *arg)
{
	int fd = (int)(intptr_t)arg;
	struct answer a;
	char q[64], hdr[48], key[32], name[24];
	uint32_t uid = 0, gid = 0, len, rev;
	size_t n = 0, got;
	int port, rc, hl;

	while ((rc = xtc_net_unix_recv_creds(fd, q, sizeof q - 1, &uid, &gid,
		    &n)) == XTC_E_AGAIN)
		if (xtc_proc_wait_fd(fd, XTC_IO_READABLE, 2000 * MS, &rev) !=
		    XTC_OK)
			goto out;
	/* A sender the platform cannot name fails the call but still hands
	 * over the bytes, with uid UINT32_MAX: serve it, never grant it.
	 * n stays 0 when nothing was received. */
	if (n < 4)
		goto out;
	len = ((uint32_t)(unsigned char)q[0] << 24) |
	    ((uint32_t)(unsigned char)q[1] << 16) |
	    ((uint32_t)(unsigned char)q[2] << 8) | (unsigned char)q[3];
	got = n - 4;
	if (len != got || len >= sizeof q - 4)
		goto out; /* one short query in one read; anything else is junk */
	memmove(q, q + 4, got);
	q[got] = '\0';

	/*
	 * Who is asking.  Only a sender the kernel named (rc XTC_OK) whose
	 * uid is ours may drop an instance.  The library fails closed: when
	 * it cannot name the sender the call fails and the uid is
	 * UINT32_MAX, never a real user.  (Through 2.7 it reported XTC_OK
	 * with uid 0 there, which could not be told from root.)
	 */
	memset(&a, 0, sizeof a);
	if (sscanf(q, "drop %23s %d", name, &port) == 2) {
		if (rc != XTC_OK || uid != (uint32_t)getuid()) {
			hl = snprintf(hdr, sizeof hdr, "denied for uid %s\n",
			    rc != XTC_OK ? "unknown" : "other");
		} else {
			hl = snprintf(hdr, sizeof hdr, "dropped %s:%d\n", name,
			    port);
			(void)drop_instance(name, port);
		}
	} else if (sscanf(q, "who %23s", name) == 1) {
		(void)snprintf(key, sizeof key, "svc:%s", name);
		(void)xtc_reg_visit(D.reg, key, answer_visit, &a, NULL);
		hl = snprintf(hdr, sizeof hdr, "%d instance(s) of %s\n", a.n,
		    name);
	} else {
		hl = snprintf(hdr, sizeof hdr, "unknown query\n");
	}
	(void)gid;
	a.iov[0].iov_base = hdr;
	a.iov[0].iov_len = (size_t)hl;
	(void)xtc_net_send_framev(fd, a.iov, 1 + a.n);
out:
	xtc_net_close(fd);
}

/* Accept control connections until woken. */
static void
ctl_proc(void *arg)
{
	uint32_t rev;
	int fd, rc;

	(void)arg;
	for (;;) {
		rc = xtc_net_accept(D.ctl_fd, &fd);
		if (rc == XTC_E_AGAIN) {
			if (xtc_proc_wait_fd(D.ctl_fd, XTC_IO_READABLE,
				XTC_FOREVER, &rev) != XTC_OK ||
			    (rev & XTC_WAIT_WAKE) != 0)
				return;
			continue;
		}
		if (rc == XTC_E_INVAL)
			return; /* not a listening socket */
		if (rc != XTC_OK) {
			/* Out of descriptors or memory: the connection stays
			 * in the backlog.  Wait for one to close, and try
			 * again.  (A wake that comes meanwhile is kept for the
			 * wait above.) */
			(void)xtc_proc_sleep(10 * MS);
			continue;
		}
		if (xtc_proc_spawn(D.loop, ctl_conn_proc, (void *)(intptr_t)fd,
			NULL, NULL) != XTC_OK)
			xtc_net_close(fd);
	}
}

/*
 * A tool's query: connect, send one frame, print the answer.  A tool
 * that may change something (drop) sends with xtc_net_unix_send_creds,
 * the documented pair of the server's xtc_net_unix_recv_creds; a read
 * only query is a plain frame.  The server reads the peer's credentials
 * from the connection either way.
 */
static void
ask(const char *query)
{
	unsigned char f[64];
	size_t qlen = strlen(query);
	void *ans = NULL;
	size_t n = 0;
	int fd = -1, rc;

	if (xtc_net_unix_dial(D.ctl_path, &fd) != XTC_OK ||
	    xtc_net_setnonblock(fd) != XTC_OK) {
		rc = XTC_E_IO;
	} else if (strncmp(query, "drop ", 5) == 0 && qlen <= sizeof f - 4) {
		f[0] = (unsigned char)(qlen >> 24);
		f[1] = (unsigned char)(qlen >> 16);
		f[2] = (unsigned char)(qlen >> 8);
		f[3] = (unsigned char)qlen;
		memcpy(f + 4, query, qlen);
		rc = xtc_net_unix_send_creds(fd, f, 4 + qlen);
	} else {
		rc = xtc_net_send_frame(fd, query, qlen);
	}
	if (rc != XTC_OK ||
	    xtc_net_recv_frame(fd, &ans, &n, 4096, 2000 * MS) != XTC_OK) {
		printf("> %s: no answer\n", query);
		failures++;
	} else {
		printf("> %s\n%.*s", query, (int)n, (const char *)ans);
	}
	xtc_free(ans);
	if (fd >= 0)
		xtc_net_close(fd);
}

/* ---- watchers ----------------------------------------------------- */

/* A load balancer's view of "search": the events it was told of, and
 * how many times it was asked to re-check. */
struct watcher {
	char events[8][40];
	int n_events;
	int rechecks;
	xtc_pid_t pid;
	int stop;
	int traffic[2]; /* stands in for its clients' sockets */
};

static void
watcher_proc(void *arg)
{
	struct watcher *w = arg;
	uint32_t rev;
	char *m;
	size_t len;

	w->pid = xtc_self();
	if (pipe(w->traffic) != 0 ||
	    xtc_pg_subscribe(D.reg, "watch:search", w->pid) != XTC_OK)
		return;
	while (!w->stop) {
		/*
		 * A load balancer parks on its own traffic.  A notification
		 * ends the park with mail queued (XTC_WAIT_MAILBOX), and a
		 * wake from xtc_pg_wake ends it with XTC_WAIT_WAKE.  Note that
		 * a wake does not end an xtc_recv: that absorbs it and keeps
		 * waiting for mail, which is why the watcher parks here.
		 */
		if (xtc_proc_wait_fd(w->traffic[0], XTC_IO_READABLE,
		    XTC_FOREVER, &rev) != XTC_OK)
			break;
		while (xtc_recv((void **)&m, &len, XTC_NOWAIT) == XTC_OK) {
			if (w->n_events < 8)
				(void)snprintf(w->events[w->n_events++],
				    sizeof w->events[0], "%.*s", (int)len, m);
			xtc_free(m);
		}
		if ((rev & XTC_WAIT_WAKE) != 0 && !w->stop)
			w->rechecks++;
	}
	(void)xtc_pg_unsubscribe(D.reg, "watch:search", w->pid);
	(void)close(w->traffic[0]);
	(void)close(w->traffic[1]);
}

static int
member_visit(xtc_pid_t pid, void *user)
{
	(void)pid;
	(*(int *)user)++;
	return 0;
}

/* ---- health checks ------------------------------------------------ */

/*
 * Probe host:port with a TCP connect under a deadline.  `host` is
 * resolved first, under the same deadline when `bounded`.  Prints the
 * address and which keepalive knobs took.  XTC_OK when it connected.
 */
static int
probe(const char *what, const char *host, int port, int bounded)
{
	xtc_tcp_opts_t o = XTC_TCP_OPTS_INIT;
	int64_t deadline = xtc_clock_mono() + 500 * MS;
	char addr[64];
	uint32_t applied = 0;
	int fd = -1, rc;

	rc = bounded ? xtc_dns_resolve_deadline(host, port, XTC_NET_INET,
			   deadline, addr, sizeof addr) :
		       xtc_dns_resolve(host, port, XTC_NET_INET, addr,
			   sizeof addr);
	if (rc != XTC_OK) {
		printf("health %s (%s): %s\n", what, host,
		    xtc_err_is_timeout(rc) ? "resolver too slow" :
		    "no such host");
		return rc;
	}
	o.keepalive = 1;
	o.keepidle_s = 5;
	if ((rc = xtc_net_dial_deadline(XTC_NET_INET, addr, port, &o,
		 deadline, &fd)) != XTC_OK) {
		printf("health %s (%s -> %s): down\n", what, host, addr);
		return rc;
	}
	(void)xtc_net_apply_tcp_opts(fd, &o, &applied);
	printf("health %s (%s -> %s): up, keepalive %s\n", what, host, addr,
	    (applied & XTC_TCP_APPLIED_KEEPIDLE) != 0 ? "5 s" :
	    (applied & XTC_TCP_APPLIED_KEEPALIVE) != 0 ? "OS idle time" :
							   "off");
	xtc_net_close(fd);
	return XTC_OK;
}

/* A service to probe: a listener that accepts and closes. */
static void
health_target_proc(void *arg)
{
	int lfd = (int)(intptr_t)arg, fd;
	uint32_t rev;

	if (xtc_proc_wait_fd(lfd, XTC_IO_READABLE, 2000 * MS, &rev) == XTC_OK &&
	    xtc_net_accept(lfd, &fd) == XTC_OK)
		xtc_net_close(fd);
	xtc_net_close(lfd);
}

static void
health_checks(void)
{
	struct sockaddr_in sa;
	socklen_t sl = sizeof sa;
	int lfd, port;

	if (xtc_net_listen(XTC_NET_INET, "127.0.0.1", 0, NULL, &lfd) != XTC_OK ||
	    getsockname(lfd, (struct sockaddr *)&sa, &sl) != 0) {
		failures++;
		return;
	}
	port = ntohs(sa.sin_port);
	(void)xtc_net_setnonblock(lfd);
	(void)xtc_proc_spawn(D.loop, health_target_proc, (void *)(intptr_t)lfd,
	    NULL, NULL);
	check(probe("billing", "localhost", port, 0) == XTC_OK,
	    "a live instance is up");
	/* RFC 6761: .invalid never resolves, so the check fails fast with
	 * "no such host" instead of probing anything. */
	check(probe("ledger", "upstream.invalid", 7001, 1) != XTC_OK,
	    "an unresolvable name is not up");
}

/* Put the descriptor limit back, after the control listener has met it. */
static void
limit_back_proc(void *arg)
{
	(void)xtc_proc_sleep(50 * MS);
	(void)setrlimit(RLIMIT_NOFILE, arg);
}

/* A query while the daemon has one descriptor left: the tool's end of
 * the connection takes it, so the daemon cannot accept the other.  It
 * must try again, and answer once it can. */
static void
ask_out_of_fds(const char *query)
{
	static struct rlimit was; /* limit_back_proc may outlast this call */
	struct rlimit one;
	int fd = dup(D.ctl_fd); /* the lowest free number */

	if (fd < 0 || getrlimit(RLIMIT_NOFILE, &was) != 0 ||
	    xtc_proc_spawn(D.loop, limit_back_proc, &was, NULL, NULL) !=
	    XTC_OK) {
		failures++;
		return;
	}
	(void)close(fd);
	one = was;
	one.rlim_cur = (rlim_t)fd + 1;
	/* Valgrind's accept() takes a connection over the limit and drops it. */
	if (getenv("XTC_UNDER_VALGRIND") == NULL)
		check(setrlimit(RLIMIT_NOFILE, &one) == 0, "lower the limit");
	ask(query);
	(void)setrlimit(RLIMIT_NOFILE, &was);
}

struct run {
	xtc_pid_t udp;
	xtc_pid_t ctl;
	xtc_pid_t reaper;
};

/* Two instances of "search" and one of "auth" beat; one search instance
 * stops early and must be forgotten while the others stay. */
static void
driver_proc(void *arg)
{
	static struct svc s[] = { { "search", 7001, 12 },
		{ "search", 7002, 3 }, { "auth", 7101, 12 } };
	static struct watcher lb[2];
	struct run *r = arg;
	int i, members = 0, regn = 0;

	/* Two load balancers watch "search" from the start. */
	for (i = 0; i < 2; i++)
		(void)xtc_proc_spawn(D.loop, watcher_proc, &lb[i], NULL, NULL);
	(void)xtc_proc_sleep(MS);
	(void)xtc_pg_members(D.reg, "watch:search", member_visit, &members);
	printf("watchers of search: %d (members walked: %d)\n",
	    xtc_pg_count(D.reg, "watch:search"), members);
	for (i = 0; i < 3; i++)
		(void)xtc_proc_spawn(D.loop, svc_proc, &s[i], NULL, NULL);
	/* Timings: a long-lived sender beats until 1.1 s; the short one
	 * stops at 0.2 s, so its lease ends at 0.7 s. */
	(void)xtc_proc_sleep(3 * BEAT_NS);
	printf("after 0.3 s: search %d live, auth %d live\n", live("search"),
	    live("auth"));
	check(live("search") == 2 && live("auth") == 1, "all three announced");
	ask("who search");
	ask_out_of_fds("who auth");
	health_checks();
	(void)xtc_proc_sleep(7 * BEAT_NS);
	printf("after 1.0 s: search %d live, auth %d live\n", live("search"),
	    live("auth"));
	check(live("search") == 1, "the silent instance was forgotten");
	check(D.expired == 1, "one lease expired");
	/* The sweep is done: ask every watcher to re-check its view. */
	printf("sweep: woke %d watcher(s)\n", xtc_pg_wake(D.reg,
						"watch:search"));
	ask("drop auth 7101");
	(void)xtc_proc_sleep(BEAT_NS / 2);
	ask("who auth");
	check(live("auth") == 0, "the operator dropped auth");
	printf("supervisor: %d instance procs running\n",
	    xtc_sup_n_children(D.sup));
	(void)xtc_reg_members(D.reg, "svc:search", member_visit, &regn);
	printf("registry: %d entries, %d under svc:search\n",
	    xtc_reg_count(D.reg), regn);
	(void)xtc_proc_sleep(10 * BEAT_NS); /* every lease has run out */
	check(live("search") == 0 && live("auth") == 0,
	    "every instance forgotten once the beats stop");
	for (i = 0; i < 2; i++) {
		int e;

		lb[i].stop = 1;
		(void)xtc_proc_wake(lb[i].pid);
		(void)xtc_proc_sleep(MS);
		printf("load balancer %d saw:", i);
		for (e = 0; e < lb[i].n_events; e++)
			printf(" [%s]", lb[i].events[e]);
		printf(", %d re-check(s)\n", lb[i].rechecks);
		check(lb[i].n_events == 4 && lb[i].rechecks == 1,
		    "each watcher saw two arrivals, two departures, one sweep");
	}
	(void)xtc_sup_stop(D.sup);
	(void)xtc_exit_pid(r->reaper, 0);
	(void)xtc_proc_wake(r->udp);
	(void)xtc_proc_wake(r->ctl);
}

/* The control socket, discod.<pid>.sock in the current directory. */
static int
ctl_open(void)
{
	int rc;

	(void)snprintf(D.ctl_path, sizeof D.ctl_path, "discod.%ld.sock",
	    (long)getpid());
	(void)unlink(D.ctl_path);
	if ((rc = xtc_net_unix_listen(D.ctl_path, &D.ctl_fd)) != XTC_OK)
		return rc;
	return xtc_net_setnonblock(D.ctl_fd);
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
	D.ctl_fd = -1;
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
	    (rc = ctl_open()) != XTC_OK ||
	    (rc = xtc_proc_spawn(D.loop, ctl_proc, NULL, NULL, &r.ctl)) !=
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
	xtc_net_close(D.ctl_fd);
	(void)unlink(D.ctl_path);
	xtc_reg_destroy(D.reg);
	printf("%s\n", failures == 0 ? "OK" : "FAIL");
	return failures == 0 ? 0 : 1;
}
