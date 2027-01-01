/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * examples/08_tnt/echo.c
 *	The canonical tnt example: a TCP echo server, mirroring Tina's
 *	README echo (github.com/pmbanugo/tina).
 *
 *	Each connection is its own Isolate -- no shared socket table, no
 *	lock.  echo_init sets up + submits a recv; echo_handler handles
 *	RECV_COMPLETE -> send, SEND_COMPLETE -> recv, CLOSE_COMPLETE ->
 *	done.  A listener proc accepts and spawns one EchoConnection
 *	Isolate per accepted connection (round-robin across shards).  A
 *	boot Isolate (spec.boot_type) starts that listener:
 *	xtc_tnt_spawn_on is valid only while the system runs, and the
 *	boot Isolate's init is where a program first knows that it does.
 *
 *	--self-test checks the server without a port: a boot Isolate
 *	(spec.boot_type) makes a socketpair, spawns an EchoConnection on
 *	one end from inside the runtime (xtc_tnt_spawn), and plays the
 *	client on the other: it sends a greeting held in its own struct
 *	(xtc_tnt_io_send, which reads the buffer at commit time, so it must
 *	live in the Isolate), receives the echo, formats its report in the
 *	per-turn scratch arena (xtc_tnt_scratch_arena), and messages itself
 *	(xtc_tnt_send) to finish on its next turn, naming the shard it ran
 *	on (xtc_tnt_shard_id).
 *
 *	Compare the Odin original:
 *
 *	    echo_init :: proc(self_raw, args, ctx) -> Effect {
 *	        self := tina.self_as(EchoConnection, self_raw, ctx)
 *	        conn := tina.payload_as(ConnectionArgs, args)
 *	        self.fd = conn.client_fd
 *	        return tina.Effect_Io{operation = IoOp_Recv{fd = self.fd}}
 *	    }
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>
#include <getopt.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#include "xtc_tnt.h"

#include "xtc.h"
#include "xtc_loop.h"
#include "xtc_net.h"
#include "xtc_proc.h"

/* ---- The EchoConnection Isolate ----------------------------------- */

#define ECHO_TYPE 0
#ifndef ECHO_BUFSZ
#define ECHO_BUFSZ 256          /* reactor (recv) buffer bytes */
#endif

/* The Isolate's state -- a typed struct living in a dense arena.  The
 * echoed bytes never land here: the handler keeps the reactor buffer
 * (xtc_tnt_recv_take) and sends that block back (xtc_tnt_io_send_owned,
 * the runtime frees it after the send), so there is no copy. */
typedef struct echo_conn {
	int     fd;
} echo_conn_t;

/* Init args: the accepted client fd. */
typedef struct echo_args {
	int client_fd;
} echo_args_t;

/* Initialize: record the fd and submit the first recv. */
static xtc_tnt_transition_t
echo_init(void *self_raw, const void *args, size_t args_size)
{
	echo_conn_t *self = xtc_tnt_self_as(echo_conn_t, self_raw);
	const echo_args_t *a = args;

	(void)args_size;
	self->fd = a->client_fd;

	if (xtc_tnt_submit_recv(self->fd) != XTC_TNT_IO_OK)
		return xtc_tnt_transition_to_crash(XTC_TNT_FAULT_CONTRACT_VIOLATION);
	return XTC_TNT_TRANSITION_WAIT_IO;
}

/* Handle I/O completions synchronously.  No callbacks, no hidden
 * queues.  If anything fails: let it crash (close + done). */
static xtc_tnt_transition_t
echo_handler(void *self_raw, xtc_tnt_message_t *msg)
{
	echo_conn_t *self = xtc_tnt_self_as(echo_conn_t, self_raw);
	void *buf;

	switch (msg->tag) {
	case XTC_TNT_IO_TAG_RECV_COMPLETE:
		if (msg->body.io.result <= 0) {
			/* peer closed or error -> close */
			(void)xtc_tnt_submit_close(self->fd);
			return XTC_TNT_TRANSITION_WAIT_IO;
		}
		/* Keep the reactor buffer and send it straight back: no
		 * copy.  On a staging failure the buffer is still ours. */
		buf = xtc_tnt_recv_take(msg);
		if (buf == NULL || xtc_tnt_io_send_owned(self->fd, buf,
		    (size_t)msg->body.io.result) != XTC_TNT_IO_OK) {
			xtc_free(buf);
			return xtc_tnt_transition_to_crash(
			    XTC_TNT_FAULT_CONTRACT_VIOLATION);
		}
		return XTC_TNT_TRANSITION_WAIT_IO;

	case XTC_TNT_IO_TAG_SEND_COMPLETE:
		if (msg->body.io.result < 0) {
			(void)xtc_tnt_submit_close(self->fd);
			return XTC_TNT_TRANSITION_WAIT_IO;
		}
		/* echoed; wait for the next chunk */
		(void)xtc_tnt_submit_recv(self->fd);
		return XTC_TNT_TRANSITION_WAIT_IO;

	case XTC_TNT_IO_TAG_CLOSE_COMPLETE:
		return XTC_TNT_TRANSITION_DONE;

	default:
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	}
}

/* ---- Listener (a plain proc, not an Isolate) ---------------------- */

static int            g_listen_fd = -1;
static int            g_port = 0;
static int            g_shards = 1;
static int g_next_shard;
static int g_shutdown;
static pthread_t g_listen_thread;
static int g_listening;         /* g_listen_thread was started */

static void
listener_proc(void *arg)
{
	(void)arg;

	while (!xtc_atomic_load_i32(&g_shutdown, xtc_mo_seq_cst)) {
		for (;;) {
			struct sockaddr_in addr;
			socklen_t alen = sizeof(addr);
			int fd = accept(g_listen_fd, (struct sockaddr *)&addr,
			    &alen);
			echo_args_t ea;
			uint8_t shard;

			if (fd < 0) {
				if (errno == EAGAIN || errno == EWOULDBLOCK)
					break;
				if (errno == EINTR)
					continue;
				/* Out of descriptors, most likely.  The
				 * connection stays in the backlog, so the wait
				 * below would return at once: give one of ours
				 * time to close. */
				(void)xtc_proc_sleep(10LL * 1000 * 1000);
				break;
			}
			{
				xtc_tcp_opts_t t = { .size = sizeof(xtc_tcp_opts_t), .nodelay = 1 };
				(void)xtc_net_apply_tcp_opts(fd, &t, NULL);
				xtc_net_setnonblock(fd);
			}
			ea.client_fd = fd;
			shard =
			    (uint8_t)(xtc_atomic_fetch_add_i32(&g_next_shard, 1,
			                  xtc_mo_seq_cst) %
			        g_shards);
			if (xtc_tnt_spawn_on(shard, ECHO_TYPE, &ea, sizeof(ea))
			    != XTC_TNT_SPAWN_OK) {
				close(fd);
			}
		}

		{
			uint32_t revents = 0;
			(void)xtc_proc_wait_fd(g_listen_fd, XTC_IO_READABLE,
			    100LL * 1000 * 1000, &revents);
		}
	}
}


/* ---- The boot Isolate: start listening once the runtime is up ----- */

#define BOOT_TYPE 1

static void *listen_thread(void *arg);

/*
 * The runtime spawns one Isolate of spec.boot_type on shard 0 once every
 * shard exists, and its init is the first moment the program may hand
 * the runtime work: xtc_tnt_spawn_on is valid only while the system
 * runs, and code outside it cannot see when that begins.  So the accept
 * loop starts here and not in main, where a connection accepted early
 * could only be closed.  The Isolate keeps no state and ends at once.
 */
static xtc_tnt_transition_t
boot_init(void *self_raw, const void *args, size_t args_size)
{
	(void)self_raw;
	(void)args;
	(void)args_size;

	/* If a SIGINT or SIGTERM arrived while the runtime was starting,
	 * start no listener and ask for the stop again, from inside the
	 * runtime.  The signal handler asked already; a second request is
	 * harmless, and with it the example does not depend on what
	 * becomes of a request made before the system was up. */
	if (xtc_atomic_load_i32(&g_shutdown, xtc_mo_seq_cst)) {
		xtc_tnt_stop();
		return XTC_TNT_TRANSITION_DONE;
	}

	/* If the listener thread cannot be started there is nothing to
	 * serve: stop, and main reports the failure. */
	if (pthread_create(&g_listen_thread, NULL, listen_thread, NULL) != 0) {
		xtc_tnt_stop();
		return XTC_TNT_TRANSITION_DONE;
	}
	g_listening = 1;
	return XTC_TNT_TRANSITION_DONE;
}

/* Never called: boot_init ends the Isolate. */
static xtc_tnt_transition_t
boot_handler(void *self_raw, xtc_tnt_message_t *msg)
{
	(void)self_raw;
	(void)msg;
	return XTC_TNT_TRANSITION_DONE;
}

/* ---- --self-test: a client Isolate against one EchoConnection ----- */

#define CHECK_TYPE 2
#define TAG_FINISH (XTC_TNT_USER_TAG_BASE + 1)

static const char greeting[] = "hello, isolate";

typedef struct check_conn {
	int fd;                 /* the client end */
	int peer_fd;            /* the EchoConnection's end */
	char out[32];           /* the greeting, read at commit time */
	int ok;
} check_conn_t;

static int g_self_test_ok;

static xtc_tnt_transition_t
check_init(void *self_raw, const void *args, size_t args_size)
{
	check_conn_t *self = xtc_tnt_self_as(check_conn_t, self_raw);
	xtc_tnt_handle_t echo;
	echo_args_t ea;
	int sv[2];

	(void)args;
	(void)args_size;
	if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0)
		return xtc_tnt_transition_to_crash(XTC_TNT_FAULT_INIT_FAILED);
	(void)xtc_net_setnonblock(sv[0]);
	(void)xtc_net_setnonblock(sv[1]);
	self->fd = sv[0];
	self->peer_fd = sv[1];
	ea.client_fd = sv[1];
	if (xtc_tnt_spawn(ECHO_TYPE, &ea, sizeof ea, &echo) !=
	    XTC_TNT_SPAWN_OK)
		return xtc_tnt_transition_to_crash(XTC_TNT_FAULT_SPAWN_FAILED);
	memcpy(self->out, greeting, sizeof greeting);
	if (xtc_tnt_io_send(self->fd, self->out, sizeof greeting - 1) !=
	    XTC_TNT_IO_OK)
		return xtc_tnt_transition_to_crash(XTC_TNT_FAULT_INIT_FAILED);
	return XTC_TNT_TRANSITION_WAIT_IO;
}

static xtc_tnt_transition_t
check_handler(void *self_raw, xtc_tnt_message_t *msg)
{
	check_conn_t *self = xtc_tnt_self_as(check_conn_t, self_raw);
	char *line;
	uint8_t shard;

	switch (msg->tag) {
	case XTC_TNT_IO_TAG_SEND_COMPLETE:
		(void)xtc_tnt_submit_recv(self->fd);
		return XTC_TNT_TRANSITION_WAIT_IO;
	case XTC_TNT_IO_TAG_RECV_COMPLETE:
		self->ok = msg->body.io.result == (int)sizeof greeting - 1 &&
		    memcmp(msg->body.io.buffer, greeting,
		        sizeof greeting - 1) == 0;
		/* A per-turn temporary: the arena resets after this handler. */
		line = xtc_tnt_scratch_arena(96);
		if (line != NULL) {
			(void)snprintf(line, 96, "self-test: echoed %d bytes: %s",
			    (int)msg->body.io.result, self->ok ? "ok" : "WRONG");
			printf("%s\n", line);
		}
		/* Finish on the next turn, as a message to this Isolate. */
		shard = xtc_tnt_shard_id();
		(void)xtc_tnt_send(xtc_tnt_self(), TAG_FINISH, &shard,
		    sizeof shard);
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	case TAG_FINISH:
		printf("self-test: the client ran on shard %u\n",
		    (unsigned)*xtc_tnt_payload_as(uint8_t, msg));
		(void)xtc_tnt_submit_close(self->fd);
		return XTC_TNT_TRANSITION_WAIT_IO;
	case XTC_TNT_IO_TAG_CLOSE_COMPLETE:
		/* Closing our end ends the EchoConnection: its recv sees 0. */
		g_self_test_ok = self->ok;
		xtc_tnt_stop();
		return XTC_TNT_TRANSITION_DONE;
	default:
		return XTC_TNT_TRANSITION_WAIT_MESSAGE;
	}
}

/* ---- Spec --------------------------------------------------------- */

static const xtc_tnt_type_t echo_types[] = {
	{
		.id = ECHO_TYPE,
		.name = "EchoConnection",
		.slot_count = 4096,
		.stride = sizeof(echo_conn_t),
		.working_memory_size = 0,
		.mailbox_capacity = 16,
		.budget_weight = 256,
		.init_fn = echo_init,
		.handler_fn = echo_handler,
	},
	{
		.id = BOOT_TYPE,
		.name = "Boot",
		.slot_count = 1,
		.stride = 1,            /* no state */
		.working_memory_size = 0,
		.mailbox_capacity = 1,
		.budget_weight = 1,
		.init_fn = boot_init,
		.handler_fn = boot_handler,
	},
	{
		.id = CHECK_TYPE,
		.name = "SelfTestClient",
		.slot_count = 1,
		.stride = sizeof(check_conn_t),
		.working_memory_size = 0,
		.mailbox_capacity = 4,
		.budget_weight = 1,
		.init_fn = check_init,
		.handler_fn = check_handler,
	},
};

static void
on_signal(int sig)
{
	(void)sig;
	xtc_atomic_store_i32(&g_shutdown, 1, xtc_mo_seq_cst);
	xtc_tnt_stop();
}

/* The listener is a plain proc on a loop of its own.  The loop belongs
 * to the listener's thread, which makes it, runs it, and destroys it; no
 * other thread holds its handle.  boot_init starts the thread, once the
 * runtime is up.  The loop's run ends when listener_proc returns, which
 * it does within 100 ms of g_shutdown being set (the timeout of its
 * wait); main sets the flag and joins the thread. */

static void *
listen_thread(void *arg)
{
	(void)arg;
	xtc_loop_t *loop;
	xtc_pid_t pid;
	xtc_proc_opts_t popts = XTC_PROC_OPTS_INIT;

	if (xtc_loop_create(&loop) != XTC_OK)
		return NULL;
	popts.name = "tnt-listener";
	(void)xtc_proc_spawn(loop, listener_proc, NULL, &popts, &pid);
	(void)xtc_loop_run(loop);
	xtc_loop_destroy(loop);
	return NULL;
}

static void
usage(FILE *fp, const char *prog)
{
	fprintf(fp,
	    "Usage: %s [-p PORT] [-s SHARDS] [PORT [SHARDS]]\n"
	    "\n"
	    "tnt echo server: every accepted TCP connection on 127.0.0.1 is\n"
	    "its own Isolate; bytes received are sent back.\n"
	    "\n"
	    "  -p, --port=PORT      listen port, 1..65535 (default 7777)\n"
	    "  -s, --shards=N       shard count, 1..8 (default 1)\n"
	    "      --self-test      check the echo over a socketpair, no port\n"
	    "      --help           show this help and exit\n"
	    "\n"
	    "PORT and SHARDS may also be given positionally.  Stop with\n"
	    "SIGINT or SIGTERM.\n",
	    prog);
}

/* A decimal in [lo, hi], or -1.  atoi would turn "--help" into port 0
 * (then silently 7777) and "abc" into 0. */
static long
parse_range(const char *what, const char *s, long lo, long hi)
{
	char *end;
	long v;

	errno = 0;
	v = strtol(s, &end, 10);
	if (errno != 0 || end == s || *end != '\0' || v < lo || v > hi) {
		fprintf(stderr, "echo: invalid %s '%s' (want %ld..%ld)\n",
		    what, s, lo, hi);
		return -1;
	}
	return v;
}

static int g_self_test;

/* 0 = run, 1 = --help shown, -1 = bad arguments (usage on stderr). */
static int
parse_args(int argc, char **argv, int *port, int *shards)
{
	enum { OPT_HELP = 1000, OPT_SELF_TEST };
	static const struct option longopts[] = {
		{ "port",   required_argument, NULL, 'p' },
		{ "shards", required_argument, NULL, 's' },
		{ "self-test", no_argument,    NULL, OPT_SELF_TEST },
		{ "help",   no_argument,       NULL, OPT_HELP },
		{ NULL, 0, NULL, 0 }
	};
	long v;
	int c;

	while ((c = getopt_long(argc, argv, "p:s:", longopts, NULL)) != -1) {
		switch (c) {
		case 'p':
			if ((v = parse_range("port", optarg, 1, 65535)) < 0)
				return -1;
			*port = (int)v;
			break;
		case 's':
			if ((v = parse_range("shard count", optarg, 1, 8)) < 0)
				return -1;
			*shards = (int)v;
			break;
		case OPT_HELP:
			usage(stdout, argv[0]);
			return 1;
		case OPT_SELF_TEST:
			g_self_test = 1;
			break;
		default:
			usage(stderr, argv[0]);
			return -1;
		}
	}
	/* Positional form, kept for test/tnt/test_tnt_echo.sh. */
	if (optind < argc) {
		if ((v = parse_range("port", argv[optind++], 1, 65535)) < 0)
			return -1;
		*port = (int)v;
	}
	if (optind < argc) {
		if ((v = parse_range("shard count", argv[optind++], 1, 8)) < 0)
			return -1;
		*shards = (int)v;
	}
	if (optind < argc) {
		usage(stderr, argv[0]);
		return -1;
	}
	return 0;
}

int
main(int argc, char **argv)
{
	xtc_tnt_spec_t spec = XTC_TNT_SPEC_INIT;
	xtc_tcp_opts_t topts = XTC_TCP_OPTS_INIT;
	int port = 7777, shards = 1, rc;

	if ((rc = parse_args(argc, argv, &port, &shards)) != 0)
		return rc > 0 ? 0 : 2;
	g_port = port;
	g_shards = shards;

	xtc_atomic_store_i32(&g_next_shard, 0, xtc_mo_relaxed);
	xtc_atomic_store_i32(&g_shutdown, 0, xtc_mo_relaxed);

	if (g_self_test) {
		/* The client boots on shard 0 and spawns its own server. */
		spec.name = "tnt-echo-self-test";
		spec.types = echo_types;
		spec.n_types = 3;
		spec.shard_count = 1;
		spec.scratch_size = 4096;
		spec.recv_buf_size = ECHO_BUFSZ;
		spec.boot_type = CHECK_TYPE;
		if (xtc_tnt_run(&spec) != 0 || !g_self_test_ok) {
			printf("self-test: FAILED\n");
			return 1;
		}
		printf("self-test: OK\n");
		return 0;
	}

	signal(SIGINT, on_signal);
	signal(SIGTERM, on_signal);
	signal(SIGPIPE, SIG_IGN);

	topts.reuseaddr = 1;
	if (xtc_net_listen(XTC_NET_INET, "127.0.0.1", g_port, &topts,
	    &g_listen_fd) != XTC_OK) {
		fprintf(stderr, "echo: failed to bind 127.0.0.1:%d\n", g_port);
		return 1;
	}
	xtc_net_setnonblock(g_listen_fd);

	fprintf(stderr, "tnt-echo: listening on 127.0.0.1:%d (%d shard%s)\n",
	    g_port, g_shards, g_shards == 1 ? "" : "s");
	fflush(stderr);

	/* Boot the tnt runtime (blocks until xtc_tnt_stop).  The port is
	 * already listening; connections wait in its backlog until
	 * boot_init starts the accept loop. */
	spec.name = "tnt-echo";
	spec.types = echo_types;
	spec.n_types = 2;
	spec.shard_count = g_shards;
	spec.scratch_size = 65536;
	spec.recv_buf_size = ECHO_BUFSZ;
	spec.boot_type = BOOT_TYPE;

	(void)xtc_tnt_run(&spec);

	/* Shutdown.  A run that ended with no listener and no signal did
	 * not start: the runtime failed to boot, or the listener thread. */
	rc = !g_listening && !xtc_atomic_load_i32(&g_shutdown, xtc_mo_seq_cst);
	xtc_atomic_store_i32(&g_shutdown, 1, xtc_mo_seq_cst);
	if (g_listening)
		pthread_join(g_listen_thread, NULL);
	close(g_listen_fd);
	if (rc)
		fprintf(stderr, "echo: failed to start\n");
	return rc;
}
