/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/main.c
 *	sqlxtc-server entry point.  Wires up xtc_app, xtc_res, the
 *	listener xtc_proc, the SQLite mutex methods, and per-connection
 *	procs.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>
#include <getopt.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/file.h>
#include <sys/socket.h>

#include "xtc.h"
#include "xtc_app.h"
#include "xtc_blocking.h"
#include "xtc_exec.h"
#include "xtc_fs.h"
#include "xtc_io.h"
#include "xtc_log.h"
#include "xtc_loop.h"
#include "xtc_net.h"
#include "xtc_orc.h"
#include "xtc_proc.h"
#include "xtc_res.h"
#include "xtc_runtime.h"

#include "bufmgr.h"   /* BM_NUMA_*: --storage-numa */
#include "conn.h"
#include "db.h"
#include "engine.h"
extern int metrics_spawn(xtc_loop_t *loop, xtc_res_t *res, int *conn_count,
    int64_t *queries_total, xtc_pid_t *out_pid);
extern void metrics_stop(void);

typedef struct server_cfg {
	const char *host;
	int         port;
	const char *db_path;
	int         cores;
	int64_t     max_memory;
	int         max_clients;
	int64_t     max_iops;
	int         max_databases;
	const char *storage_path;        /* libxtc-native engine file (NULL = off) */
	unsigned int storage_frames;     /* xstore buffer-pool frames (0 = default) */
	int          storage_direct;     /* open the page store with direct I/O */
	int          storage_adaptive;   /* GA-tuned adaptive writeback */
	int          storage_numa;       /* buffer-pool placement, BM_NUMA_* */
	int          storage_huge;       /* buffer pool on huge pages */
	int         shared_handle;       /* 1 default; --no-shared turns off */
	int         threads;             /* worker loops; 0 = auto (ncpus) */
	int         verbose;
} server_cfg_t;

#define SERVER_CFG_DEFAULT { \
	.host = "0.0.0.0",    \
	.port = 15432,        \
	.db_path = ":memory:",\
	.cores = 0,           \
	.max_memory = 0,      \
	.max_clients = 1000,  \
	.max_iops = 0,        \
	.max_databases = 16,  \
	.storage_path = NULL, \
	.storage_frames = 0,  \
	.shared_handle = 1,   \
	.threads = 1,         \
	.verbose = 0          \
}

typedef struct server {
	server_cfg_t  cfg;
	db_t         *db;
	xtc_res_t    *res;
	xtc_app_t    *app;            /* supervised multi-loop application */
	xtc_loop_t   *loop;            /* loop 0: listener, metrics, storage */
	xtc_exec_t   *exec;           /* N worker loops (NULL if single-loop) */
	int           n_loops;
	unsigned next_loop; /* round-robin cursor for conn placement */
	int           listen_fd;

	int conn_count;
	int64_t queries_total;

	int64_t iops_tokens;
	int64_t          iops_refill_ns;
	int64_t          iops_last_refill;

	int shutdown_requested;
} server_t;

static server_t g_server;

/* A storage proc that cannot be restarted exited, or one that can ran
 * out of restarts (sx_storage_on_failure; runs on a proc on loop 0).
 * Stop the server through the SIGTERM path -- the drain_on_signal
 * handler only writes its self-pipe -- and exit non-zero. */
static int g_storage_failed;

static void
storage_failed(const char *what, void *arg)
{
	(void)arg;
	if (xtc_atomic_exchange_i32(&g_storage_failed, 1, xtc_mo_seq_cst))
		return;
	XTC_LOG_ERROR_F("sqlxtc: storage proc %s exited; stopping the server",
	    what);
	(void)kill(getpid(), SIGTERM);
}

void
server_inc_conn(server_t *s)
{
	xtc_atomic_fetch_add_i32(&s->conn_count, 1, xtc_mo_seq_cst);
}

void
server_dec_conn(server_t *s)
{
	xtc_atomic_fetch_sub_i32(&s->conn_count, 1, xtc_mo_seq_cst);
}

static void
rate_limit_init(server_t *s)
{
	if (s->cfg.max_iops > 0) {
		xtc_atomic_store_i64(&s->iops_tokens, s->cfg.max_iops,
		    xtc_mo_seq_cst);
		s->iops_refill_ns = 1000000000LL;
		s->iops_last_refill = xtc_clock_mono();
	}
}

static void
rate_limit_refill(server_t *s)
{
	int64_t now;
	if (s->cfg.max_iops <= 0) return;
	now = xtc_clock_mono();
	if (now - s->iops_last_refill >= s->iops_refill_ns) {
		xtc_atomic_store_i64(&s->iops_tokens, s->cfg.max_iops,
		    xtc_mo_seq_cst);
		s->iops_last_refill = now;
	}
}

static int
pin_to_cores(int n_cores)
{
#ifdef __linux__
	cpu_set_t cpuset;
	int i;
	if (n_cores <= 0) return 0;
	CPU_ZERO(&cpuset);
	for (i = 0; i < n_cores; i++) CPU_SET(i, &cpuset);
	if (sched_setaffinity(0, sizeof(cpuset), &cpuset) < 0) {
		fprintf(stderr,
		        "warning: sched_setaffinity failed: %s\n",
		        strerror(errno));
		return -1;
	}
	return 0;
#else
	(void)n_cores;
	return 0;
#endif
}

/*
 * One server per store.  A second server on the same files used to start:
 * its open found the base not marked clean, rebuilt the page file and
 * renamed a compacted log over the first server's, which kept appending
 * to the unlinked old log -- so commits it acknowledged afterwards were
 * gone at the next start (test_sqlxtc_exclusive.sh).  An exclusive,
 * non-blocking flock on <store>.lock, held for the process's life (the
 * kernel drops it when the process dies, so kill -9 leaves nothing
 * stale), refuses the second server before it touches the files.
 * Returns the held fd, or -1 (errno: EWOULDBLOCK = another server).
 */
static int
store_lock(const char *store)
{
	char p[1100];
	int fd;
	(void)snprintf(p, sizeof p, "%s.lock", store);
	if ((fd = open(p, O_RDWR | O_CREAT | O_CLOEXEC, 0600)) < 0)
		return -1;
	if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
		int e = errno;
		(void)close(fd);
		errno = e;
		return -1;
	}
	return fd;
}

/* Stop taking connections: unlisten so new connects are refused rather
 * than queued on a socket nobody will accept from. */
static void
stop_accepting(server_t *srv)
{
	if (srv->listen_fd >= 0) {
		xtc_net_close(srv->listen_fd);
		srv->listen_fd = -1;
	}
}

/*
 * The drain's bounds (docs/examples/sqlxtc.md, "Stopping the server").
 * A connection still running a statement DRAIN_GRACE_NS after SIGTERM is
 * cancelled (conn_drain).  If connections are still running at
 * DRAIN_BOUND_NS, the process exits 1 without closing the store
 * (drain_abandon).
 */
#define DRAIN_GRACE_NS (5LL * 1000 * 1000 * 1000)
#define DRAIN_BOUND_NS (10LL * 1000 * 1000 * 1000)

/*
 * End the process without closing the store, because connection procs
 * that never finished their teardown may hold engine locks the close
 * would wait on forever.  The store is as a crash leaves it: every
 * acknowledged commit is in the WAL, and the next start recovers it
 * (replays the nursery, rebuilds the indexes).  Writes to stderr
 * directly: the log ring may never be drained again.
 */
static void
drain_abandon(const char *why)
{
	fprintf(stderr, "sqlxtc: %s: %d connection(s) still running; exiting "
	    "without closing the store (the next start recovers it as after "
	    "a crash)\n", why, conn_live());
	_exit(1);
}

/*
 * The drain's watchdog, on a blocking-pool thread: a statement that never
 * returns can hold the loop the listener runs on, and a loop thread that
 * never yields keeps xtc_app_run from returning, so neither can end the
 * process.  Returns once every connection proc is gone, else exits at
 * DRAIN_BOUND_NS.
 */
static int
drain_watch(void *arg)
{
	int64_t t0 = xtc_clock_mono();

	(void)arg;
	while (conn_live() > 0) {
		if (xtc_clock_mono() - t0 >= DRAIN_BOUND_NS)
			drain_abandon("the drain timed out");
		(void)xtc_thrd_sleep_ns(10LL * 1000 * 1000);
	}
	return 0;
}

static void
listener_proc(void *arg)
{
	server_t *srv = arg;
	void *msg; size_t msg_len;
	xtc_tcp_opts_t nodelay = { .size = sizeof(xtc_tcp_opts_t), .nodelay = 1 };

	while (!xtc_atomic_load_i32(&srv->shutdown_requested, xtc_mo_seq_cst)) {
		rate_limit_refill(srv);
		for (;;) {
			int fd = -1, arc;
			conn_opts_t opts;
			xtc_pid_t pid;

			/* xtc_net_accept: non-blocking + CLOEXEC + no-SIGPIPE, and
			 * errno mapped to XTC_E_*.  Out of descriptors (EMFILE /
			 * ENFILE -> XTC_E_RESOURCE) must not spin on the still-
			 * readable listen fd: back off 10 ms so connections close
			 * and free descriptors, then retry. */
			arc = xtc_net_accept(srv->listen_fd, &fd);
			if (arc == XTC_E_AGAIN)
				break;                    /* drained */
			if (arc == XTC_E_RESOURCE || arc == XTC_E_NOMEM) {
				(void)xtc_proc_sleep(10LL * 1000 * 1000);
				break;
			}
			if (arc != XTC_OK)
				break;                    /* transient; wait for readiness */

			if (srv->cfg.max_clients > 0 &&
			    xtc_atomic_load_i32(&srv->conn_count,
			        xtc_mo_seq_cst) >= srv->cfg.max_clients) {
				const char *reject =
				    "{\"err\":\"max_clients\"}\n";
				(void)send(fd, reject, strlen(reject),
				    MSG_DONTWAIT | MSG_NOSIGNAL);
				xtc_net_close(fd);
				continue;
			}

			/* Disable Nagle via the portable helper (the fd is already
			 * non-blocking from xtc_net_accept). */
			(void)xtc_net_apply_tcp_opts(fd, &nodelay, NULL);

			memset(&opts, 0, sizeof opts);
			opts.fd = fd;
			opts.db = srv->db;
			opts.res = srv->res;
			opts.server = srv;
			opts.max_memory = srv->cfg.max_memory;
			if (srv->cfg.max_iops > 0) {
				opts.iops_tokens =
				    (int64_t *)&srv->iops_tokens;
				opts.iops_cap = srv->cfg.max_iops;
			}

			/* Place the connection on a worker loop (round-robin
			 * across the executor); single-loop mode uses loop 0. */
			xtc_loop_t *cl = srv->loop;
			if (srv->exec != NULL && srv->n_loops > 1)
				cl = xtc_exec_loop(srv->exec,
				    (int)(xtc_atomic_fetch_add_u32(
				              &srv->next_loop, 1,
				              xtc_mo_seq_cst) %
				        (unsigned)srv->n_loops));
			/* Count it BEFORE the spawn (as rexis does): the proc
			 * runs on another loop and can exit -- and decrement --
			 * before conn_spawn returns, which drove the count
			 * below zero for a moment. */
			server_inc_conn(srv);
			if (conn_spawn(cl, &opts, &pid) != XTC_OK) {
				server_dec_conn(srv);
				xtc_net_close(fd);
			}
		}

		/* Wait for the next connection arrival.  Wakes exactly when
		 * the listen fd is readable, so idle CPU is zero. */
		{
			uint32_t revents = 0;
			(void)xtc_proc_wait_fd(srv->listen_fd,
			    XTC_IO_READABLE,
			    100LL * 1000 * 1000,  /* 100ms cap to re-check shutdown */
			    &revents);
			if (revents & XTC_WAIT_MAILBOX) {
				while (xtc_recv(&msg, &msg_len, 0) == XTC_OK) {
					if (xtc_app_is_shutdown_msg(msg, msg_len))
						xtc_atomic_store_i32(
						    &srv->shutdown_requested, 1,
						    xtc_mo_seq_cst);
					if (msg) xtc_free(msg);
				}
			}
		}
	}

	/*
	 * Drain requested (SIGTERM / SIGINT, via xtc_app_drain_on_signal).
	 * Every loop is still running.  First close every connection
	 * (conn_drain): a statement running finishes and is answered, a
	 * request not started is refused, an open transaction is rolled back,
	 * and the wait ends only when every connection proc has finished its
	 * teardown.  A connection proc still parked when the loops halt keeps
	 * what it held for good (a row-log stripe lock, a page latch, an RCU
	 * read side), and the close in main() would wait on it forever.  The
	 * watchdog bounds the whole wait (drain_watch).  Then stop the storage
	 * procs HERE, from a proc: the checkpointer finishes any checkpoint
	 * and exits, then the WAL writer, trickler and provider stop.  Then
	 * return; the drain halts the loops and main() flushes and closes the
	 * store.  Stopping them after the loops were halted is what used to
	 * hang shutdown for 20 s.
	 */
	XTC_LOG_INFO_F("sqlxtc draining: no new connections; closing %d "
	    "connection(s)", conn_live());
	stop_accepting(srv);
	if (xtc_blocking_submit(drain_watch, NULL) != XTC_OK)
		XTC_LOG_WARN_F("sqlxtc draining: no watchdog thread; the drain "
		    "is not bounded");
	conn_drain(DRAIN_GRACE_NS);
	XTC_LOG_INFO_F("sqlxtc connections closed; stopping the storage procs");
	metrics_stop();                  /* no log drain left on the pool */
	sx_storage_quiesce();            /* no-op if the store is not running */
	XTC_LOG_INFO_F("sqlxtc storage quiesced");
}

static void
usage(FILE *fp, const char *prog)
{
	fprintf(fp,
	    "Usage: %s [options]\n"
	    "\nsqlxtc: a networked, threaded SQL engine built on libxtc.\n\n"
	    "Options:\n"
	    "  -h, --host=ADDR       bind addr (default 0.0.0.0)\n"
	    "  -p, --port=PORT       bind port (default 15432)\n"
	    "  -d, --db=PATH         database path (default :memory:); the\n"
	    "                        store is PATH.xstore (the page file) and\n"
	    "                        PATH.xstore-wal (the log and the rows)\n"
	    "  -c, --cores=N         pin to N cores\n"
	    "  -m, --max-memory=N    cap on connection buffer memory, bytes\n"
	    "                        (a result past it gets {\"err\":\"OOM\"})\n"
	    "  -n, --max-clients=N   max concurrent clients (default 1000)\n"
	    "  -i, --max-iops=N      queries/sec cap (0 unlimited)\n"
	    "  -D, --max-databases=N max ATTACHed dbs (default 16)\n"
	    "      --storage=PATH    libxtc-native durable engine file\n"
	    "                        (default: derived from --db)\n"
	    "      --storage-frames=N  xstore buffer-pool pages (4 KiB each;\n"
	    "                        0, the default, sizes it from the store\n"
	    "                        and this host: a quarter of the store's\n"
	    "                        page file and run files, at most a quarter\n"
	    "                        of the memory this process may use and\n"
	    "                        1 GiB of frames, at least 256 pages)\n"
	    "      --storage-direct    open the page file with O_DIRECT (the\n"
	    "                        log segments and run files are not)\n"
	    "      --storage-adaptive  adaptive writeback pacing\n"
	    "      --storage-claim=N   CLOCK sweep bound: after N passed-over\n"
	    "                        frames, take the next idle one\n"
	    "                        (default 128; 0 = unbounded)\n"
	    "      --storage-numa=P    buffer-pool placement: off (default,\n"
	    "                        first touch), local (the starting\n"
	    "                        thread's NUMA node), interleave (an\n"
	    "                        equal share on every node)\n"
	    "      --storage-huge      buffer pool on huge pages\n"
	    "      --checkpoint-mb=N   flush the row log's nursery once the log\n"
	    "                        written since the last flush passes N MiB\n"
	    "                        (default 64)\n"
	    "      --no-shared       accepted for compatibility (every connection\n"
	    "                        always has its own handle and transaction)\n"
	    "  -t, --threads=N       worker loops (default 1; >1 = parallel,\n"
	    "                        connection-per-proc across N OS threads)\n"
	    "  -v, --verbose\n"
	    "      --help\n",
	    prog);
}

static int
parse_args(int argc, char **argv, server_cfg_t *cfg)
{
	enum { OPT_NO_SHARED = 1000, OPT_HELP, OPT_STORAGE, OPT_STORAGE_FRAMES,
	       OPT_STORAGE_DIRECT, OPT_STORAGE_ADAPTIVE, OPT_CKPT_MB,
	       OPT_STORAGE_CLAIM, OPT_STORAGE_NUMA, OPT_STORAGE_HUGE };
	static struct option lo[] = {
		{ "host", required_argument, NULL, 'h' },
		{ "port", required_argument, NULL, 'p' },
		{ "db",   required_argument, NULL, 'd' },
		{ "cores", required_argument, NULL, 'c' },
		{ "max-memory", required_argument, NULL, 'm' },
		{ "max-clients", required_argument, NULL, 'n' },
		{ "max-iops", required_argument, NULL, 'i' },
		{ "max-databases", required_argument, NULL, 'D' },
		{ "storage", required_argument, NULL, OPT_STORAGE },
		{ "storage-frames", required_argument, NULL, OPT_STORAGE_FRAMES },
		{ "storage-direct", no_argument, NULL, OPT_STORAGE_DIRECT },
		{ "storage-adaptive", no_argument, NULL, OPT_STORAGE_ADAPTIVE },
		{ "storage-claim", required_argument, NULL, OPT_STORAGE_CLAIM },
		{ "storage-numa", required_argument, NULL, OPT_STORAGE_NUMA },
		{ "storage-huge", no_argument, NULL, OPT_STORAGE_HUGE },
		{ "checkpoint-mb", required_argument, NULL, OPT_CKPT_MB },
		{ "no-shared", no_argument, NULL, OPT_NO_SHARED },
		{ "threads", required_argument, NULL, 't' },
		{ "verbose", no_argument, NULL, 'v' },
		{ "help", no_argument, NULL, OPT_HELP },
		{ NULL, 0, NULL, 0 }
	};
	int c;
	*cfg = (server_cfg_t)SERVER_CFG_DEFAULT;
	while ((c = getopt_long(argc, argv, "h:p:d:c:m:n:i:D:t:v",
	                        lo, NULL)) != -1) {
		switch (c) {
		case 'h': cfg->host = optarg; break;
		case 'p': cfg->port = atoi(optarg); break;
		case 'd': cfg->db_path = optarg; break;
		case 'c': cfg->cores = atoi(optarg); break;
		case 'm': cfg->max_memory = atoll(optarg); break;
		case 'n': cfg->max_clients = atoi(optarg); break;
		case 'i': cfg->max_iops = atoll(optarg); break;
		case 'D': cfg->max_databases = atoi(optarg); break;
		case 't': cfg->threads = atoi(optarg); break;
		case OPT_STORAGE: cfg->storage_path = optarg; break;
		case OPT_STORAGE_FRAMES: cfg->storage_frames = (unsigned)atoi(optarg); break;
		case OPT_STORAGE_DIRECT: cfg->storage_direct = 1; break;
		case OPT_STORAGE_ADAPTIVE: cfg->storage_adaptive = 1; break;
		case OPT_STORAGE_CLAIM:
			sx_storage_set_claim((uint32_t)strtoul(optarg, NULL, 10));
			break;
		case OPT_STORAGE_NUMA:
			if (strcmp(optarg, "off") == 0)
				cfg->storage_numa = BM_NUMA_OFF;
			else if (strcmp(optarg, "local") == 0)
				cfg->storage_numa = BM_NUMA_LOCAL;
			else if (strcmp(optarg, "interleave") == 0)
				cfg->storage_numa = BM_NUMA_INTERLEAVE;
			else {
				fprintf(stderr, "sqlxtc: --storage-numa=%s: want "
				    "off, local or interleave\n", optarg);
				return -1;
			}
			break;
		case OPT_STORAGE_HUGE: cfg->storage_huge = 1; break;
		case OPT_CKPT_MB:
			sx_storage_set_checkpoint((uint64_t)strtoull(optarg, NULL, 10) << 20);
			break;
		case 'v': cfg->verbose = 1; break;
		case OPT_NO_SHARED: cfg->shared_handle = 0; break;
		case OPT_HELP: usage(stdout, argv[0]); return 1;
		default: usage(stderr, argv[0]); return -1;
		}
	}
	return 0;
}

/*
 * Remove an in-memory database's store at a clean exit: the page file,
 * its lock and double-write files, and the -wal directory with its
 * segments, MANIFEST and run files.  Nothing else ever opens it (its
 * name carries the pid), and nothing in it outlives the process's
 * ":memory:" contract.  A crash leaves it, as any store.
 */
static void
mem_store_rm(const char *path)
{
	char d[1100], p[1400];
	xtc_fs_dir_t *dh;
	const char *name;

	snprintf(d, sizeof d, "%s-wal", path);
	if (xtc_fs_dir_open(d, &dh) == XTC_OK) {
		while (xtc_fs_dir_next(dh, &name) == XTC_OK && name != NULL) {
			if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0)
				continue;
			snprintf(p, sizeof p, "%s/%s", d, name);
			(void)xtc_fs_unlink(p);
		}
		xtc_fs_dir_close(dh);
		(void)xtc_fs_rmdir(d);
	}
	(void)xtc_fs_unlink(path);
	snprintf(p, sizeof p, "%s.dwb", path);
	(void)xtc_fs_unlink(p);
	snprintf(p, sizeof p, "%s.lock", path);
	(void)xtc_fs_unlink(p);
}

static const char *g_mem_store;      /* the in-memory database's store */

/* At exit(), so a server that cannot start (its port is taken) removes
 * the store it had already opened, as one that ran and stopped does. */
static void
mem_store_atexit(void)
{
	mem_store_rm(g_mem_store);
}

/* A fiber's stack.  It holds an expression SQL_MAX_EXPR_DEPTH deep in the
 * last SELECT VX_NEST_STACK lets in (vexec.c).  A build without
 * optimization, or with AddressSanitizer, has frames up to six times the
 * size (gcc defines __SANITIZE_ADDRESS__ for it, clang a feature). */
#ifndef __has_feature
#define __has_feature(x) 0
#endif
#if defined(__OPTIMIZE__) && !defined(__SANITIZE_ADDRESS__) && \
    !__has_feature(address_sanitizer)
#define SQL_FIBER_STACK (512u * 1024u)
#else
#define SQL_FIBER_STACK (2048u * 1024u)
#endif

int
main(int argc, char **argv)
{
	server_t *srv = &g_server;
	server_cfg_t cfg;
	xtc_log_opts_t log_opts = XTC_LOG_OPTS_INIT;
	xtc_log_t *log;
	xtc_res_caps_t caps = XTC_RES_CAPS_INIT;
	xtc_tcp_opts_t tcp_opts = XTC_TCP_OPTS_INIT;
	db_opts_t db_opts = DB_OPTS_DEFAULT;
	xtc_pid_t metrics_pid;
	int i, rc, exit_rc = 0, mem_store = 0;

	/* Parsing and execution have deeper stacks than a small actor,
	 * particularly with sanitizer instrumentation. Set this before
	 * creating any fibers (the runtime default is 64 KiB). */
	if (xtc_runtime_set_stack_size(SQL_FIBER_STACK) != XTC_OK) {
		fprintf(stderr, "cannot configure SQL fiber stack\n");
		return 1;
	}
	/* 1 = --help (success), -1 = bad option (usage already printed). */
	if ((rc = parse_args(argc, argv, &cfg)) != 0) return rc > 0 ? 0 : 1;
	srv->cfg = cfg;
	xtc_atomic_store_i32(&srv->conn_count, 0, xtc_mo_relaxed);
	xtc_atomic_store_i64(&srv->queries_total, 0, xtc_mo_relaxed);
	xtc_atomic_store_i64(&srv->iops_tokens,
	    cfg.max_iops > 0 ? cfg.max_iops : 0, xtc_mo_relaxed);
	xtc_atomic_store_i32(&srv->shutdown_requested, 0, xtc_mo_relaxed);

	/* Logging. */
	log_opts.floor = cfg.verbose ? XTC_LOG_DEBUG : XTC_LOG_INFO;
	if (xtc_log_create(&log_opts, &log) != XTC_OK) {
		fprintf(stderr, "log create failed\n"); return 1;
	}
	xtc_log_set_default(log);

	XTC_LOG_INFO_F("sqlxtc starting on %s:%d db=%s",
	               cfg.host, cfg.port, cfg.db_path);
	if (cfg.cores > 0) pin_to_cores(cfg.cores);

	/* The engine is native (no SQLite mutex/mem/pcache subsystems to
	 * configure): sx_init() is a no-op kept for symmetry. */
	(void)sx_init();

	/* libxtc-native durable storage engine.  Opened before the
	 * database so the shared connection handle registers it; the
	 * background procs (WAL writer, page provider, trickler) start
	 * once the loop exists (after xtc_app_start).
	 *
	 * The xstore engine is MANDATORY: sqlxtc is a from-scratch SQL
	 * engine over libxtc storage, not a SQLite shell, so every table
	 * lives in xstore.  When --storage is not given, derive the store
	 * path from the database path (<db>.xstore), or use an in-process
	 * store for an in-memory database, so there is always a native
	 * B-tree for the native driver. */
	static char storage_derived[1024];
	if (cfg.storage_path == NULL) {
		if (cfg.db_path != NULL && cfg.db_path[0] != '\0' &&
		    strcmp(cfg.db_path, ":memory:") != 0) {
			snprintf(storage_derived, sizeof storage_derived,
			    "%s.xstore", cfg.db_path);
		} else {
			/* in-memory db: a unique per-process store under
			 * $TMPDIR (else /tmp), removed at exit (mem_store_atexit) */
			char td[900];
			if (xtc_fs_tmpdir(td, sizeof td) != XTC_OK)
				snprintf(td, sizeof td, "/tmp");
			snprintf(storage_derived, sizeof storage_derived,
			    "%s/sqlxtc-mem-%ld.xstore", td, (long)getpid());
			mem_store = 1;
			g_mem_store = storage_derived;
			(void)atexit(mem_store_atexit);
		}
		cfg.storage_path = storage_derived;
	}
	if (cfg.storage_path != NULL) {
		/* An in-memory database's store is private by name (pid). */
		if (!mem_store && store_lock(cfg.storage_path) < 0) {
			fprintf(stderr, "sqlxtc: cannot lock %s.lock: %s\n",
			    cfg.storage_path, errno == EWOULDBLOCK ?
			    "another sqlxtc-server is using this store" :
			    strerror(errno));
			return 1;
		}
		sx_storage_set_io(cfg.storage_direct, cfg.storage_adaptive);
		sx_storage_set_placement(cfg.storage_numa, cfg.storage_huge);
		rc = sx_storage_open(cfg.storage_path, cfg.storage_frames);
		if (rc != SX_OK) {
			fprintf(stderr, "sx_storage_open(%s) failed: %d\n",
			        cfg.storage_path, rc);
			return 1;
		}
		XTC_LOG_INFO_F("xstore engine open: %s (direct=%d adaptive=%d "
		    "numa=%d huge=%d)", cfg.storage_path, cfg.storage_direct,
		    cfg.storage_adaptive, cfg.storage_numa, cfg.storage_huge);
		{
			/* The pool's size decides whether reads come from memory
			 * or from disk, so log what it is, what the store needs,
			 * and which bound decided; without --storage-frames the
			 * engine sized it from the store AND the host's memory
			 * (engine.c, KNOWN_ISSUES KI-009). */
			static const char *bound[] = {
				"a quarter of the store",
				"a quarter of this host's memory",
				"the 1 GiB cap",
				"the 256-page floor"
			};
			unsigned int frames = 0;
			uint64_t hot = 0;
			int autosized = 0, b;
			sx_storage_pool(&frames, &hot, &autosized);
			b = sx_storage_pool_bound();
			XTC_LOG_INFO_F("xstore buffer pool: %u pages (%llu MiB), "
			    "%s; store pages and runs %llu MiB", frames,
			    (unsigned long long)((uint64_t)frames * 4096 >> 20),
			    autosized ? bound[b >= 0 && b <= 3 ? b : 0] :
			    "from --storage-frames",
			    (unsigned long long)(hot >> 20));
		}
	}

	/* xtc_res. */
	srv->res = (xtc_res_t *)calloc(1, sizeof *srv->res);
	if (!srv->res) { fprintf(stderr, "oom\n"); return 1; }
	/* MEM_BYTES meters the connection buffers (conn.c); 0 = no cap. */
	caps.mem_bytes = cfg.max_memory > 0 ? cfg.max_memory : 0;
	xtc_res_init(srv->res, &caps);

	rate_limit_init(srv);

	/* Database. */
	db_opts.path = cfg.db_path;
	db_opts.shared = cfg.shared_handle;
	db_opts.parallel = (cfg.threads != 1);   /* per-conn handles when >1 */
	db_opts.res = srv->res;
	if (db_create(&db_opts, &srv->db) != XTC_OK) {
		fprintf(stderr, "db_create failed\n"); return 1;
	}

	/* Listener socket.  No SO_REUSEPORT: there is one listener, and with
	 * it a second server bound the same port "successfully" and the
	 * kernel split new connections between the two stores.  An exclusive
	 * bind fails loudly instead (SO_REUSEADDR, the default, still allows
	 * a restart over TIME_WAIT). */
	tcp_opts.reuseport = 0;
	/* A server restarted right after a kill can find the old listening
	 * socket not yet torn down; retry for up to 2 s before giving up. */
	for (i = 0; xtc_net_listen(XTC_NET_INET, cfg.host, cfg.port,
	    &tcp_opts, &srv->listen_fd) != XTC_OK; i++) {
		if (i == 40) {
			fprintf(stderr, "listen %s:%d failed (port in use?)\n",
			        cfg.host, cfg.port);
			return 1;
		}
		(void)xtc_thrd_sleep_ns(50LL * 1000 * 1000);
	}
	xtc_net_setnonblock(srv->listen_fd);

	signal(SIGPIPE, SIG_IGN);

	/* Supervised, optionally multi-loop application.  --threads > 1
	 * makes xtc_app own an N-loop executor (loop 0 hosts the supervised
	 * listener, metrics, and the storage procs; connections are spawned
	 * round-robin across all loops so SQL runs in parallel).  --threads
	 * <= 1 is a single supervised loop.  The root supervisor restarts
	 * the listener if it crashes. */
	{
		xtc_app_opts_t app_opts = XTC_APP_OPTS_INIT;
		xtc_sup_opts_t app_opts_sup = XTC_SUP_OPTS_INIT;
		xtc_child_spec_t kids[1];
		app_opts.name = "sqlxtc";
		app_opts.n_loops = cfg.threads > 1 ? cfg.threads : 1;
		app_opts_sup.strategy = XTC_SUP_ONE_FOR_ONE;
		app_opts_sup.max_restarts = 10;
		app_opts_sup.period_ns = 60LL * 1000 * 1000 * 1000;
		app_opts.sup = &app_opts_sup;
		if (xtc_app_create(&app_opts, &srv->app) != XTC_OK) {
			fprintf(stderr, "app create failed\n"); return 1;
		}
		srv->exec = xtc_app_exec(srv->app);   /* NULL when single-loop */
		srv->n_loops = srv->exec ? xtc_exec_n_loops(srv->exec) : 1;
		srv->loop = xtc_app_loop(srv->app);   /* loop 0 */
		xtc_atomic_store_u32(&srv->next_loop, 0, xtc_mo_relaxed);

		/* L3 over-budget stall watchdog (inspired by Glommio -- Glauber
		 * Costa / ScyllaDB -- its stall detector).  A single SQL query or
		 * a structure-modification that runs too long would monopolize
		 * its worker loop and stall every other connection on it; the
		 * watchdog logs the offender (with a backtrace) if any one task
		 * exceeds 250ms, turning "a bad query hung a core" from a silent
		 * tail-latency mystery into an actionable warning.  Off unless a
		 * budget is set. */
		if (srv->exec != NULL)
			xtc_exec_set_stall_budget(srv->exec, 250LL * 1000 * 1000);
		else
			xtc_loop_set_stall_budget(srv->loop, 250LL * 1000 * 1000);

		memset(kids, 0, sizeof kids);
		kids[0].size = sizeof kids[0];
		kids[0].name   = "listener";
		kids[0].fn     = listener_proc;
		kids[0].arg    = srv;
		kids[0].loop   = 0;
		kids[0].policy = XTC_RESTART_PERMANENT;
		if (xtc_app_start(srv->app, kids, 1) != XTC_OK) {
			fprintf(stderr, "app start failed\n"); return 1;
		}
		/* SIGTERM / SIGINT: ask the listener to drain (it quiesces the
		 * store from a proc), then halt every loop -- on -t 1 as well,
		 * where idle connection procs would otherwise keep the loop
		 * running forever. */
		if (xtc_app_drain_on_signal(srv->app, 30LL * 1000 * 1000 * 1000,
		    2LL * 1000 * 1000 * 1000, NULL) != XTC_OK) {
			fprintf(stderr, "cannot install the shutdown handler\n");
			return 1;
		}
	}

	/* Start the storage engine's background procs (group-commit WAL
	 * writer, page provider, trickler) on loop 0. */
	if (cfg.storage_path != NULL) {
		sx_storage_on_failure(storage_failed, NULL);
		(void)sx_storage_run(srv->loop);
	}

	(void)metrics_spawn(srv->loop, srv->res, &srv->conn_count,
	                    &srv->queries_total, &metrics_pid);

	XTC_LOG_INFO_F("sqlxtc ready (loops=%d max_clients=%d max_memory=%lld)",
	               srv->n_loops, cfg.max_clients, (long long)cfg.max_memory);
	xtc_log_drain(log);

	xtc_app_run(srv->app);   /* blocks until the supervisor stops the app */

	XTC_LOG_INFO_F("sqlxtc shutting down");
	xtc_log_drain(log);
	/* The app stopped without the drain (a listener past its restart
	 * budget), or the drain was cut short: a connection left parked may
	 * hold what the close takes. */
	if (conn_live() > 0)
		drain_abandon("the server stopped before its connections");
	stop_accepting(srv);
	db_destroy(srv->db);
	if (cfg.storage_path != NULL &&
	    sx_storage_close() != SX_OK) {   /* checkpoint + stop procs + close */
		fprintf(stderr, "sqlxtc: shutdown flush failed; the store was "
		    "NOT marked clean (the next start replays the log)\n");
		exit_rc = 1;
	}
	if (xtc_atomic_load_i32(&g_storage_failed, xtc_mo_seq_cst))
		exit_rc = 1;
	xtc_app_destroy(srv->app);   /* joins the supervisor + frees the exec */
	free(srv->res);
	xtc_log_destroy(log);
	(void)sx_shutdown();
	return exit_rc;
}
