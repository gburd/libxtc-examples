/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/conn.h
 *	Per-connection xtc_proc.  Reads newline-delimited JSON, parses
 *	into Quack messages, dispatches to db_exec, streams JSON
 *	results back.
 */

#ifndef SQLXTC_CONN_H
#define SQLXTC_CONN_H

#include <stdint.h>

#include "xtc.h"
#include "xtc_loop.h"
#include "xtc_proc.h"
#include "xtc_res.h"

#include "db.h"

struct server;

typedef struct conn_opts {
	int             fd;
	db_t           *db;
	xtc_res_t      *res;
	struct server  *server;

	/* rate limit */
	int64_t        *iops_tokens;
	int64_t         iops_cap;

	/* memory */
	int64_t         max_memory;        /* 0 = unlimited */

	/* line size cap */
	size_t          max_line_bytes;    /* 0 = 1 MiB default */
} conn_opts_t;

int conn_spawn(xtc_loop_t *loop, const conn_opts_t *opts, xtc_pid_t *out_pid);

/*
 * Close every connection, for the server's drain.  Call from a proc (the
 * listener) while the loops run, after the listener stopped accepting.
 * Each connection finishes the statement it is running and sends its
 * reply, answers every request it has not started with the error "server
 * shutting down", and closes; its teardown rolls back an open
 * transaction.  An idle connection closes at once.  A connection still
 * there grace_ns after the call is killed: the kill lands when the
 * statement it runs returns, and a write that has not reached its
 * commit by then commits nothing.  Returns once every connection proc has finished its
 * teardown, so that none holds an engine resource; a statement that
 * never returns keeps it waiting (the caller bounds the wait).  NB: one
 * drain per process; a connection proc that starts after it closes
 * without opening a handle.
 */
void conn_drain(int64_t grace_ns);

/* Connection procs that have not finished their teardown. */
int conn_live(void);

#endif /* SQLXTC_CONN_H */
