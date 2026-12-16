/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/24_sessions/sessions.c -- a session server's processes: how a
 * session is born linked to its listener, how it asks its neighbours
 * things and waits for exactly the answer it asked for, how a fault in
 * one session is contained and its resources released, and how a wedged
 * one is stopped.
 *
 * The server is one listener proc and one proc per client session, on a
 * loop.  Beside them: an auditor proc that answers questions, a shard
 * pool of three procs a session fans a query out to, and a card reader:
 * a plain OS thread (a device driver, say) that feeds the server.
 *
 *   what a session needs                     the call
 *   die with the listener; the listener      xtc_proc_spawn_link, and
 *   learns how each session ended            xtc_proc_trap_exit in the
 *                                            listener
 *   ask the auditor and wait only for        xtc_monitor, xtc_recv_mark,
 *   its reply, or its DOWN                   xtc_recv_match_info from the
 *                                            mark, xtc_demonitor(FLUSH)
 *   take only mail from a known sender,      xtc_recv_match_info: the
 *   and never a forged DOWN                  sender, the library's SYS flag
 *   fan a query out and collect N replies    xtc_recv_correlate
 *   tell a slow auditor without dropping     xtc_send_notify and
 *   the message or blocking on it            xtc_room_decode
 *   hand a buffer over, and get it back if   xtc_send_owned_dtor
 *   the receiver dies first
 *   per-session state, and a label in dumps  xtc_proc_set_userdata,
 *                                            xtc_proc_set_label
 *   a fault releases the fd, the memory,     xtc_fault_guard_install,
 *   and the locks the session held           xtc_proc_recovery_arm,
 *                                            _track_fd/_mctx/_locks
 *   stop a session stuck in a critical       xtc_exit_pid_timeout,
 *   section, and know that it is stuck       xtc_uncancelable,
 *                                            xtc_cancel_poll
 *
 * The card reader registers its thread (xtc_thread_register), so its
 * messages carry a sender, and blocks in xtc_send_wait when the listener
 * is busy instead of dropping a card.  It also writes a byte to a pipe
 * that a plain task parks on (xtc_task_park_on_fd), and nudges the loop
 * (xtc_loop_wake), the rule for readiness made on another thread.
 *
 * The run is scripted, so its output is the same every time.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#define _POSIX_C_SOURCE 200809L   /* sigsetjmp, for xtc_proc_recovery_arm */

#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include <xtc.h>

#define MS              (1000LL * 1000)
#define N_SHARDS        3
#define N_CARDS         6
#define AUDITOR_CAP     2         /* the auditor's mailbox cap */
#define ASK_TIMEOUT     (1000 * MS)
#define WEDGE_WAIT      (100 * MS)
#define REASON_SHUTDOWN 7

/* Every message starts with a kind byte. */
enum kind {
	M_CARD = 'C',      /* card reader -> listener: a client arrived */
	M_ASK = 'A',       /* session -> auditor: may this client log in? */
	M_ANSWER = 'a',    /* auditor -> session */
	M_LOG = 'L',       /* session -> auditor: an audit record, no reply */
	M_QUERY = 'Q',     /* session -> shard */
	M_ROWS = 'R',      /* shard -> session, correlated by query id */
	M_STOP = 'S',
};

struct msg {
	uint8_t  kind;
	uint32_t corr;     /* M_ROWS: first in the payload after kind */
	uint32_t tag;      /* M_ASK / M_ANSWER: the question's tag */
	int      card;
	int      value;
	xtc_pid_t from;
};

/* An M_ROWS reply puts the correlation id first, so xtc_recv_correlate
 * can match its leading bytes. */
struct rows {
	uint32_t corr;
	int      shard;
	int      rows;
};

/* What a session keeps for itself, reachable through its userdata. */
struct session {
	int    card;
	int    fd;           /* its "socket": one end of a pipe */
	int    waited;       /* sends the auditor's full mailbox refused */
	char   result[96];
	char   end[64];      /* how the listener saw it end */
};

static xtc_loop_t    *loop;
static xtc_pid_t      listener, auditor, shards[N_SHARDS];
static xtc_atomic_pid_t listener_pub;
static xtc_lockmgr_t *locks;
static struct session sessions[N_CARDS];
static int            reader_fds[2];  /* card reader -> the bell task */
static int            bell_rings;
static int            reclaimed_owned;
static int            remote_lock_held = 1;  /* card 5's wedge */
static int            killed_after_mask;
static int            auditor_clean;
static int            stray_mail;
static int            reclaim_on;
static int            failed;
static char           log_lines[16][96];
static int            n_log;

static void
fail(const char *what, int rc)
{
	fprintf(stderr, "sessions: %s: %s\n", what, xtc_strerror(rc));
	failed = 1;
}

static void
note(const char *fmt, int a, const char *s)
{
	if (n_log < (int)(sizeof log_lines / sizeof log_lines[0]))
		snprintf(log_lines[n_log++], sizeof log_lines[0], fmt, a, s);
}

/* ---- the auditor -------------------------------------------------- */

/*
 * The auditor answers "may this card log in?" (card 4 is on the deny
 * list) and files audit records.  Its mailbox is small (AUDITOR_CAP), so
 * a session that sends it records faster than it files them is refused;
 * the session waits for room instead of dropping a record.
 */
static void
auditor_proc(void *arg)
{
	struct msg *m, a;
	size_t n;

	(void)arg;
	(void)xtc_proc_set_label("auditor");
	while (xtc_recv((void **)&m, &n, XTC_FOREVER) == XTC_OK) {
		if (m->kind == M_STOP) {
			xtc_free(m);
			return;
		}
		if (m->kind == M_ASK) {
			memset(&a, 0, sizeof a);
			a.kind = M_ANSWER;
			a.tag = m->tag;
			a.value = m->card != 4;
			(void)xtc_send(m->from, &a, sizeof a);
		} else if (m->kind == M_LOG) {
			(void)xtc_proc_sleep(2 * MS);   /* a slow disk */
		}
		xtc_free(m);
	}
}

/* ---- the shards --------------------------------------------------- */

static void
shard_proc(void *arg)
{
	int id = (int)(intptr_t)arg;
	struct msg *m;
	struct rows r;
	size_t n;

	(void)xtc_proc_set_label("shard");
	while (xtc_recv((void **)&m, &n, XTC_FOREVER) == XTC_OK) {
		if (m->kind == M_STOP) {
			xtc_free(m);
			return;
		}
		r.corr = m->corr;
		r.shard = id;
		r.rows = 10 * (id + 1) + m->card;
		(void)xtc_send(m->from, &r, sizeof r);
		xtc_free(m);
	}
}

/* ---- a session's conversations ------------------------------------ */

/*
 * Send to a receiver whose mailbox may be full.  A proc must not block
 * on one slow receiver, so instead of xtc_send_wait it asks for a ROOM
 * notice (xtc_send_notify) and waits for that, taking only the ROOM
 * message with xtc_recv_match_info so nothing else in the mailbox is
 * consumed.  *waited counts the refusals.
 */
static int
is_room(const xtc_msg_info_t *mi, void *user)
{
	xtc_room_info_t ri = XTC_ROOM_INFO_INIT;

	return (mi->flags & XTC_MSG_SYS) != 0 &&
	    xtc_room_decode(mi->data, mi->data_size, &ri) == XTC_OK &&
	    ri.ref == *(const uint64_t *)user;
}

static int
send_when_room(xtc_pid_t to, const struct msg *m, int *waited)
{
	xtc_msg_info_t info = XTC_MSG_INFO_INIT;
	xtc_room_info_t ri = XTC_ROOM_INFO_INIT;
	uint64_t ref;
	void *r;
	size_t n;
	int rc;

	while ((rc = xtc_send(to, m, sizeof *m)) == XTC_E_AGAIN) {
		(*waited)++;
		if ((rc = xtc_send_notify(to, &ref)) != XTC_OK)
			return rc;
		if ((rc = xtc_recv_match_info(0, is_room, &ref, &r, &n, &info,
		    ASK_TIMEOUT)) != XTC_OK)
			return rc;
		rc = xtc_room_decode(r, n, &ri);
		xtc_free(r);
		if (rc != XTC_OK || ri.gone)
			return XTC_E_INVAL;     /* the receiver exited */
	}
	return rc;
}

static uint32_t next_tag = 1;

static int
is_answer(const xtc_msg_info_t *mi, void *user)
{
	const struct msg *m = mi->data;

	return mi->data_size == sizeof *m && m->kind == M_ANSWER &&
	    m->tag == *(const uint32_t *)user;
}

/*
 * Ask the auditor and wait for its answer, or for the auditor to die.
 * The monitor turns "the auditor died" into a DOWN in our mailbox, so
 * the wait cannot hang.  The mark, taken before the question goes out,
 * lets the wait skip everything that was queued before it: the answer
 * is only ever after it.  On the answer the monitor is no longer needed;
 * FLUSH also removes a DOWN that raced the answer in.
 */
static int
ask_auditor(int card, int *allowed, int *waited)
{
	struct msg q, *m;
	uint64_t ref, mark;
	uint32_t tag = next_tag++;
	size_t n;
	int rc;

	if ((rc = xtc_monitor(auditor, &ref)) != XTC_OK ||
	    (rc = xtc_recv_mark(&mark)) != XTC_OK)
		return rc;
	memset(&q, 0, sizeof q);
	q.kind = M_ASK;
	q.tag = tag;
	q.card = card;
	q.from = xtc_self();
	if ((rc = send_when_room(auditor, &q, waited)) != XTC_OK)
		return rc;
	rc = xtc_recv_match_info(mark, is_answer, &tag, (void **)&m, &n, NULL,
	    ASK_TIMEOUT);
	(void)xtc_demonitor(ref, XTC_DEMONITOR_FLUSH);
	if (rc != XTC_OK)
		return rc;
	*allowed = m->value;
	xtc_free(m);
	return XTC_OK;
}

/*
 * Fan a query out to every shard and collect one reply from each.  The
 * replies lead with the query's correlation id, so xtc_recv_correlate
 * takes exactly those and leaves anything else queued.
 */
static int
query_shards(int card, int *total)
{
	static uint32_t next_corr = 100;
	uint32_t corr = next_corr++;
	xtc_msg_t got[N_SHARDS];
	struct msg q;
	int i, n = 0, rc;

	memset(&q, 0, sizeof q);
	q.kind = M_QUERY;
	q.corr = corr;
	q.card = card;
	q.from = xtc_self();
	for (i = 0; i < N_SHARDS; i++)
		if ((rc = xtc_send(shards[i], &q, sizeof q)) != XTC_OK)
			return rc;
	rc = xtc_recv_correlate(&corr, sizeof corr, N_SHARDS, got, &n,
	    ASK_TIMEOUT);
	*total = 0;
	for (i = 0; i < n; i++) {
		*total += ((struct rows *)got[i].data)->rows;
		xtc_free(got[i].data);
	}
	return rc;
}

/* ---- a session ----------------------------------------------------- */

/* The release_all a tracked lock set is released with on a fault. */
static void
release_locks(void *mgr, uint64_t locker)
{
	(void)xtc_lock_release_all(mgr, locker);
}

/* A reply buffer handed to the auditor with xtc_send_owned_dtor: if the
 * auditor dies before it takes it, the dtor gets it back. */
static void
reclaim_owned(void *buf, void *ud)
{
	(void)ud;
	reclaimed_owned++;
	xtc_free(buf);
}

/* A step the session must finish once started (it updates a record and
 * its index together), so it runs with cancellation masked; it checks
 * for a pending stop at a safe point inside, through xtc_cancel_poll. */
static int
safe_point(void *u)
{
	(void)u;
	return 0;
}

static int
index_update(void *u)
{
	struct session *s = u;
	int i;

	/* Card 5's update is stuck behind a remote lock: it does not end
	 * until the listener releases that lock (the flag, here). */
	for (i = 0; (s->card == 5 && remote_lock_held) || i < 3; i++) {
		(void)xtc_proc_sleep(5 * MS);
		if (i == 2)
			(void)xtc_cancel_poll(safe_point, NULL);
	}
	return 0;
}

/*
 * One client session.  It opens its socket (a pipe end), takes a lock on
 * its account row, and allocates its work in the proc's own memory
 * context, and registers all three for release on a contained fault.
 * Card 3 crashes (a wild pointer write, in a session that lost its
 * mind): the fault is contained to this proc, the registered resources
 * are released, and the listener learns of it from the link.
 */
static void
session_proc(void *arg)
{
	struct session *s = arg;
	xtc_locker_t locker = 0;
	xtc_mctx_t *mctx;
	struct msg rec;
	char key[16], *work;
	int pfd[2], allowed = 0, rows = 0, sig, i, rc;

	(void)xtc_proc_set_userdata(s);
	snprintf(key, sizeof key, "card %d", s->card);
	(void)xtc_proc_set_label(key);

	sig = xtc_proc_recovery_arm();
	if (sig != 0) {
		/* Back here after a contained fault.  The locals of this frame
		 * may not survive the jump back, so the session is found again
		 * through the proc's userdata.  Release what was registered
		 * (the socket, the lock, the memory), then exit: the
		 * listener's EXIT says SIGNAL, and which one. */
		struct session *me = xtc_proc_userdata();

		snprintf(me->result, sizeof me->result,
		    "its work was released after signal %d", sig);
		xtc_proc_recovery_cleanup();
		(void)xtc_exit_self(sig);
	}
	if (pipe(pfd) != 0) {
		fail("open the socket", XTC_E_INTERNAL);
		return;
	}
	s->fd = pfd[0];
	(void)close(pfd[1]);
	mctx = xtc_proc_mctx();
	if ((rc = xtc_lockmgr_id(locks, &locker)) != XTC_OK ||
	    (rc = xtc_lock_get(locks, locker, key, strlen(key), XTC_LOCK_X,
	    XTC_FOREVER)) != XTC_OK ||
	    (rc = xtc_proc_recovery_track_fd(s->fd)) != XTC_OK ||
	    (rc = xtc_proc_recovery_track_locks(locks, locker,
	    release_locks)) != XTC_OK ||
	    (rc = xtc_proc_recovery_track_mctx(mctx)) != XTC_OK) {
		fail("set up the session", rc);
		return;
	}
	work = xtc_mctx_alloc(mctx, 4096);

	if ((rc = ask_auditor(s->card, &allowed, &s->waited)) != XTC_OK) {
		fail("ask the auditor", rc);
		return;
	}
	if (!allowed) {
		snprintf(s->result, sizeof s->result, "denied by the auditor");
		goto done;
	}
	if (s->card == 3) {
		volatile uintptr_t wild = 0x10;
		*(volatile int *)wild = 1;        /* the session's bug */
	}
	if ((rc = query_shards(s->card, &rows)) != XTC_OK) {
		fail("query the shards", rc);
		return;
	}
	memset(&rec, 0, sizeof rec);
	rec.kind = M_LOG;
	rec.card = s->card;
	rec.from = xtc_self();
	for (i = 0; i < 3; i++)
		if ((rc = send_when_room(auditor, &rec, &s->waited)) != XTC_OK) {
			fail("file a record", rc);
			return;
		}
	if (work != NULL)
		snprintf(work, 4096, "rows %d", rows);
	if (xtc_uncancelable(index_update, s) != 0)
		return;
	snprintf(s->result, sizeof s->result, "%d rows", rows);
done:
	/* A normal end: close the socket ourselves and say so, so a later
	 * fault does not close a reused fd number. */
	(void)xtc_proc_recovery_untrack_fd(s->fd);
	(void)close(s->fd);
	(void)xtc_lock_release_all(locks, locker);
	(void)xtc_lockmgr_id_free(locks, locker);
	xtc_proc_recovery_disarm();
}

/* ---- the listener ------------------------------------------------- */

static int
from_reader(const xtc_msg_info_t *mi, void *user)
{
	const struct msg *m = mi->data;

	(void)user;
	/* A card from the registered reader thread, never a forged one. */
	return (mi->flags & XTC_MSG_SYS) == 0 && mi->data_size == sizeof *m &&
	    m->kind == M_CARD && mi->from.loop_id == XTC_LOOP_FOREIGN;
}

/* A link EXIT (ref 0), reported because the listener traps exits; with
 * a pid in user, only that proc's. */
static int
is_exit(const xtc_msg_info_t *mi, void *user)
{
	xtc_down_info_t di = XTC_DOWN_INFO_INIT;
	const xtc_pid_t *only = user;

	return (mi->flags & XTC_MSG_SYS) != 0 &&
	    xtc_down_info(mi->data, mi->data_size, &di) == XTC_OK &&
	    di.ref == 0 && (only == NULL || xtc_pid_eq(di.pid, *only));
}

static int
is_down_ref(const xtc_msg_info_t *mi, void *user)
{
	xtc_down_info_t di = XTC_DOWN_INFO_INIT;

	return (mi->flags & XTC_MSG_SYS) != 0 &&
	    xtc_down_info(mi->data, mi->data_size, &di) == XTC_OK &&
	    di.ref == *(const uint64_t *)user;
}

static const char *
how(const xtc_down_info_t *di)
{
	switch (di->kind) {
	case XTC_DOWN_KIND_CLEAN:  return "finished";
	case XTC_DOWN_KIND_SIGNAL: return "crashed, contained";
	case XTC_DOWN_KIND_KILLED: return "stopped by the listener";
	default:                   return "ended";
	}
}

/* Find the session a pid belongs to, by its slot. */
static xtc_pid_t session_pid[N_CARDS];

static int
session_of(xtc_pid_t pid)
{
	int i;

	for (i = 0; i < N_CARDS; i++)
		if (xtc_pid_eq(session_pid[i], pid))
			return i;
	return -1;
}

/*
 * The listener.  It traps exits, so a session's end arrives as a message
 * instead of killing it; each session is spawned already linked, so even
 * a session that ends at once is reported.  It reads cards only from the
 * registered reader thread.  The session stuck in its index update is
 * stopped with xtc_exit_pid_timeout, which reports that the kill is
 * DEFERRED (the session is masked) rather than leaving the listener to
 * guess.  Then the listener unlinks it, so its eventual exit is not
 * reported as a session result.
 */
static void
listener_proc(void *arg)
{
	xtc_msg_info_t info = XTC_MSG_INFO_INIT;
	xtc_down_info_t di = XTC_DOWN_INFO_INIT;
	struct msg *m, stop = { .kind = M_STOP };
	int cards = 0, ended = 0, status, i, rc;
	uint64_t ref;
	size_t n;

	(void)arg;
	(void)xtc_proc_set_label("listener");
	(void)xtc_proc_trap_exit(1);
	/* The server cannot admit anyone without the auditor, so their
	 * fates are linked.  The listener traps exits, so the auditor's end
	 * arrives as a message (a clean one at shutdown, too). */
	if ((rc = xtc_link(auditor)) != XTC_OK) {
		fail("link to the auditor", rc);
		return;
	}
	while (cards < N_CARDS) {
		if ((rc = xtc_recv_match_info(0, from_reader, NULL,
		    (void **)&m, &n, &info, XTC_FOREVER)) != XTC_OK) {
			fail("take a card", rc);
			return;
		}
		i = m->card;
		xtc_free(m);
		sessions[i].card = i;
		if ((rc = xtc_proc_spawn_link(loop, session_proc, &sessions[i],
		    NULL, &session_pid[i])) != XTC_OK) {
			fail("spawn a session", rc);
			return;
		}
		cards++;
	}
	/* Every session but card 5's ends on its own. */
	while (ended < N_CARDS - 1) {
		if ((rc = xtc_recv_match_info(0, is_exit, NULL, (void **)&m,
		    &n, &info, XTC_FOREVER)) != XTC_OK) {
			fail("take an exit", rc);
			return;
		}
		(void)xtc_down_info(m, n, &di);
		xtc_free(m);
		if ((i = session_of(di.pid)) >= 0) {
			snprintf(sessions[i].end, sizeof sessions[i].end, "%s",
			    how(&di));
			ended++;
		}
	}
	/*
	 * Card 5 is masked inside its index update, so a kill cannot land:
	 * xtc_exit_pid_timeout says so (DEFERRED) instead of timing out.
	 * The listener then frees the remote lock the session is stuck on;
	 * the update finishes, the mask drops, and the latched kill takes it.
	 * To know when the session has released everything, the listener
	 * waits for a monitor's DOWN, which comes after the session's
	 * at-exit work, not for a DELIVERED status, which does not.  It
	 * unlinks first: this end is the listener's own doing, so it wants
	 * the one DOWN, not a trapped EXIT as well.
	 */
	if ((rc = xtc_monitor(session_pid[5], &ref)) != XTC_OK ||
	    (rc = xtc_unlink(session_pid[5])) != XTC_OK) {
		fail("watch the stuck session", rc);
		return;
	}
	rc = xtc_exit_pid_timeout(session_pid[5], REASON_SHUTDOWN,
	    WEDGE_WAIT, &status);
	note("session %d: %s", 5, rc == XTC_OK && status == XTC_KILL_DEFERRED ?
	    "masked in its index update, kill deferred" : "unexpected");
	remote_lock_held = 0;
	if ((rc = xtc_recv_match_info(0, is_down_ref, &ref, (void **)&m, &n,
	    &info, ASK_TIMEOUT)) != XTC_OK) {
		fail("wait for the stuck session", rc);
		return;
	}
	(void)xtc_down_info(m, n, &di);
	xtc_free(m);
	snprintf(sessions[5].end, sizeof sessions[5].end, "%s", how(&di));
	killed_after_mask = di.kind == XTC_DOWN_KIND_KILLED &&
	    di.exit_code == REASON_SHUTDOWN;
	note("session %d: %s", 5, killed_after_mask ?
	    "stopped when its update finished" : "ended some other way");
	(void)xtc_send(auditor, &stop, sizeof stop);
	for (i = 0; i < N_SHARDS; i++)
		(void)xtc_send(shards[i], &stop, sizeof stop);
	if ((rc = xtc_recv_match_info(0, is_exit, &auditor, (void **)&m,
	    &n, &info, ASK_TIMEOUT)) != XTC_OK) {
		fail("wait for the auditor", rc);
		return;
	}
	(void)xtc_down_info(m, n, &di);
	xtc_free(m);
	auditor_clean = xtc_pid_eq(di.pid, auditor) &&
	    di.kind == XTC_DOWN_KIND_CLEAN;
	/* Nothing else is left: in particular no EXIT for the session the
	 * listener unlinked before it stopped it. */
	while (xtc_recv((void **)&m, &n, XTC_NOWAIT) == XTC_OK) {
		stray_mail++;
		xtc_free(m);
	}
}

/* ---- the card reader: a plain OS thread --------------------------- */

/*
 * The card reader is a device thread, not a proc.  It registers itself,
 * so its messages carry a sender the listener can check, and hands each
 * card over with xtc_send_wait: when the listener's mailbox is full the
 * thread blocks until there is room, instead of dropping a card.  (A
 * proc would not block on one receiver; see send_when_room.)  For each card
 * it also rings the bell: a byte on a pipe a plain task is parked on.
 * The pipe is made ready by this thread, so the write is paired with
 * xtc_loop_wake, which is lost-wake-free; readiness alone is not.
 */
static xtc_pid_t reader_pid;

static void *
reader_thread(void *arg)
{
	struct msg c;
	xtc_pid_t to;
	int i, rc;

	(void)arg;
	if ((rc = xtc_thread_register("card reader", &reader_pid)) != XTC_OK) {
		fail("register the reader", rc);
		return NULL;
	}
	to = xtc_atomic_pid_load(&listener_pub);
	for (i = 0; i < N_CARDS; i++) {
		memset(&c, 0, sizeof c);
		c.kind = M_CARD;
		c.card = i;
		if ((rc = xtc_send_wait(to, &c, sizeof c, XTC_FOREVER)) !=
		    XTC_OK) {
			fail("hand over a card", rc);
			return NULL;
		}
		if (write(reader_fds[1], "x", 1) != 1)
			fail("ring the bell", XTC_E_INTERNAL);
		(void)xtc_loop_wake(loop);
	}
	(void)close(reader_fds[1]);
	return NULL;
}

/* The bell: a plain task that parks on the pipe and counts the rings,
 * until the reader closes its end. */
static int
bell_task(xtc_task_t *self, void *u)
{
	char buf[8];
	ssize_t n;

	(void)u;
	while ((n = read(reader_fds[0], buf, sizeof buf)) > 0)
		bell_rings += (int)n;
	if (n == 0)
		return XTC_TASK_DONE;           /* the reader is finished */
	if (xtc_task_park_on_fd(self, reader_fds[0], XTC_IO_READABLE) !=
	    XTC_OK) {
		fail("park the bell", XTC_E_INTERNAL);
		return XTC_TASK_DONE;
	}
	return XTC_TASK_PENDING;
}

/* ---- an owned buffer the receiver never takes --------------------- */

/*
 * A one-shot proc that exits without reading its mailbox.  The sender
 * hands it a buffer with xtc_send_owned_dtor; when the proc is gone, the
 * library gives the buffer back through the dtor instead of freeing it
 * unseen, so whatever the buffer stood for (a reservation, say) can be
 * released.
 */
static void
idle_proc(void *arg)
{
	(void)arg;
}

static void
owned_handoff(void)
{
	xtc_pid_t p;
	char *buf;
	int rc;

	if ((rc = xtc_proc_spawn(loop, idle_proc, NULL, NULL, &p)) != XTC_OK ||
	    (buf = xtc_malloc(64)) == NULL) {
		fail("set up the hand-off", rc);
		return;
	}
	snprintf(buf, 64, "a reply nobody reads");
	if ((rc = xtc_send_owned_dtor(p, buf, 64, reclaim_owned, NULL)) !=
	    XTC_OK) {
		xtc_free(buf);
		fail("hand the buffer over", rc);
	}
}

/* ---- setup, report ------------------------------------------------ */

static int
setup(void)
{
	xtc_lockmgr_opts_t lo = XTC_LOCKMGR_OPTS_INIT;
	xtc_proc_opts_t ao = XTC_PROC_OPTS_INIT;
	int i, rc;

	/* A session server holds many sessions that sit parked between
	 * requests.  Stack reclaim returns the unused tail of a parked
	 * fiber's stack to the OS (keeping 4 KiB below its stack pointer),
	 * so an idle session costs the pages it used, not its whole stack. */
	rc = xtc_runtime_set_stack_reclaim(4096);
	if (rc != XTC_OK && rc != XTC_E_NOSYS) {
		fail("turn on stack reclaim", rc);
		return -1;
	}
	reclaim_on = rc == XTC_OK;
	if ((rc = xtc_fault_guard_install()) != XTC_OK ||
	    (rc = xtc_loop_create(&loop)) != XTC_OK ||
	    (rc = xtc_lockmgr_create(&lo, &locks)) != XTC_OK) {
		fail("set up the server", rc);
		return -1;
	}
	if (pipe(reader_fds) != 0) {
		fail("open the bell", XTC_E_INTERNAL);
		return -1;
	}
	ao.mailbox_cap = AUDITOR_CAP;
	if ((rc = xtc_proc_spawn(loop, auditor_proc, NULL, &ao, &auditor)) !=
	    XTC_OK ||
	    (rc = xtc_proc_spawn(loop, listener_proc, NULL, NULL, &listener)) !=
	    XTC_OK ||
	    (rc = xtc_task_spawn(loop, bell_task, NULL, NULL)) != XTC_OK) {
		fail("spawn the server", rc);
		return -1;
	}
	for (i = 0; i < N_SHARDS; i++)
		if ((rc = xtc_proc_spawn(loop, shard_proc, (void *)(intptr_t)i,
		    NULL, &shards[i])) != XTC_OK) {
			fail("spawn a shard", rc);
			return -1;
		}
	xtc_atomic_pid_store(&listener_pub, listener);
	owned_handoff();
	return 0;
}

static void
check(int ok, const char *what)
{
	printf("check: %s: %s\n", what, ok ? "ok" : "FAILED");
	if (!ok)
		failed = 1;
}

static void
report(void)
{
	uint64_t reclaims;
	int i, open_fds = 0, waits = 0;

	for (i = 0; i < N_CARDS; i++) {
		printf("card %d: %s; %s\n", i, sessions[i].end,
		    sessions[i].result[0] != '\0' ? sessions[i].result :
		    "no result");
	}
	for (i = 0; i < n_log; i++)
		printf("listener: %s\n", log_lines[i]);
	/* Every session's socket is closed: the crashed one's by the
	 * recovery cleanup, the killed one's by its normal exit (a tracked
	 * fd is released on any exit), the others' by themselves. */
	for (i = 0; i < N_CARDS; i++) {
		waits += sessions[i].waited;
		if (fcntl(sessions[i].fd, F_GETFD) != -1)
			open_fds++;
	}
	check(open_fds == 0, "every session's socket was closed");
	check(waits > 0, "a session waited for room in the auditor's mailbox");
	check(bell_rings == N_CARDS, "the bell rang for every card");
	check(reader_pid.loop_id == XTC_LOOP_FOREIGN,
	    "the reader thread has a sender identity");
	check(reclaimed_owned == 1, "the unread buffer came back to its dtor");
	check(xtc_lockmgr_n_held(locks) == 0, "no lock outlived its session");
	check(killed_after_mask, "the masked session stopped after its update");
	check(auditor_clean, "the linked auditor's clean exit was reported");
	check(stray_mail == 0, "no EXIT for the unlinked session");
	/* The parked sessions gave stack pages back.  Where the platform
	 * cannot (no madvise; Windows fibers own their stacks) the count
	 * stays 0 and reclaim_on is 0. */
	reclaims = xtc_stack_reclaim_count();
	check(!reclaim_on || reclaims > 0, "parked sessions returned stack");
}

int
main(int argc, char **argv)
{
	pthread_t rd;
	int rc;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Runs a session server: sessions linked to a listener, "
		       "request/reply under monitors, a contained crash, and "
		       "a masked session stopped; exits 0 iff every check "
		       "holds.\n", argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	printf("sessions: %d cards, %d shards, the auditor's mailbox holds "
	    "%d\n", N_CARDS, N_SHARDS, AUDITOR_CAP);
	if (setup() != 0)
		return 1;
	if ((rc = pthread_create(&rd, NULL, reader_thread, NULL)) != 0) {
		fprintf(stderr, "sessions: pthread_create: %s\n", strerror(rc));
		return 1;
	}
	if ((rc = xtc_loop_run(loop)) != XTC_OK)
		fail("run the loop", rc);
	(void)pthread_join(rd, NULL);
	(void)close(reader_fds[0]);
	if (!failed)
		report();
	xtc_lockmgr_destroy(locks);
	xtc_loop_destroy(loop);
	return failed ? 1 : 0;
}
