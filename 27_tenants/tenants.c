/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/27_tenants/tenants.c: a multi-tenant request service that
 * keeps every byte accounted for: per-request memory contexts under a
 * per-tenant budget, a session table of compact handles, a shared
 * rollup discarded wholesale when a worker wedges, a secret store that
 * only one fiber at a time may read, and a leak check on every process.
 *
 * Three tenants send requests to one loop.  Each request runs in its
 * own xtc_proc:
 *
 *   memory   the request's allocations live in an xtc_mctx, a child of
 *            its tenant's context.  The tenant's xtc_res accountant
 *            charges every chunk (xtc_res_attach_mctx), so a request
 *            past the tenant's byte budget fails cleanly instead of
 *            growing the process; an alert (xtc_res_set_alert) fires
 *            when a tenant nears its cap.  The request context is
 *            parked in the proc's dictionary with a destructor
 *            (xtc_pdict_put_with_dtor), so it is destroyed on every
 *            exit path, a kill included.
 *   sessions each served request logs a session in through the
 *            session manager, a proc that is the table's one writer.  A
 *            session is an object from an xtc_slab cache; the table
 *            (xtc_chash) maps a session id to the object's slab offset
 *            (xtc_slab_offset), a compact handle, and xtc_slab_resolve
 *            turns it back.  Expired sessions are freed, the cache
 *            returns empty chunks (xtc_slab_reap), and the table shrinks
 *            (xtc_chash_set_auto_shrink).  A reaper proc
 *            (xtc_slab_reaper_spawn) and a memory-pressure listener
 *            (xtc_slab_pressure_create) reap every cache in the
 *            background.
 *   rollup   the per-tenant counters the workers update together live
 *            in an xtc_arena_group's arena.  One worker wedges on
 *            purpose; the supervisor discards the group (kill every
 *            member, wait until each is reaped, reset the arena) and
 *            rebuilds the rollup from the durable request log.
 *   secrets  each tenant's API key sits in a page tagged with a
 *            memory-protection key (xtc_pkey); a fiber opens access for
 *            the one call that needs the key and closes it again.  On a
 *            host without protection keys the page is plain memory.
 *   audit    the allocation auditor runs for the whole program
 *            (xtc_runtime_set_alloc_audit); after each request process
 *            is reaped, xtc_alloc_audit_proc_leaks must report nothing
 *            still charged to it.
 *
 * The default output is deterministic (with -v the program adds the
 * slab and context figures and whether protection keys were used).
 * Exit 0 iff every check holds.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "xtc.h"
#include "xtc_pkey.h"

#define N_TENANTS 3
#define N_REQUESTS 24          /* per round */
#define N_ROUNDS 4
#define N_WORKERS N_TENANTS    /* rollup workers, one per tenant */
#define SESSION_TTL 3          /* a session expires after 3 rounds */
#define PAGE 4096
#define MS (1000LL * 1000)

static const char *const tenant_name[N_TENANTS] = { "acme", "globex",
	"initech" };
/* Bytes a tenant's requests may hold at once.  initech's budget is
 * small enough that its big report is refused. */
static const int64_t tenant_budget[N_TENANTS] = { 256 * 1024, 256 * 1024,
	24 * 1024 };

struct tenant {
	xtc_mctx_t *ctx;               /* parent of every request context */
	xtc_res_t res;                 /* the tenant's memory budget */
	int served, refused, alerts;
	int64_t log_bytes;             /* durable request log: bytes served */
	int log_requests;
	uint32_t signature;            /* XOR of the served requests' signatures */
};

/* A logged-in session, from the slab cache. */
struct session {
	uint64_t id;
	int tenant;
	int born;                      /* round it logged in */
	char user[24];
};

/* The rollup the workers share, in the arena group's arena. */
struct rollup {
	int64_t bytes[N_TENANTS];
	int requests[N_TENANTS];
};

struct request {
	int tenant, seq, round;
	size_t size;                   /* bytes of work the request needs */
	int rc;                        /* outcome */
	xtc_pid_t pid;
};

static int verbose;
static int failures;
static struct tenant g_t[N_TENANTS];
static xtc_slab_t *g_sessions;
static xtc_chash_t *g_table;       /* session id -> slab offset */
static uint64_t g_next_sid = 1;
static uint64_t g_oldest_sid = 1;  /* every session below it has expired */
static xtc_arena_group_t *g_group;
static struct rollup *g_rollup;    /* in the group's arena */
static uint8_t *g_secrets;         /* one page per tenant */
static int g_pkey = -1;
static int g_leaked_procs;         /* procs the auditor found holding memory */
static size_t g_leaked_bytes;
static xtc_pid_t g_wedged;         /* the worker the discard killed */
static xtc_mctx_t *g_round_ctx;    /* per-round scratch, reset each round */
static size_t g_round_peak;        /* largest round's scratch, bytes */
static xtc_pid_t g_session_mgr;
static xtc_slab_pressure_t *g_pressure;
static int g_pressure_fires;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- memory: per-request contexts under a tenant budget ----------- */

/* The alert: a tenant's requests crossed 75% of its budget. */
static void
budget_alert(xtc_res_kind_t k, int64_t used, int64_t cap, void *user)
{
	struct tenant *t = user;

	(void)k;
	(void)used;
	(void)cap;
	t->alerts++;
}

static void
ctx_dtor(void *v)
{
	xtc_mctx_destroy(v);
}

/*
 * The request's work: parse, build a response, keep a scratch buffer.
 * Every allocation goes in the request's context; the context's chunks
 * are charged to the tenant, so a request past the budget sees NULL.
 */
static int
request_work(xtc_mctx_t *m, const struct request *rq)
{
	char *hdr, *body;
	uint8_t *scratch;

	hdr = xtc_mctx_strdup(m, "POST /v1/report HTTP/1.1");
	body = xtc_mctx_calloc(m, 1, rq->size);
	if (hdr == NULL || body == NULL)
		return XTC_E_RESOURCE;
	scratch = xtc_mctx_alloc(m, 512);
	if (scratch == NULL)
		return XTC_E_RESOURCE;
	memset(scratch, 0, 512);
	snprintf(body, rq->size, "%s for %s #%d", hdr,
	    tenant_name[rq->tenant], rq->seq);
	/* The scratch buffer is done before the response: free it early. */
	xtc_mctx_free(m, scratch);
	return XTC_OK;
}

/* ---- sessions: a slab cache addressed by offsets ------------------ */

static int
sid_cmp(const void *a, const void *b)
{
	return *(const uint64_t *)a != *(const uint64_t *)b;
}

static uint64_t
sid_hash(const void *k)
{
	return *(const uint64_t *)k * 0x9E3779B97F4A7C15ull;
}

/* Log a session in: a slab object, filed in the table by its offset.
 * The table's key is the session's own id field and its value is the
 * offset, so an entry holds no pointer into the cache. */
static int
session_login(int tenant, int round, int seq)
{
	struct session *s = xtc_slab_alloc(g_sessions);

	if (s == NULL)
		return XTC_E_NOMEM;
	s->id = g_next_sid++;
	s->tenant = tenant;
	s->born = round;
	snprintf(s->user, sizeof s->user, "%s-user%d", tenant_name[tenant],
	    seq % 5);
	return xtc_chash_insert(g_table, &s->id,
	    (void *)(uintptr_t)xtc_slab_offset(g_sessions, s), NULL);
}

static struct session *
session_get(uint64_t id)
{
	void *v = NULL;
	int rc;

	xtc_rcu_read_lock();
	rc = xtc_chash_get(g_table, &id, &v);
	xtc_rcu_read_unlock();
	return rc == XTC_OK ? xtc_slab_resolve(g_sessions,
	    (xtc_slab_off_t)(uintptr_t)v) : NULL;
}

/* A login request to the session manager. */
struct login {
	int tenant, round, seq;
	int served;                    /* 0: the request failed, no login */
};

/*
 * The session manager: the table's only writer, so table updates never
 * contend and the entries belong to one process.  It takes one message
 * from each request of the round, logs in the served ones, and returns.
 */
static void
session_manager(void *arg)
{
	struct login *l;
	size_t n;
	void *m;
	int left = N_REQUESTS;

	(void)arg;
	while (left > 0 && xtc_recv(&m, &n, 1000 * MS) == XTC_OK) {
		l = m;
		if (n == sizeof *l && l->served &&
		    session_login(l->tenant, l->round, l->seq) != XTC_OK)
			failures++;
		xtc_free(m);
		left--;
	}
	check(left == 0, "the session manager heard from every request");
}

/* Expire sessions older than the TTL; return how many went.  The table
 * shrinks as it empties (auto-shrink is on), and the cache gives its
 * empty chunks back to the OS. */
static int
session_expire(int round)
{
	struct session *s;
	uint64_t id;
	int n = 0;

	/* Sessions log in, and so expire, in id order: start at the oldest
	 * live one and stop at the first that is still young, rather than
	 * probing every id ever issued on every round. */
	for (id = g_oldest_sid; id < g_next_sid; id++) {
		s = session_get(id);
		if (s != NULL && round - s->born < SESSION_TTL)
			break;
		if (s != NULL && xtc_chash_remove(g_table, &id, NULL) == XTC_OK) {
			xtc_slab_free(g_sessions, s);
			n++;
		}
	}
	g_oldest_sid = id;
	/* The removed nodes are RCU-retired; a grace period frees them. */
	xtc_rcu_synchronize();
	(void)xtc_slab_reap(g_sessions);
	return n;
}

/* The pressure listener: the library has already reaped every slab
 * cache when this runs, on the listener's own thread. */
static void
on_pressure(int level, void *user)
{
	(void)level;
	(void)user;
	g_pressure_fires++;
}

/* ---- secrets: a page only an opened fiber can read ---------------- */

/* The tenant's API key, read with access opened for this call only. */
static uint32_t
secret_sign(int tenant, int seq)
{
	const char *key = (const char *)g_secrets + (size_t)tenant * PAGE;
	uint32_t h = 2166136261u;
	size_t i;

	if (g_pkey >= 0)
		(void)xtc_pkey_set_access(g_pkey, 1, 0);
	for (i = 0; key[i] != '\0'; i++)
		h = (h ^ (uint8_t)key[i]) * 16777619u;
	if (g_pkey >= 0)
		(void)xtc_pkey_set_access(g_pkey, 0, 0);
	return h ^ (uint32_t)seq;
}

/* ---- the request process ------------------------------------------ */

static void
request_proc(void *arg)
{
	struct request *rq = arg;
	struct tenant *t = &g_t[rq->tenant];
	struct login l;
	xtc_mctx_t *m;
	uint32_t sig;

	rq->rc = xtc_mctx_create(t->ctx, "request", 0, &m);
	if (rq->rc != XTC_OK)
		return;
	/* From here every exit path destroys the context. */
	if ((rq->rc = xtc_pdict_put_with_dtor("ctx", m, ctx_dtor)) != XTC_OK) {
		xtc_mctx_destroy(m);
		return;
	}
	sig = secret_sign(rq->tenant, rq->seq);
	if ((rq->rc = request_work(m, rq)) == XTC_OK) {
		t->served++;
		t->log_requests++;
		t->log_bytes += (int64_t)rq->size;
		t->signature ^= sig;
	} else {
		t->refused++;
	}
	/* Done with the request: erasing runs the destructor now. */
	(void)xtc_pdict_erase("ctx");
	l.tenant = rq->tenant;
	l.round = rq->round;
	l.seq = rq->seq;
	l.served = rq->rc == XTC_OK;
	(void)xtc_send(g_session_mgr, &l, sizeof l);
}

/* ---- the rollup and its discard ----------------------------------- */

struct worker {
	int id;
	int wedge;                     /* 1: stop making progress */
	xtc_pid_t pid;                 /* the first cohort's, for the audit */
};

/*
 * A rollup worker: joins the group, then folds its tenant's request log
 * into the shared rollup.  The wedged one adds the bytes and then stops
 * before the request count, as a worker stuck waiting on a reply that
 * never comes would, leaving the rollup half updated.
 */
static void
rollup_worker(void *arg)
{
	struct worker *w = arg;
	int k = w->id;

	if (w->wedge)
		w->pid = xtc_self();
	while (xtc_arena_group_add(g_group) == XTC_E_AGAIN)
		(void)xtc_proc_sleep(MS);
	g_rollup->bytes[k] += g_t[k].log_bytes;
	while (w->wedge)
		(void)xtc_proc_sleep(MS);
	g_rollup->requests[k] += g_t[k].log_requests;
}

/* 1 if the rollup agrees with every tenant's log. */
static int
rollup_matches(void)
{
	int k, ok = 1;

	for (k = 0; k < N_TENANTS; k++)
		ok &= g_rollup->bytes[k] == g_t[k].log_bytes &&
		    g_rollup->requests[k] == g_t[k].log_requests;
	return ok;
}

/* Allocate the rollup in the group's arena, and its name too, so a
 * discard takes both. */
static int
rollup_alloc(void)
{
	xtc_mctx_t *arena = xtc_arena_group_mctx(g_group);

	g_rollup = xtc_mctx_calloc(arena, 1, sizeof *g_rollup);
	return g_rollup != NULL && xtc_mctx_strdup(arena, "rollup") != NULL ?
	    XTC_OK : XTC_E_NOMEM;
}

/*
 * The supervisor: run the workers, find the rollup wrong, discard the
 * group, and rebuild from the log with a fresh cohort.  A slab reaper
 * runs alongside it, the way a long-lived service would run one, and is
 * stopped at the end.
 */
static void
supervisor(void *arg)
{
	static struct worker w[N_WORKERS];
	xtc_loop_t *loop = arg;
	xtc_mctx_t *arena = xtc_arena_group_mctx(g_group);
	xtc_pid_t reaper;
	size_t before;
	int i, gone = 0, rc;

	if ((rc = xtc_slab_reaper_spawn(loop, 5 * MS, &reaper)) != XTC_OK ||
	    (rc = rollup_alloc()) != XTC_OK)
		goto fail;
	for (i = 0; i < N_WORKERS; i++) {
		w[i].id = i;
		w[i].wedge = i == N_WORKERS - 1;
		if ((rc = xtc_proc_spawn(loop, rollup_worker, &w[i], NULL,
		    NULL)) != XTC_OK)
			goto fail;
	}
	(void)xtc_proc_sleep(20 * MS);
	printf("rollup: %d workers joined the group, one wedged; the rollup "
	    "%s the log\n", xtc_arena_group_size(g_group),
	    rollup_matches() ? "matches" : "disagrees with");
	before = xtc_mctx_total_chunks(arena);
	if ((rc = xtc_arena_group_discard(g_group, 1, 200 * MS, &gone)) !=
	    XTC_OK)
		goto fail;
	printf("rollup: discarded: every member reaped: %s; arena %s; "
	    "%d members left\n", gone ? "yes" : "NO",
	    xtc_mctx_total_chunks(arena) == 0 && before > 0 ? "reset" :
	    "NOT reset", xtc_arena_group_size(g_group));
	check(gone && xtc_mctx_total_chunks(arena) == 0,
	    "the discard reaped the group and reset its arena");
	g_wedged = w[N_WORKERS - 1].pid;

	/* Rebuild from the durable log with a fresh cohort. */
	if ((rc = rollup_alloc()) != XTC_OK)
		goto fail;
	for (i = 0; i < N_WORKERS; i++) {
		w[i].wedge = 0;
		if ((rc = xtc_proc_spawn(loop, rollup_worker, &w[i], NULL,
		    NULL)) != XTC_OK)
			goto fail;
	}
	(void)xtc_proc_sleep(20 * MS);
	printf("rollup: rebuilt from the log by a fresh cohort: %s\n",
	    rollup_matches() ? "matches" : "DIFFERS");
	check(rollup_matches(), "the rebuilt rollup matches the log");
	(void)xtc_exit_pid(reaper, 0);
	return;
fail:
	printf("rollup failed: %s\n", xtc_strerror(rc));
	failures++;
}

/* ---- setup, rounds, report ----------------------------------------- */

static int
tenants_setup(void)
{
	xtc_res_caps_t caps = XTC_RES_CAPS_INIT;
	int k, rc;

	for (k = 0; k < N_TENANTS; k++) {
		caps.mem_bytes = tenant_budget[k];
		if ((rc = xtc_res_init(&g_t[k].res, &caps)) != XTC_OK ||
		    (rc = xtc_mctx_create(NULL, tenant_name[k], 0,
		    &g_t[k].ctx)) != XTC_OK ||
		    (rc = xtc_res_attach_mctx(&g_t[k].res, g_t[k].ctx)) !=
		    XTC_OK ||
		    (rc = xtc_res_set_alert_fn(&g_t[k].res, budget_alert,
		    &g_t[k])) != XTC_OK ||
		    (rc = xtc_res_set_alert(&g_t[k].res, XTC_RES_MEM_BYTES,
		    0.75)) != XTC_OK)
			return rc;
	}
	return XTC_OK;
}

static void
secrets_cleanup(void *user)
{
	(void)user;
	if (g_pkey >= 0) {
		/* Give the pages back to the default key before the key goes,
		 * so the memory is ordinary again when it is freed. */
		(void)xtc_pkey_set_access(g_pkey, 1, 1);
		(void)xtc_pkey_protect(g_secrets, (size_t)N_TENANTS * PAGE, 0);
		(void)xtc_pkey_free(g_pkey);
		g_pkey = -1;
	}
}

/*
 * The secret pages.  A protection key tags whole pages, so the keys sit
 * in a page-aligned allocation, one page per tenant.  The key's release
 * is a cleanup on tenant 0's context, so destroying that context also
 * gives the key back.
 */
static int
secrets_setup(void)
{
	int k, rc;

	g_secrets = xtc_aligned_alloc(PAGE, (size_t)N_TENANTS * PAGE);
	if (g_secrets == NULL)
		return XTC_E_NOMEM;
	memset(g_secrets, 0, (size_t)N_TENANTS * PAGE);
	for (k = 0; k < N_TENANTS; k++)
		snprintf((char *)g_secrets + (size_t)k * PAGE, 64,
		    "sk_live_%s_%08x", tenant_name[k], 0x5eed0000u + (unsigned)k);
	if (xtc_pkey_supported() && xtc_pkey_alloc(&g_pkey) == XTC_OK) {
		if ((rc = xtc_pkey_protect(g_secrets, (size_t)N_TENANTS * PAGE,
		    g_pkey)) != XTC_OK) {
			(void)xtc_pkey_free(g_pkey);
			g_pkey = -1;
			return rc;
		}
		/* Closed until a fiber opens it for one read. */
		(void)xtc_pkey_set_access(g_pkey, 0, 0);
	}
	return xtc_mctx_register_cleanup(g_t[0].ctx, secrets_cleanup, NULL);
}

/* The request mix of one round: mostly small, a few 8 KiB reports, and
 * request 5, always initech's: in round 1 a report bigger than its whole
 * budget, which must be refused, and in round 2 one big enough to cross
 * the 75% alert line. */
static size_t
request_size(int round, int i)
{
	if (i == 5 && round == 1)
		return 32 * 1024;
	if (i == 5 && round == 2)
		return 20 * 1024;
	return (size_t)(i % 6 == 0 ? 8192 : 256 + 64 * (i % 4));
}

/*
 * The round's report line for each tenant, built in the round's scratch
 * context: many small strings, none freed one by one, all gone when the
 * context is reset for the next round.
 */
static void
round_summary(int round)
{
	char *line;
	int k;

	for (k = 0; k < N_TENANTS; k++) {
		line = xtc_mctx_alloc(g_round_ctx, 96);
		if (line == NULL) {
			failures++;
			return;
		}
		snprintf(line, 96, "round %d %s served %d", round,
		    tenant_name[k], g_t[k].served);
		(void)xtc_mctx_strdup(g_round_ctx, line);
	}
	if (xtc_mctx_total_bytes(g_round_ctx) > g_round_peak)
		g_round_peak = xtc_mctx_total_bytes(g_round_ctx);
	xtc_mctx_reset(g_round_ctx);
}

/*
 * One round: a proc per request, run to completion; then the leak check
 * on every request proc (each has been reaped by then), the round's
 * summary, and session expiry.
 */
static int
run_round(xtc_loop_t *loop, int round)
{
	static struct request rq[N_REQUESTS];
	xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;
	size_t n, b;
	int i, rc;

	po.name = "sessions";
	if ((rc = xtc_proc_spawn(loop, session_manager, NULL, &po,
	    &g_session_mgr)) != XTC_OK)
		return rc;
	po.name = "request";
	for (i = 0; i < N_REQUESTS; i++) {
		rq[i].tenant = (i == 5) ? 2 : i % N_TENANTS;
		rq[i].seq = round * N_REQUESTS + i;
		rq[i].round = round;
		rq[i].size = request_size(round, i);
		if ((rc = xtc_proc_spawn(loop, request_proc, &rq[i], &po,
		    &rq[i].pid)) != XTC_OK)
			return rc;
	}
	if ((rc = xtc_loop_run(loop)) != XTC_OK)
		return rc;
	for (i = 0; i < N_REQUESTS; i++) {
		xtc_alloc_audit_proc_leaks(rq[i].pid, &n, &b);
		if (n != 0) {
			g_leaked_procs++;
			g_leaked_bytes += b;
		}
	}
	round_summary(round);
	return session_expire(round) >= 0 ? XTC_OK : XTC_E_INTERNAL;
}

static void
report(void)
{
	xtc_slab_stat_t st = XTC_SLAB_STAT_INIT;
	size_t n = 1, b = 1;
	int k;

	for (k = 0; k < N_TENANTS; k++) {
		printf("tenant %-8s served %2d, refused %d, budget alerts %d, "
		    "allocations refused %lld, bytes held now %lld\n",
		    tenant_name[k], g_t[k].served, g_t[k].refused,
		    g_t[k].alerts,
		    (long long)xtc_res_rejects(&g_t[k].res, XTC_RES_MEM_BYTES),
		    (long long)xtc_res_used(&g_t[k].res, XTC_RES_MEM_BYTES));
		check(xtc_res_used(&g_t[k].res, XTC_RES_MEM_BYTES) == 0,
		    "a tenant holds no memory between requests");
		if (verbose)
			printf("  peak %lld of %lld bytes, signature %08x\n",
			    (long long)xtc_res_high(&g_t[k].res,
			    XTC_RES_MEM_BYTES), (long long)tenant_budget[k],
			    (unsigned)g_t[k].signature);
	}
	check(g_t[2].refused == 1 && g_t[2].alerts == 1,
	    "initech's oversized report was refused and its big one alerted");
	printf("sessions: %zu live after expiry\n", xtc_chash_size(g_table));
	if (verbose) {
		(void)xtc_slab_stat(g_sessions, &st);
		printf("  slab: %llu in use, %llu chunks, %llu reaps; table "
		    "auto-shrink %s; %d pressure events; secrets %s\n",
		    (unsigned long long)st.n_inuse,
		    (unsigned long long)st.n_chunks,
		    (unsigned long long)st.reaps,
		    xtc_chash_get_auto_shrink(g_table) ? "on" : "off",
		    g_pressure_fires, g_pkey >= 0 ?
		    "behind a protection key" :
		    "in plain memory (no protection keys on this host)");
	}
	if (verbose)
		printf("  %s context: at most %zu bytes a round, %zu after "
		    "its last reset\n", xtc_mctx_name(g_round_ctx), g_round_peak,
		    xtc_mctx_total_bytes(g_round_ctx));
	check(xtc_mctx_total_bytes(g_round_ctx) == 0 && g_round_peak > 0,
	    "the round context is empty after its reset");
	printf("audit: %d of %d request procs were reaped still holding "
	    "memory (%zu bytes)\n", g_leaked_procs, N_ROUNDS * N_REQUESTS,
	    g_leaked_bytes);
	check(g_leaked_procs == 0, "every request freed what it allocated");
	/* The wedged worker allocated nothing of its own; killed in its
	 * sleep loop, it must be charged nothing either. */
	xtc_alloc_audit_proc_leaks(g_wedged, &n, &b);
	printf("audit: the worker killed in its sleep loop holds %zu "
	    "allocations\n", n);
	check(n == 0 && b == 0, "the killed worker holds no memory");
}

static int
setup(void)
{
	xtc_slab_opts_t so = XTC_SLAB_OPTS_INIT;
	int rc;

	so.name = "sessions";
	so.obj_size = sizeof(struct session);
	if ((rc = tenants_setup()) != XTC_OK ||
	    (rc = secrets_setup()) != XTC_OK ||
	    (rc = xtc_slab_create(&so, &g_sessions)) != XTC_OK ||
	    (rc = xtc_chash_create(sid_cmp, sid_hash, 16, &g_table)) !=
	    XTC_OK ||
	    (rc = xtc_arena_group_create("rollup", &g_group)) != XTC_OK)
		return rc;
	xtc_chash_set_auto_shrink(g_table, 1);
	if ((rc = xtc_mctx_create(NULL, "round", 0, &g_round_ctx)) != XTC_OK)
		return rc;
	/* Reap the caches when the host runs short of memory.  Without
	 * pressure-stall information (not Linux, or no PSI) there is no
	 * listener, and the reaper proc alone does the job. */
	rc = xtc_slab_pressure_create(NULL, on_pressure, NULL, &g_pressure);
	return rc == XTC_E_NOSYS || rc == XTC_E_IO || rc == XTC_E_INVAL ?
	    XTC_OK : rc;
}

static void
teardown(void)
{
	struct session *s;
	uint64_t id;
	int k;

	for (id = 1; id < g_next_sid; id++) {
		if ((s = session_get(id)) != NULL &&
		    xtc_chash_remove(g_table, &id, NULL) == XTC_OK)
			xtc_slab_free(g_sessions, s);
	}
	xtc_rcu_synchronize();
	xtc_slab_pressure_destroy(g_pressure);
	xtc_chash_destroy(g_table);
	/* Give every cache's empty chunks back before the last check. */
	(void)xtc_slab_reap_all();
	xtc_slab_destroy(g_sessions);
	xtc_mctx_destroy(g_round_ctx);
	xtc_arena_group_destroy(g_group);
	for (k = N_TENANTS - 1; k >= 0; k--)
		xtc_mctx_destroy(g_t[k].ctx);  /* tenant 0's runs the key cleanup */
	xtc_aligned_free(g_secrets);
}

int
main(int argc, char **argv)
{
	xtc_loop_t *loop = NULL;
	size_t live0 = 0, live1 = 0;
	int round, rc;

	if (argc > 1 && strcmp(argv[1], "-v") == 0) {
		verbose = 1;
	} else if (argc > 1) {
		printf("usage: %s [-v]\n"
		    "Serves %d rounds of %d requests for %d tenants, each "
		    "request a proc with its own memory context under its "
		    "tenant's budget; discards a wedged rollup group and "
		    "rebuilds it; checks every request proc for leaks.  "
		    "Exit 0 iff every check holds.\n", argv[0], N_ROUNDS,
		    N_REQUESTS, N_TENANTS);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	/* The auditor wraps the allocator: turn it on before anything else
	 * allocates. */
	if ((rc = xtc_runtime_set_alloc_audit(1)) != XTC_OK ||
	    (rc = setup()) != XTC_OK || (rc = xtc_loop_create(&loop)) != XTC_OK) {
		printf("setup failed: %s\n", xtc_strerror(rc));
		return 1;
	}
	printf("tenants: %d, %d requests a round, budgets %lld/%lld/%lld "
	    "bytes\n", N_TENANTS, N_REQUESTS, (long long)tenant_budget[0],
	    (long long)tenant_budget[1], (long long)tenant_budget[2]);
	for (round = 0; round < N_ROUNDS && rc == XTC_OK; round++)
		rc = run_round(loop, round);
	if (rc == XTC_OK &&
	    (rc = xtc_proc_spawn(loop, supervisor, loop, NULL, NULL)) == XTC_OK)
		rc = xtc_loop_run(loop);
	if (rc != XTC_OK) {
		printf("run failed: %s\n", xtc_strerror(rc));
		failures++;
	}
	report();
	xtc_loop_destroy(loop);
	xtc_alloc_audit_stats(&live0, NULL);
	teardown();
	/* Everything the program allocated is gone: the audit's live count
	 * dropped by what teardown freed and the auditor holds nothing of a
	 * request.  (The library keeps its own caches until exit, so the
	 * count need not reach zero.) */
	xtc_alloc_audit_stats(&live1, NULL);
	check(live1 < live0, "teardown freed the program's memory");
	if (failures != 0) {
		printf("FAIL: %d check(s) failed\n", failures);
		return 1;
	}
	printf("OK\n");
	return 0;
}
