/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/33_confd/confd.c -- a server's settings, shaped like
 * PostgreSQL's: registered with a kind, a default and bounds, loaded
 * from a postgresql.conf-style file, and shown with SHOW.
 *
 * Each setting is registered once with xtc_cfg_register: its name, a
 * one-line description, its kind (bool, int, int64, double, string or
 * enum), its default, and for a number its bounds.  The program then
 * writes a configuration file and loads it with xtc_cfg_load_file,
 * which parses each value by the kind its name was registered with and
 * applies it through the same checks a direct set goes through.  A line
 * for an unknown name, or a value out of bounds, is skipped, not fatal:
 * a server must come up even when one line of its file is wrong, so the
 * load returns how many lines it applied and the program says how many
 * it skipped.
 *
 * SHOW reads a setting by name.  The name alone does not say how to
 * read it, so SHOW asks xtc_cfg_kind first and then calls the getter of
 * that kind.
 *
 * SESSIONS.  Two clients connect, each served by its own xtc_proc on one
 * loop, and each binds its own xtc_cfg session.  SET in a session
 * changes that session only: a read in the session resolves "this
 * session's value, else the global one", so the other client, and the
 * server's global value, never see it.  BEGIN opens a level
 * (xtc_cfg_session_push), COMMIT keeps what was set in it, ROLLBACK
 * discards it, and RESET drops the session's own value.  Each value
 * carries the source that set it: the client's startup packet sets
 * application_name at CLIENT rank, and a SET is SESSION rank, which
 * SHOW reports the way pg_settings.source does.  The clients interleave
 * on the loop (each yields after every command), so the isolation is
 * real: both are bound at once on one thread.
 *
 * SET GLOBAL AND RELOAD.  After the clients leave, an operator changes
 * settings for the whole server from its admin port (xtc_cfg_set_*,
 * which every session without its own value sees at once), then edits
 * the file and sends the server SIGHUP.  The handler only sets a flag:
 * xtc_cfg_reload uses stdio and a lock, so it is not async-signal-safe,
 * and the main loop calls it when it sees the flag.  The reload applies
 * every line of the file again, so a value the file names wins over the
 * admin port's.  Each setting's on_change callback runs once for every
 * value applied, whether or not it differs from the old one (and a
 * string's callback is not given the old value), so the callback only
 * counts; the server says which parameters changed, as PostgreSQL's log
 * does on SIGHUP, by comparing each setting's text before and after.
 *
 * RESTART SETTINGS.  Some settings size things the runtime creates once:
 * the fiber stack, the blocking pool, io_uring's worker caps.  Like
 * PostgreSQL's postmaster-context parameters they come from the same
 * file but take effect only at startup: the server hands them to the
 * xtc_runtime_set_* knobs before it creates its loop and reads back what
 * is in force with xtc_runtime_get_*.  A reload that names a different
 * value is refused with PostgreSQL's message, and the setting is put
 * back to the value in force so that SHOW does not lie.  With
 * debug_alloc_audit on, the server checks at the end that each client
 * connection freed everything it allocated (xtc_alloc_audit).
 *
 * THE LOG.  The server logs through an xtc_log ring it installs as the
 * process default (xtc_log_swap_default, which hands back the logger it
 * replaced so shutdown can put it back), so libxtc's own diagnostics go
 * to the same place.  log_min_messages is the ring's floor: its
 * on_change callback calls xtc_log_set_floor whenever the global value
 * changes (the file, SET GLOBAL, a reload).  Records below the floor are
 * dropped before they are formatted.  The ring is drained to stdout at
 * quiet points; a burst bigger than the ring between two drains drops
 * the oldest records and counts them (xtc_log_drop_count) instead of
 * blocking the server.  A session's SET log_min_messages changes only
 * that session's value, not the floor: the floor follows the global
 * value, so the reporter client's SET to debug logs nothing extra.
 *
 * STARTUP CHECKS.  Before it reads its file the server checks that the
 * libxtc it runs on has the ABI it was built for (xtc_version_components
 * against XTC_VERSION_MAJOR/_MINOR), installs the crash handler so a
 * fault prints a runtime dump before the core, and sizes work_mem's
 * compiled-in default from the memory the host has free now
 * (xtc_mem_avail, split across the NUMA nodes) rather than a fixed
 * number; where the platform cannot say, it keeps 4 MiB.  With -v it
 * also runs the host-tuning advisor (xtc_runtime_tuning_visit) and
 * prints each finding; the findings depend on the host, so the checked
 * output does not include them.
 *
 * The query path does not look settings up by name: it reads them
 * through xtc_cfg_ref handles resolved once at startup, which still
 * resolve through the bound session.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <errno.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <xtc.h>

static const char *const level_labels[] = { "debug", "info", "warning",
	"error", NULL };

static void on_change(const char *name, const void *old_val,
    const void *new_val, void *user);

#define N_SETTINGS 6
static const char *const setting_names[N_SETTINGS] = { "max_connections",
	"work_mem", "random_page_cost", "log_min_messages", "application_name",
	"fsync" };

/* The restart settings: name, minimum, maximum, default. */
struct restart_setting {
	const char *name;
	const char *desc;
	int min, max, dflt;
};
#define N_RESTART 7
static const struct restart_setting restart[N_RESTART] = {
	{ "fiber_stack_kb", "fiber stack, in KiB", 16, 8192, 64 },
	{ "fiber_stack_reclaim_kb", "stack kept when a fiber parks; 0 off", 0,
	    1024, 0 },
	{ "blocking_threads", "blocking-pool threads; 0 sizes itself", 0, 64,
	    0 },
	{ "io_workers_bound", "io_uring bounded workers per ring", 0, 1024, 4 },
	{ "io_workers_unbound", "io_uring unbounded workers per ring", 0, 1024,
	    0 },
	{ "preempt_involuntary", "signal-context preemption (0 or 1)", 0, 1,
	    0 },
	{ "debug_alloc_audit", "track allocations per process (0 or 1)", 0, 1,
	    0 },
};

/* The server's log ring and how many records it holds. */
#define LOG_RING 8
static xtc_log_t *server_log;

/* The ring's sink: a drained record without its timestamp, which would
 * make the output differ run to run. */
static int
log_sink(void *user, xtc_log_level_t lvl, const char *line, size_t len)
{
	const char *text = memchr(line, ']', len);

	(void)user;
	(void)lvl;
	text = text != NULL ? text + 2 : line;
	printf("log: %.*s", (int)(len - (size_t)(text - line)), text);
	return 0;
}

/* log_min_messages: the global value is the server log's floor. */
static void
on_log_level(const char *name, const void *old_val, const void *new_val,
    void *user)
{
	on_change(name, old_val, new_val, user);
	(void)xtc_log_set_floor(server_log,
	    (xtc_log_level_t)(XTC_LOG_DEBUG + *(const int *)new_val));
}

/* Create the log ring and make it the process default.  *prev gets the
 * default it replaced.  Returns 0, or -1. */
static int
log_open(xtc_log_t **prev)
{
	xtc_log_opts_t o = XTC_LOG_OPTS_INIT;

	o.ring_size = LOG_RING;
	o.floor = XTC_LOG_INFO;
	o.sink = log_sink;
	if (xtc_log_create(&o, &server_log) != XTC_OK)
		return -1;
	return xtc_log_swap_default(server_log, prev) == XTC_OK ? 0 : -1;
}

/* Shutdown: a burst of records with the drain behind, then the last
 * drain, then the old default back. */
static void
log_close(xtc_log_t *prev)
{
	xtc_log_t *mine;
	int i;

	for (i = 1; i <= LOG_RING + 4; i++)
		xtc_logf(XTC_LOG_WARN, "terminating connection {} for shutdown",
		    i);
	(void)xtc_log_drain(server_log);
	printf("log: %d records dropped (the ring holds %d)\n",
	    xtc_log_drop_count(server_log), LOG_RING);
	(void)xtc_log_swap_default(prev, &mine);
	xtc_log_destroy(mine);
}

/* The file the server starts with.  Two lines are wrong on purpose. */
static const char conf_text[] =
    "# confd.conf\n"
    "fiber_stack_kb = 128\n"
    "fiber_stack_reclaim_kb = 16\n"
    "blocking_threads = 4\n"
    "io_workers_bound = 8\n"
    "preempt_involuntary = 0\n"
    "debug_alloc_audit = 1\n"
    "max_connections = 200\n"
    "work_mem = 8388608            # 8 MiB, in bytes\n"
    "random_page_cost = 1.1\n"
    "log_min_messages = info\n"
    "application_name = 'confd demo'\n"
    "fsync = on\n"
    "shared_buffers = 128MB        # not a setting this server has\n"
    "max_connections = 0           # below the minimum: skipped\n";

/* ---- startup checks ---------------------------------------------- */

/* A tuning finding, printed with -v. */
static int
print_finding(const xtc_tuning_finding_t *f, void *user)
{
	(void)user;
	printf("  tuning: %s is %s, %s recommended: %s\n", f->probe,
	    f->current, f->recommended, f->advice);
	return 0;
}

/* work_mem's default: 1/4096 of the memory free now on this node's
 * share of the host, between 4 MiB and 64 MiB.  4 MiB when the platform
 * cannot say how much is free. */
static int64_t
work_mem_default(void)
{
	int64_t avail, v;

	if (xtc_mem_avail(&avail) != XTC_OK)
		return 4LL << 20;
	v = avail / xtc_numa_nnodes() / 4096;
	if (v < (4LL << 20))
		v = 4LL << 20;
	if (v > (64LL << 20))
		v = 64LL << 20;
	return v;
}

/* Refuse to run on a libxtc without the ABI this program was built for,
 * install the crash handler, and with -v describe the host.  Returns 0,
 * or -1. */
static int
startup_checks(int verbose)
{
	xtc_runtime_info_t info = XTC_RUNTIME_INFO_INIT;
	int major, minor, patch, n;
	int64_t avail;

	if (xtc_version_components(&major, &minor, &patch) != XTC_OK ||
	    major != XTC_VERSION_MAJOR || minor < XTC_VERSION_MINOR) {
		fprintf(stderr, "confd: built for libxtc %d.%d, running on %s\n",
		    XTC_VERSION_MAJOR, XTC_VERSION_MINOR, xtc_version_string());
		return -1;
	}
	if (xtc_crash_handler_install() != XTC_OK)
		fprintf(stderr, "confd: no crash handler on this platform\n");
	if (!verbose)
		return 0;
	printf("libxtc %s (ABI %d.%d.%d)\n", xtc_version_string(), major,
	    minor, patch);
	if (xtc_runtime_info(&info) == XTC_OK)
		printf("host: %d CPUs online (%d performance, %d efficiency)\n",
		    info.n_cpus_online, info.n_cpus_perf, info.n_cpus_effic);
	if (xtc_mem_avail(&avail) == XTC_OK)
		printf("host: %lld MiB free, %d NUMA node(s), this thread on "
		       "node %d\n",
		    (long long)(avail >> 20), xtc_numa_nnodes(),
		    xtc_numa_current_node());
	if (xtc_runtime_tuning_visit(print_finding, NULL, &n) == XTC_OK)
		printf("tuning advisor: %d finding(s)\n", n);
	return 0;
}

/* Register the server's settings.  Returns 0, or -1 if one fails. */
static int
settings_register(void)
{
	xtc_cfg_spec_t s[6];
	int i;

	for (i = 0; i < 6; i++)
		s[i] = (xtc_cfg_spec_t)XTC_CFG_SPEC_INIT;
	s[0].name = "max_connections";
	s[0].short_desc = "most client connections at once";
	s[0].kind = XTC_CFG_INT;
	s[0].dflt.d_int = 100;
	s[0].min_int = 1;
	s[0].max_int = 10000;
	s[1].name = "work_mem";
	s[1].short_desc = "memory for one sort or hash, in bytes";
	s[1].kind = XTC_CFG_INT64;
	s[1].dflt.d_int64 = work_mem_default();
	s[1].min_int = 64LL << 10;
	s[1].max_int = 1LL << 40;
	s[2].name = "random_page_cost";
	s[2].short_desc = "planner cost of a random page read";
	s[2].kind = XTC_CFG_DOUBLE;
	s[2].dflt.d_double = 4.0;
	s[2].min_double = 0.0;
	s[2].max_double = 1000.0;
	s[3].name = "log_min_messages";
	s[3].short_desc = "least severe message that is logged";
	s[3].kind = XTC_CFG_ENUM;
	s[3].dflt.d_enum = 1;
	s[3].enum_labels = level_labels;
	s[3].n_enum_labels = 4;
	s[4].name = "application_name";
	s[4].short_desc = "name reported for this server";
	s[4].kind = XTC_CFG_STRING;
	s[4].dflt.d_string = "";
	s[5].name = "fsync";
	s[5].short_desc = "flush writes to disk before acknowledging";
	s[5].kind = XTC_CFG_BOOL;
	s[5].dflt.d_bool = 1;
	for (i = 0; i < 6; i++) {
		s[i].on_change = i == 3 ? on_log_level : on_change;
		if (xtc_cfg_register(&s[i]) != XTC_OK)
			return -1;
	}
	for (i = 0; i < N_RESTART; i++) {
		xtc_cfg_spec_t r = XTC_CFG_SPEC_INIT;
		r.name = restart[i].name;
		r.short_desc = restart[i].desc;
		r.kind = XTC_CFG_INT;
		r.dflt.d_int = restart[i].dflt;
		r.min_int = restart[i].min;
		r.max_int = restart[i].max;
		r.on_change = on_change;
		if (xtc_cfg_register(&r) != XTC_OK)
			return -1;
	}
	return 0;
}

/* The value of setting `name` as text, read by its kind through the
 * calling fiber's bound session (or the global value).  Returns 0, or
 * -1 for an unknown name. */
static int
value_text(const char *name, char *buf, size_t cap)
{
	xtc_cfg_kind_t kind;
	char *copy = NULL;
	int64_t i64 = 0;
	double d = 0;
	int i = 0;

	if (xtc_cfg_kind(name, &kind) != XTC_OK)
		return -1;
	switch (kind) {
	case XTC_CFG_BOOL:
		(void)xtc_cfg_get_bool(name, &i);
		(void)snprintf(buf, cap, "%s", i ? "on" : "off");
		break;
	case XTC_CFG_INT:
		(void)xtc_cfg_get_int(name, &i);
		(void)snprintf(buf, cap, "%d", i);
		break;
	case XTC_CFG_INT64:
		(void)xtc_cfg_get_int64(name, &i64);
		(void)snprintf(buf, cap, "%lld", (long long)i64);
		break;
	case XTC_CFG_DOUBLE:
		(void)xtc_cfg_get_double(name, &d);
		(void)snprintf(buf, cap, "%g", d);
		break;
	case XTC_CFG_STRING:
		/* A copy: another session's SET or a reload may free the
		 * registry's own buffer while this one is formatting. */
		(void)xtc_cfg_get_string_copy(name, &copy);
		(void)snprintf(buf, cap, "'%s'", copy != NULL ? copy : "");
		xtc_free(copy);
		break;
	case XTC_CFG_ENUM:
		(void)xtc_cfg_get_enum(name, &i);
		/* The registry enforces the label range on every set. */
		XTC_ASSERT_F(i >= 0 && i < 4, "%s: enum index %d", name, i);
		(void)snprintf(buf, cap, "%s", level_labels[i]);
		break;
	}
	return 0;
}

/* SHOW name, globally. */
static void
show(const char *name)
{
	char v[128];

	if (value_text(name, v, sizeof v) != 0)
		printf("SHOW %s: unrecognized setting\n", name);
	else
		printf("SHOW %s: %s\n", name, v);
}

/* ---- the sessions ------------------------------------------------- */

#define N_CLIENTS 2
#define OUT_CAP 2048

struct client {
	const char *name;         /* the startup packet's application_name */
	const char *const *script;
	xtc_cfg_session_t *cfg;
	xtc_pid_t pid;
	char out[OUT_CAP];
	size_t len;
};

static const char *const script_a[] = { "SET work_mem = 67108864",
	"SHOW work_mem", "SELECT", "BEGIN", "SET random_page_cost = 1.5",
	"SET fsync = off", "ROLLBACK", "SHOW fsync", "RESET work_mem",
	"SHOW work_mem", NULL };
static const char *const script_b[] = { "SHOW work_mem", "BEGIN",
	"SET log_min_messages = debug", "SET max_connections = 50", "COMMIT",
	"SHOW log_min_messages", "DEBUG DUMP", "SET max_connections = 0",
	"SET application_name = 'nightly report'", "SHOW application_name",
	"SELECT", NULL };

static struct client clients[N_CLIENTS] = {
	{ .name = "psql", .script = script_a },
	{ .name = "reporter", .script = script_b },
};
static xtc_cfg_ref_t ref_work_mem, ref_page_cost, ref_fsync, ref_max_conn,
    ref_app;
static int failures;

static int
refs_resolve(void)
{
	return xtc_cfg_ref("work_mem", &ref_work_mem) == XTC_OK &&
	        xtc_cfg_ref("random_page_cost", &ref_page_cost) == XTC_OK &&
	        xtc_cfg_ref("fsync", &ref_fsync) == XTC_OK &&
	        xtc_cfg_ref("max_connections", &ref_max_conn) == XTC_OK &&
	        xtc_cfg_ref("application_name", &ref_app) == XTC_OK ?
	    0 :
	    -1;
}

static void
say(struct client *c, const char *fmt, ...)
{
	va_list ap;

	va_start(ap, fmt);
	if (c->len < OUT_CAP)
		c->len += (size_t)vsnprintf(c->out + c->len, OUT_CAP - c->len,
		    fmt, ap);
	va_end(ap);
}

/* SELECT: the query path, reading its settings through the handles. */
static void
query(struct client *c)
{
	const char *app = NULL;
	int64_t work_mem = 0;
	double cost = 0;
	int fsync = 0, max_conn = 0;

	(void)xtc_cfg_ref_get_int64(ref_work_mem, &work_mem);
	(void)xtc_cfg_ref_get_double(ref_page_cost, &cost);
	(void)xtc_cfg_ref_get_bool(ref_fsync, &fsync);
	(void)xtc_cfg_ref_get_int(ref_max_conn, &max_conn);
	(void)xtc_cfg_ref_get_string(ref_app, &app);
	say(c, "  SELECT [%s]: sort of 32 MiB %s, %s scan, fsync %s, "
	       "%d connections allowed\n",
	    app, work_mem >= (32LL << 20) ? "in memory" : "on disk",
	    cost < 2.0 ? "index" : "sequential", fsync ? "on" : "off",
	    max_conn);
}

/* SET name = value: parse by the setting's kind, set it in the session. */
static int
set(xtc_cfg_session_t *s, const char *name, const char *val)
{
	xtc_cfg_kind_t kind;
	char text[64];
	int i;

	if (xtc_cfg_kind(name, &kind) != XTC_OK)
		return XTC_E_NOTFOUND;
	switch (kind) {
	case XTC_CFG_BOOL:
		return xtc_cfg_session_set_bool(s, name, strcmp(val, "on") == 0,
		    XTC_CFG_SRC_SESSION);
	case XTC_CFG_INT:
		return xtc_cfg_session_set_int(s, name, atoi(val),
		    XTC_CFG_SRC_SESSION);
	case XTC_CFG_INT64:
		return xtc_cfg_session_set_int64(s, name, strtoll(val, NULL, 10),
		    XTC_CFG_SRC_SESSION);
	case XTC_CFG_DOUBLE:
		return xtc_cfg_session_set_double(s, name, strtod(val, NULL),
		    XTC_CFG_SRC_SESSION);
	case XTC_CFG_STRING:
		(void)xtc_strlcpy(text, val + (val[0] == '\''), sizeof text);
		text[strcspn(text, "'")] = '\0';
		return xtc_cfg_session_set_string(s, name, text,
		    XTC_CFG_SRC_SESSION);
	case XTC_CFG_ENUM:
		for (i = 0; level_labels[i] != NULL; i++)
			if (strcmp(val, level_labels[i]) == 0)
				return xtc_cfg_session_set_enum(s, name, i,
				    XTC_CFG_SRC_SESSION);
		return XTC_E_INVAL;
	}
	return XTC_E_INVAL;
}

static const char *const source_name[] = { "default", "file",
	"database", "user", "client", "session", "override" };

/* DEBUG DUMP: the runtime dump into a file, checked for both clients'
 * names.  Returns XTC_OK, or the failing call's code. */
static int
debug_dump(struct client *c)
{
	char path[512], text[8192];
	size_t n;
	int fd, rc;

	if ((rc = xtc_fs_tmpdir(path, sizeof path)) != XTC_OK)
		return rc;
	if (xtc_strlcat(path, "/confd-dump.XXXXXX", sizeof path) >= sizeof path)
		return XTC_E_INVAL;
	if ((rc = xtc_fs_mkstemp(path, &fd)) != XTC_OK)
		return rc;
	xtc_dump(fd);
	rc = xtc_fs_pread(fd, text, sizeof text - 1, 0, &n);
	(void)xtc_fs_close(fd);
	(void)xtc_fs_unlink(path);
	if (rc != XTC_OK)
		return rc;
	text[n] = '\0';
	say(c, "  runtime dump written; it lists %s and %s\n",
	    strstr(text, "name=psql") != NULL ? "psql" : "NOT psql",
	    strstr(text, "name=reporter") != NULL ? "reporter" : "NOT reporter");
	return XTC_OK;
}

/* Run one command of a client's script in its bound session. */
static void
command(struct client *c, const char *line)
{
	char name[64], v[128];
	const char *eq;
	xtc_cfg_source_t src;
	int rc = XTC_OK;

	say(c, "  %s> %s\n", c->name, line);
	if (strcmp(line, "SELECT") == 0) {
		query(c);
	} else if (strcmp(line, "DEBUG DUMP") == 0) {
		rc = debug_dump(c);
	} else if (strcmp(line, "BEGIN") == 0) {
		rc = xtc_cfg_session_push(c->cfg);
	} else if (strcmp(line, "COMMIT") == 0) {
		rc = xtc_cfg_session_commit(c->cfg);
	} else if (strcmp(line, "ROLLBACK") == 0) {
		rc = xtc_cfg_session_abort(c->cfg);
	} else if (strncmp(line, "RESET ", 6) == 0) {
		rc = xtc_cfg_session_reset(c->cfg, line + 6);
	} else if (strncmp(line, "SHOW ", 5) == 0) {
		if (value_text(line + 5, v, sizeof v) != 0 ||
		    xtc_cfg_session_source(c->cfg, line + 5, &src) != XTC_OK)
			rc = XTC_E_NOTFOUND;
		else
			say(c, "  %s (source %s)\n", v, source_name[src]);
	} else if (strncmp(line, "SET ", 4) == 0 &&
	    (eq = strstr(line, " = ")) != NULL) {
		(void)snprintf(name, sizeof name, "%.*s", (int)(eq - line - 4),
		    line + 4);
		rc = set(c->cfg, name, eq + 3);
	}
	if (rc != XTC_OK) {
		say(c, "  ERROR: %s\n", xtc_strerror(rc));
		xtc_logf(XTC_LOG_ERROR, "{}: \"{}\": {}", c->name, line,
		    xtc_strerror(rc));
	}
}

/* One client connection: bind its session, run its script one command
 * per turn, unbind. */
static void
client_proc(void *arg)
{
	struct client *c = arg;
	int i;

	(void)xtc_cfg_session_bind(c->cfg);
	if (xtc_cfg_session_current() != c->cfg)
		failures++;
	xtc_logf(XTC_LOG_INFO, "connection authorized: application_name={}",
	    c->name);
	for (i = 0; c->script[i] != NULL; i++) {
		command(c, c->script[i]);
		xtc_yield();
	}
	xtc_logf(XTC_LOG_DEBUG, "disconnection: application_name={}", c->name);
	(void)xtc_cfg_session_bind(NULL);
}

/* debug_alloc_audit: every allocation a client connection made (its
 * session's string values, SHOW's copies) must be freed by now. */
static void
leak_check(void)
{
	size_t n, bytes;
	int i;

	for (i = 0; i < N_CLIENTS; i++) {
		xtc_alloc_audit_proc_leaks(clients[i].pid, &n, &bytes);
		say(&clients[i], "  %s: %zu allocations left, %zu bytes\n",
		    clients[i].name, n, bytes);
		if (n != 0)
			failures++;
	}
}

/* Connect both clients and run them on one loop.  Returns 0, or -1. */
static int
sessions_run(void)
{
	xtc_loop_t *loop;
	int i, rc = 0;

	if (xtc_loop_create(&loop) != XTC_OK)
		return -1;
	for (i = 0; i < N_CLIENTS && rc == 0; i++) {
		struct client *c = &clients[i];
		say(c, "client %s:\n", c->name);
		/* The startup packet's application_name, at CLIENT rank. */
		if (xtc_cfg_session_create(&c->cfg) != XTC_OK ||
		    xtc_cfg_session_set_string(c->cfg, "application_name",
		        c->name, XTC_CFG_SRC_CLIENT) != XTC_OK ||
		    xtc_proc_spawn(loop, client_proc, c, &(xtc_proc_opts_t){
		        .size = sizeof(xtc_proc_opts_t), .name = c->name },
		        &c->pid) != XTC_OK)
			rc = -1;
	}
	if (rc == 0 && xtc_loop_run(loop) != XTC_OK)
		rc = -1;
	xtc_loop_destroy(loop);
	for (i = 0; i < N_CLIENTS; i++)
		xtc_cfg_session_destroy(clients[i].cfg);
	if (xtc_runtime_get_alloc_audit())
		leak_check();
	return rc;
}

/* ---- restart settings: the runtime knobs ------------------------- */

/* The value of restart setting i that the runtime has in force, in the
 * setting's own unit. */
static int
in_force(int i)
{
	unsigned bound, unbound;

	xtc_runtime_get_iowq_workers(&bound, &unbound);
	switch (i) {
	case 0:
		return (int)(xtc_runtime_get_stack_size() / 1024);
	case 1:
		return (int)(xtc_runtime_get_stack_reclaim() / 1024);
	case 2:
		return xtc_runtime_get_blocking_threads();
	case 3:
		return (int)bound;
	case 4:
		return (int)unbound;
	case 5:
		return xtc_runtime_get_preempt_involuntary();
	default:
		return xtc_runtime_get_alloc_audit();
	}
}

/* Hand the restart settings to the runtime, before the loop exists.
 * Returns 0, or -1 if the runtime refused one. */
static int
runtime_apply(void)
{
	int v[N_RESTART], i, rc = XTC_OK;

	for (i = 0; i < N_RESTART; i++)
		(void)xtc_cfg_get_int(restart[i].name, &v[i]);
	if (xtc_runtime_set_stack_size((size_t)v[0] * 1024) != XTC_OK ||
	    xtc_runtime_set_stack_reclaim((size_t)v[1] * 1024) != XTC_OK ||
	    (v[2] > 0 && xtc_runtime_set_blocking_threads(v[2]) != XTC_OK) ||
	    xtc_runtime_set_preempt_involuntary(v[5]) != XTC_OK ||
	    xtc_runtime_set_alloc_audit(v[6]) != XTC_OK)
		rc = XTC_E_INVAL;
	xtc_runtime_set_iowq_workers((unsigned)v[3], (unsigned)v[4]);
	printf("restart settings in force:");
	for (i = 0; i < N_RESTART; i++)
		printf(" %s=%d", restart[i].name, in_force(i));
	printf("\n");
	return rc == XTC_OK ? 0 : -1;
}

/* After a reload: refuse a restart setting the file changed, and put it
 * back to the value in force. */
static void
runtime_recheck(void)
{
	int i, v;

	for (i = 0; i < N_RESTART; i++) {
		(void)xtc_cfg_get_int(restart[i].name, &v);
		if (v == in_force(i))
			continue;
		printf("  parameter \"%s\" cannot be changed without restarting "
		       "the server\n",
		    restart[i].name);
		(void)xtc_cfg_set_int(restart[i].name, in_force(i));
	}
}

/* ---- set global and reload --------------------------------------- */

/* The file after the operator's edit: work_mem doubled, the planner
 * back to its default cost, fsync off for a bulk load. */
static const char conf_edited[] =
    "# confd.conf, edited\n"
    "fiber_stack_kb = 256         # needs a restart\n"
    "fiber_stack_reclaim_kb = 16\n"
    "blocking_threads = 4\n"
    "io_workers_bound = 8\n"
    "preempt_involuntary = 0\n"
    "debug_alloc_audit = 1\n"
    "max_connections = 200\n"
    "work_mem = 16777216\n"
    "random_page_cost = 4.0\n"
    "log_min_messages = warning\n"
    "application_name = 'confd demo'\n"
    "fsync = off\n";

static volatile sig_atomic_t reload_requested;
static int changes;

static void
on_sighup(int sig)
{
	(void)sig;
	reload_requested = 1;
}

/* Every setting's on_change: count the values applied. */
static void
on_change(const char *name, const void *old_val, const void *new_val,
    void *user)
{
	(void)name;
	(void)old_val;
	(void)new_val;
	(void)user;
	changes++;
}

/* The admin port: SET GLOBAL for each kind, one of them out of range. */
static void
set_global(void)
{
	int rc;

	printf("admin: SET GLOBAL\n");
	changes = 0;
	(void)xtc_cfg_set_int("max_connections", 300);
	(void)xtc_cfg_set_int64("work_mem", 32LL << 20);
	(void)xtc_cfg_set_double("random_page_cost", 1.25);
	(void)xtc_cfg_set_bool("fsync", 1);
	(void)xtc_cfg_set_string("application_name", "confd (maintenance)");
	(void)xtc_cfg_set_enum("log_min_messages", 0);
	xtc_logf(XTC_LOG_DEBUG, "SET GLOBAL from the admin port");
	rc = xtc_cfg_set_int("max_connections", 20000);
	printf("  max_connections = 20000: %s\n", xtc_strerror(rc));
	printf("  %d values applied\n", changes);
}

/* Rewrite the file at path, raise SIGHUP, and reload when the main loop
 * sees the flag.  Returns the reload's applied count, or -1. */
static int
edit_and_reload(const char *path)
{
	char before[N_SETTINGS][128], after[128];
	size_t done;
	int fd, i, rc;

	for (i = 0; i < N_SETTINGS; i++)
		(void)value_text(setting_names[i], before[i], sizeof before[i]);
	if (xtc_fs_open(path, XTC_FS_WRITE | XTC_FS_TRUNC, &fd) != XTC_OK)
		return -1;
	rc = xtc_fs_pwrite(fd, conf_edited, strlen(conf_edited), 0, &done);
	if (xtc_fs_close(fd) != XTC_OK || rc != XTC_OK ||
	    done != strlen(conf_edited))
		return -1;
	if (signal(SIGHUP, on_sighup) == SIG_ERR || raise(SIGHUP) != 0)
		return -1;
	if (!reload_requested)
		return -1;
	reload_requested = 0;
	printf("SIGHUP: reloading the file\n");
	xtc_logf(XTC_LOG_INFO, "received SIGHUP, reloading configuration files");
	changes = 0;
	rc = xtc_cfg_reload();
	printf("  %d lines applied, %d values applied\n", rc, changes);
	runtime_recheck();
	for (i = 0; i < N_SETTINGS; i++) {
		(void)value_text(setting_names[i], after, sizeof after);
		if (strcmp(before[i], after) != 0)
			printf("  parameter \"%s\" changed to %s\n",
			    setting_names[i], after);
	}
	return rc;
}

/* The number of `name = value` lines in a conf file's text. */
static int
conf_lines(const char *text)
{
	int n = 0;

	for (; *text != '\0'; text = strchr(text, '\n') + 1)
		if (*text != '#' && strchr(text, '=') != NULL &&
		    strchr(text, '=') < strchr(text, '\n'))
			n++;
	return n;
}

/* Load confd.auto.conf from the directory of path when it exists.
 * Returns the lines applied (0 when there is no such file), or -1. */
static int
load_auto(const char *path)
{
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;
	char auto_path[600];
	const char *slash = strrchr(path, '/');
	int rc;

	(void)snprintf(auto_path, sizeof auto_path, "%.*s/confd.auto.conf",
	    (int)(slash - path), path);
	rc = xtc_aio_stat(auto_path, 0, &st);
	if (xtc_err_errno(rc) == ENOENT) {
		printf("no confd.auto.conf: nothing to add\n");
		return 0;
	}
	if (rc != XTC_OK) {
		fprintf(stderr, "confd: %s: %s\n", auto_path, xtc_strerror(rc));
		return -1;
	}
	return xtc_cfg_load_file(auto_path);
}

/* Write conf_text to a new file in the temporary directory; path gets
 * its name.  Returns 0, or -1. */
static int
conf_write(char *path, size_t cap)
{
	size_t done;
	int fd;

	if (xtc_fs_tmpdir(path, cap) != XTC_OK ||
	    xtc_strlcat(path, "/confd.XXXXXX", cap) >= cap ||
	    xtc_fs_mkstemp(path, &fd) != XTC_OK)
		return -1;
	if (xtc_fs_pwrite(fd, conf_text, strlen(conf_text), 0, &done) !=
	        XTC_OK ||
	    done != strlen(conf_text)) {
		(void)xtc_fs_close(fd);
		return -1;
	}
	return xtc_fs_close(fd) == XTC_OK ? 0 : -1;
}

int
main(int argc, char **argv)
{
	const char *banner;
	xtc_log_t *prev_log;
	char path[512];
	int applied, i, verbose = 0;

	if (argc > 1 && strcmp(argv[1], "-v") == 0) {
		verbose = 1;
	} else if (argc > 1) {
		printf("usage: %s [-v]\n"
		       "Registers a server's settings, loads them from a "
		       "postgresql.conf-style file, serves two client sessions, "
		       "and reloads.  -v also prints the host and the tuning "
		       "advisor's findings.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	if (startup_checks(verbose) != 0)
		return 1;
	if (settings_register() != 0 || log_open(&prev_log) != 0 ||
	    conf_write(path, sizeof path) != 0) {
		fprintf(stderr, "confd: setup failed\n");
		return 1;
	}
	/* With -v, the advisor's findings also go to the server log, as an
	 * xtc_app does at start: the logging form of the check above. */
	if (verbose) {
		xtc_runtime_tuning_check();
		(void)xtc_log_drain(server_log);
	}
	printf("%d settings registered\n", xtc_cfg_count());
	/* Nothing else runs yet, so the lent string cannot be freed under
	 * us; a session or a reload later reads with a copy instead. */
	(void)xtc_cfg_get_string("application_name", &banner);
	printf("starting, application_name '%s'\n", banner);
	applied = xtc_cfg_load_file(path);
	printf("loaded the file: %d lines applied, %d skipped\n", applied,
	    conf_lines(conf_text) - applied);
	if (load_auto(path) != 0)
		return 1;
	for (i = 0; i < N_SETTINGS; i++)
		show(setting_names[i]);
	show("shared_buffers");
	if (runtime_apply() != 0) {
		fprintf(stderr, "confd: the runtime refused a restart setting\n");
		return 1;
	}
	if (refs_resolve() != 0 || sessions_run() != 0) {
		fprintf(stderr, "confd: the sessions failed\n");
		return 1;
	}
	for (i = 0; i < N_CLIENTS; i++)
		fputs(clients[i].out, stdout);
	(void)xtc_log_drain(server_log);
	printf("after the sessions, globally:\n");
	show("work_mem");
	show("application_name");
	set_global();
	show("work_mem");
	(void)xtc_log_drain(server_log);
	if (edit_and_reload(path) != N_SETTINGS + N_RESTART - 1) {
		fprintf(stderr, "confd: the reload failed\n");
		failures++;
	}
	(void)xtc_log_drain(server_log);
	log_close(prev_log);
	(void)xtc_fs_unlink(path);
	return applied == N_SETTINGS + N_RESTART - 1 && failures == 0 ? 0 : 1;
}
