/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/26_spool/spool.c -- a durable mail spool in the maildir
 * layout: deliveries that survive a crash, a consumer that wakes when
 * one arrives, and the checks that keep a hostile entry out.
 *
 * A spool is three directories.  A delivery writes its file in tmp/,
 * syncs it, and renames it into new/, where it appears whole or not at
 * all; the rename is durable once new/ itself is synced.  A consumer
 * claims a message by renaming it from new/ to cur/, processes it, and
 * deletes it.  A crash leaves at worst a partial file in tmp/, which the
 * next start removes.  Postfix, qmail and Dovecot keep mail this way; the
 * same shape suits any job or upload spool that must not lose an
 * acknowledged item.
 *
 * The program, on one loop:
 *
 *   setup     the spool directory is made with mode 0700
 *             (xtc_fs_mkdir_mode: the spool holds other people's mail),
 *             and two leftovers are planted, as a crash and an
 *             attacker would leave them: a partial delivery in tmp/ and
 *             a symlink in new/ that points outside the spool.
 *   recovery  tmp/ is walked; xtc_fs_lstat describes each entry without
 *             following a link, and every leftover is removed.
 *   producer  a proc delivers MESSAGES messages: xtc_aio_open in tmp/,
 *             xtc_aio_pwrite, xtc_aio_fsync, xtc_aio_rename into new/,
 *             then xtc_fs_sync_dir(new/) on the blocking pool, after
 *             which the delivery counts as acknowledged.
 *   consumer  a proc watches new/ (xtc_fs_watch_open/_wait/_close) and
 *             on each wake lists it with xtc_aio_dir_read.  It asks
 *             xtc_aio_stat with XTC_FS_NOFOLLOW what each entry is,
 *             removes anything that is not a regular file, claims the
 *             rest with xtc_aio_rename into cur/, reads each claim with
 *             an XTC_FS_NOFOLLOW open, checks it, and deletes it with
 *             xtc_aio_unlink.
 *
 * Every message carries its sequence number and a checksum.  The output
 * is deterministic (wake counts are printed with -v only).  Exit 0 iff
 * every check holds.
 *
 * Uses only the public xtc_* API, plus symlink(2) to plant the hostile
 * entry (this is a consumer program).
 */

#define _POSIX_C_SOURCE 200809L /* symlink */

#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include "xtc.h"

#define MESSAGES 12
#define BODY_MAX 256
#define WAKE_TIMEOUT_NS (5000LL * 1000000) /* a stuck consumer gives up */

static int verbose;
static int failures;
static char g_spool[1024];      /* the spool directory */
static char g_outside[1100];    /* a file outside it the symlink aims at */

/* What the run observed, for the report after it. */
static struct {
	int stale_removed;          /* leftovers recovery removed from tmp/ */
	int delivered;              /* deliveries acknowledged */
	int consumed;               /* messages consumed intact */
	int in_order;               /* 1 while they came in sequence order */
	int corrupt;                /* messages that failed their check */
	int refused;                /* non-regular entries removed from new/ */
	int wakes;                  /* watch wakes the consumer took */
	int err;                    /* first error, 0 if none */
} g;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

static void
fail(int rc, const char *what)
{
	if (g.err == 0)
		g.err = rc;
	printf("%s failed: %s\n", what, xtc_strerror(rc));
}

static void
spool_path(char *buf, size_t cap, const char *sub, const char *name)
{
	snprintf(buf, cap, "%s/%s%s%s", g_spool, sub, name ? "/" : "",
	    name ? name : "");
}

/* FNV-1a, for the message checksum. */
static uint32_t
fnv(const char *s, size_t n)
{
	uint32_t h = 2166136261u;
	size_t i;

	for (i = 0; i < n; i++)
		h = (h ^ (uint8_t)s[i]) * 16777619u;
	return h;
}

/* A message body: "seq <n> csum <hex>\n<text>". */
static int
msg_build(char *buf, size_t cap, int seq)
{
	char text[128];
	int n;

	n = snprintf(text, sizeof text, "order %d: %d widgets for "
	    "customer %d\n", seq, seq * 3 % 7 + 1, 1000 + seq);
	return snprintf(buf, cap, "seq %04d csum %08x\n%s", seq,
	    (unsigned)fnv(text, (size_t)n), text);
}

/* The sequence number of a body that passes its check, else -1. */
static int
msg_check(const char *buf, size_t n)
{
	unsigned csum;
	int seq;
	const char *text = memchr(buf, '\n', n);

	if (text == NULL || sscanf(buf, "seq %d csum %x", &seq, &csum) != 2)
		return -1;
	text++;
	return fnv(text, n - (size_t)(text - buf)) == csum ? seq : -1;
}

/* xtc_fs_sync_dir blocks, so a fiber runs it on the blocking pool. */
static int
sync_dir_job(void *arg)
{
	return xtc_fs_sync_dir(arg);
}

static int
sync_dir(const char *dir)
{
	int rc, res = XTC_E_IO;

	while ((rc = xtc_blocking_run(sync_dir_job, (void *)dir, &res)) ==
	    XTC_E_AGAIN)
		(void)xtc_proc_sleep(1000000);
	return rc != XTC_OK ? rc : res;
}

/*
 * One delivery.  The file is complete and synced before it gets its
 * name in new/, so a consumer never sees a partial message, and the
 * delivery is acknowledged only after new/ is synced, so a crash cannot
 * take back a message the producer reported as delivered.
 */
static int
deliver(int seq)
{
	char name[32], tmp[1100], dst[1100], dir[1100], body[BODY_MAX];
	int fd, n, rc;

	snprintf(name, sizeof name, "%04d.msg", seq);
	spool_path(tmp, sizeof tmp, "tmp", name);
	spool_path(dst, sizeof dst, "new", name);
	spool_path(dir, sizeof dir, "new", NULL);
	n = msg_build(body, sizeof body, seq);
	fd = xtc_aio_open(tmp, XTC_FS_WRITE | XTC_FS_CREATE | XTC_FS_EXCL);
	if (fd < 0)
		return fd;
	rc = xtc_aio_pwrite(fd, body, (uint32_t)n, 0);
	if (rc == n)
		rc = xtc_aio_fsync(fd);
	(void)xtc_fs_close(fd);
	if (rc < 0 || (rc = xtc_aio_rename(tmp, dst)) != 0)
		return rc < 0 ? rc : XTC_E_IO;
	return sync_dir(dir);
}

static void
producer(void *arg)
{
	int seq, rc;

	(void)arg;
	for (seq = 1; seq <= MESSAGES; seq++) {
		if ((rc = deliver(seq)) != XTC_OK) {
			fail(rc, "delivery");
			return;
		}
		g.delivered++;
		/* Space the deliveries so the consumer sees several wakes. */
		(void)xtc_proc_sleep(2000000);
	}
}

/*
 * Consume one entry of new/.  The stat does not follow a link, so an
 * entry that is not a regular file is removed (the link, never what it
 * points at).  The claim is a rename into cur/; the open of the claim
 * refuses a symlink too, which closes the window between the stat and
 * the open.
 */
static int
consume(const char *name)
{
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;
	char src[1100], dst[1100], body[BODY_MAX];
	int fd, n, seq, rc;

	spool_path(src, sizeof src, "new", name);
	spool_path(dst, sizeof dst, "cur", name);
	if ((rc = xtc_aio_stat(src, XTC_FS_NOFOLLOW, &st)) != 0)
		return rc;
	if (st.kind != XTC_FS_KIND_REGULAR) {
		g.refused++;
		return xtc_aio_unlink(src);
	}
	if ((rc = xtc_aio_rename(src, dst)) != 0)
		return rc;
	fd = xtc_aio_open(dst, XTC_FS_READ | XTC_FS_NOFOLLOW);
	if (fd < 0)
		return fd;
	n = xtc_aio_pread(fd, body, sizeof body, 0);
	(void)xtc_fs_close(fd);
	if (n < 0)
		return n;
	seq = msg_check(body, (size_t)n);
	if (seq < 0)
		g.corrupt++;
	else if (seq != g.consumed + 1)
		g.in_order = 0;
	if (seq >= 0)
		g.consumed++;
	return xtc_aio_unlink(dst);
}

/* List new/ and consume what is there, in name order. */
static int
drain(const char *dir)
{
	char *names, *p;
	int n, i, rc;

	if ((rc = xtc_aio_dir_read(dir, &names, &n)) != XTC_OK)
		return rc;
	for (i = 0, p = names; i < n && rc == XTC_OK; i++, p += strlen(p) + 1)
		rc = consume(p);
	xtc_free(names);
	return rc;
}

/*
 * The consumer.  The watch is opened BEFORE the first listing: a message
 * that lands between the two is then either in the listing or a pending
 * wake, never missed.  A wake says only that something changed, so each
 * one is followed by a full listing.
 */
static void
consumer(void *arg)
{
	xtc_fs_watch_t *w;
	char dir[1100];
	int rc;

	(void)arg;
	spool_path(dir, sizeof dir, "new", NULL);
	if ((rc = xtc_fs_watch_open(dir, &w)) != XTC_OK) {
		fail(rc, "watch");
		return;
	}
	rc = drain(dir);
	while (rc == XTC_OK && g.consumed + g.corrupt < MESSAGES) {
		if ((rc = xtc_fs_watch_wait(w, WAKE_TIMEOUT_NS)) != XTC_OK)
			break;
		g.wakes++;
		rc = drain(dir);
	}
	xtc_fs_watch_close(w);
	if (rc != XTC_OK)
		fail(rc, "consumer");
}

/* Write a small file at path. */
static int
put_file(const char *path, const char *text)
{
	size_t done;
	int fd, rc;

	if ((rc = xtc_fs_open(path, XTC_FS_WRITE | XTC_FS_CREATE |
	    XTC_FS_TRUNC, &fd)) != XTC_OK)
		return rc;
	rc = xtc_fs_pwrite(fd, text, strlen(text), 0, &done);
	(void)xtc_fs_close(fd);
	return rc;
}

/*
 * The spool directory, private to its owner, and the two leftovers a
 * real spool can hold at start: a partial delivery a crash left in tmp/,
 * and a symlink someone with write access dropped into new/, aimed at a
 * file outside the spool.
 */
static int
setup(void)
{
	static const char *const sub[] = { "tmp", "new", "cur" };
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;
	char tmpdir[512], p[1100];
	int i, rc;

	if (xtc_fs_tmpdir(tmpdir, sizeof tmpdir) != XTC_OK)
		snprintf(tmpdir, sizeof tmpdir, "/tmp");
	/* A unique name: try a few random ones.  A taken name comes back
	 * as XTC_E_INVAL today, the same code as a bad path, so the loop
	 * is bounded rather than retrying on that code forever. */
	for (i = 0; i < 16; i++) {
		snprintf(g_spool, sizeof g_spool, "%s/spool-%08llx", tmpdir,
		    (unsigned long long)(xtc_rand_u64() & 0xffffffffu));
		if ((rc = xtc_fs_mkdir_mode(g_spool, 0700)) == XTC_OK)
			break;
	}
	if (rc != XTC_OK)
		return rc;
	for (i = 0; i < 3; i++) {
		spool_path(p, sizeof p, sub[i], NULL);
		if ((rc = xtc_fs_mkdir_mode(p, 0700)) != XTC_OK)
			return rc;
	}
	if ((rc = xtc_fs_stat(g_spool, &st)) != XTC_OK)
		return rc;
	check(st.kind == XTC_FS_KIND_DIR, "the spool is a directory");
	spool_path(p, sizeof p, "tmp", "0007.crashed");
	if ((rc = put_file(p, "seq 0007 csum 0")) != XTC_OK)
		return rc;
	snprintf(g_outside, sizeof g_outside, "%s.outside", g_spool);
	if ((rc = put_file(g_outside, "not mail\n")) != XTC_OK)
		return rc;
	spool_path(p, sizeof p, "new", "0000.msg");
	if (symlink(g_outside, p) != 0)
		return XTC_E_IO;
	if (verbose)
		printf("  spool %s\n", g_spool);
	return XTC_OK;
}

/*
 * Start-up recovery: nothing in tmp/ at start belongs to a live
 * delivery, so every entry goes.  xtc_fs_lstat describes a link itself,
 * so a symlink planted there is removed, not followed.
 */
static int
recover(void)
{
	xtc_fs_dir_t *d;
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;
	const char *name;
	char dir[1100], p[1100];
	int rc;

	spool_path(dir, sizeof dir, "tmp", NULL);
	if ((rc = xtc_fs_dir_open(dir, &d)) != XTC_OK)
		return rc;
	while ((rc = xtc_fs_dir_next(d, &name)) == XTC_OK && name != NULL) {
		if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0)
			continue;
		spool_path(p, sizeof p, "tmp", name);
		if ((rc = xtc_fs_lstat(p, &st)) != XTC_OK)
			break;
		if (st.kind == XTC_FS_KIND_DIR)
			continue;
		if ((rc = xtc_fs_unlink(p)) != XTC_OK)
			break;
		g.stale_removed++;
	}
	xtc_fs_dir_close(d);
	return rc;
}

/* Remove the spool, which the run leaves with empty subdirectories. */
static void
teardown(void)
{
	static const char *const sub[] = { "tmp", "new", "cur" };
	char p[1100];
	int i;

	for (i = 0; i < 3; i++) {
		spool_path(p, sizeof p, sub[i], NULL);
		check(xtc_fs_rmdir(p) == XTC_OK, "the spool ends empty");
	}
	(void)xtc_fs_rmdir(g_spool);
	(void)xtc_fs_unlink(g_outside);
}

static int
run(void)
{
	xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;
	xtc_loop_t *loop;
	int rc;

	if ((rc = xtc_loop_create(&loop)) != XTC_OK)
		return rc;
	po.name = "consumer";
	rc = xtc_proc_spawn(loop, consumer, NULL, &po, NULL);
	po.name = "producer";
	if (rc == XTC_OK)
		rc = xtc_proc_spawn(loop, producer, NULL, &po, NULL);
	if (rc == XTC_OK)
		rc = xtc_loop_run(loop);
	xtc_loop_destroy(loop);
	return rc;
}

int
main(int argc, char **argv)
{
	int rc;

	if (argc > 1 && strcmp(argv[1], "-v") == 0) {
		verbose = 1;
	} else if (argc > 1) {
		printf("usage: %s [-v]\n"
		    "Runs a maildir-style spool in TMPDIR: recovers it, "
		    "delivers %d messages durably from one proc, consumes them "
		    "from another that watches the directory, and refuses a "
		    "planted symlink.  Exit 0 iff every check holds.\n",
		    argv[0], MESSAGES);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	g.in_order = 1;
	if ((rc = setup()) != XTC_OK || (rc = recover()) != XTC_OK ||
	    (rc = run()) != XTC_OK)
		fail(rc, "spool");

	printf("spool: tmp/, new/ and cur/ in a directory only its owner "
	    "can read\n");
	printf("recovery: removed %d leftover%s from tmp/\n",
	    g.stale_removed, g.stale_removed == 1 ? "" : "s");
	printf("producer: %d messages delivered, each synced and its name "
	    "made durable\n", g.delivered);
	printf("consumer: %d consumed %s, %d corrupt\n", g.consumed,
	    g.in_order ? "in order" : "OUT OF ORDER", g.corrupt);
	printf("consumer: refused %d entr%s that %s not a regular file\n",
	    g.refused, g.refused == 1 ? "y" : "ies",
	    g.refused == 1 ? "was" : "were");
	if (verbose)
		printf("  %d watch wakes\n", g.wakes);
	check(g.err == 0, "no call failed");
	check(g.stale_removed == 1, "recovery removed the partial delivery");
	check(g.delivered == MESSAGES && g.consumed == MESSAGES &&
	    g.in_order && g.corrupt == 0, "every message arrived, in order");
	check(g.refused == 1, "the planted symlink was refused");
	check(xtc_fs_exists(g_outside), "the symlink's target is untouched");
	teardown();
	if (failures != 0) {
		printf("FAIL: %d check(s) failed\n", failures);
		return 1;
	}
	printf("OK\n");
	return 0;
}
