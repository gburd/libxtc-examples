/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/test_wal_dirsync.c
 *	A failed directory fsync (wal_sync_dir) is a failed log write
 *	wherever a commit depends on the name it makes durable.  fsync is
 *	interposed: while g_arm is set, an fsync of a directory fails with
 *	EIO; a file syncs for real.
 *	  roll  the roll's own create (no segment made ahead): the commit
 *	        that needs the new segment fails, the log fail-stops with a
 *	        WARN naming the directory, and a crash that loses every
 *	        name made after the fault (they are removed) still has
 *	        every acknowledged commit;
 *	  pre   the segment made ahead of a roll (wal_pre_create, run here
 *	        through wal_bg_request) is dropped when its fsync fails:
 *	        the file is gone, the log is not failed and takes commits,
 *	        and the next roll creates the segment and fsyncs the
 *	        directory itself;
 *	  open  a new log whose directory's name cannot be made durable,
 *	        and an append open of an existing one, fail (XTC_E_IO);
 *	  one   the one-file log's compaction (wal_checkpoint) fails and
 *	        fail-stops when the fsync after its rename fails.
 *	Before the fix every one of these returned XTC_OK, and the roll
 *	case lost the commits acknowledged after the fault.
 *	#includes wal.c for the segment step's state (pre_st).
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* RTLD_NEXT */
#endif
#include <dlfcn.h>
#include "wal.c"

#include "xtc.h"
#include "t_tmp.h"

#define SEG  (16u << 10)    /* about 70 frames of BODY bytes */
#define BODY 200

static char g_dir[256];
static int  g_arm;          /* 1: an fsync of a directory fails (EIO) */
static int  g_dirsyncs;     /* directory fsyncs, failed ones included */
static char g_warn[1024];   /* the last WARN line logged */

int
fsync(int fd)
{
	static int (*real)(int);
	struct stat sb;
	void *sym;

	if (real == NULL) {
		sym = dlsym(RTLD_NEXT, "fsync");
		memcpy(&real, &sym, sizeof real);
	}
	if (fstat(fd, &sb) == 0 && S_ISDIR(sb.st_mode)) {
		g_dirsyncs++;
		if (g_arm) {
			errno = EIO;
			return -1;
		}
	}
	return real(fd);
}

static int
warn_sink(void *user, xtc_log_level_t lvl, const char *buf, size_t len)
{
	(void)user;
	if (lvl == XTC_LOG_WARN)
		snprintf(g_warn, sizeof g_warn, "%.*s", (int)len, buf);
	return 0;
}

/* Case `name`'s segment directory, <g_dir>/<name>-wal (t_store_rm's
 * layout, so the cleanup is the house helper's). */
static void
case_dir(const char *name, char *out, size_t cap)
{
	snprintf(out, cap, "%s/%s-wal", g_dir, name);
}

static int
commit(wal_t *w)
{
	char body[BODY];
	uint64_t lsn, wa;

	memset(body, 'q', sizeof body);
	return wal_commit_wa(w, body, sizeof body, &lsn, &wa);
}

static int
count_cb(uint64_t lsn, uint64_t wa, const void *rec, uint32_t len, void *u)
{
	(void)lsn;
	(void)wa;
	(void)rec;
	(void)len;
	(*(int *)u)++;
	return 0;
}

static void
seg_opts(wal_opts_t *wo, const char *dir)
{
	memset(wo, 0, sizeof *wo);
	wo->path = dir;
	wo->append = 1;
	wo->segment_bytes = SEG;
}

static void
t_roll(void)
{
	wal_opts_t wo;
	wal_t *w = NULL;
	char d[300], p[1200];
	uint32_t lo = 0, cur = 0, k;
	int i, rc = XTC_OK, acked = 0, n = 0;

	case_dir("roll", d, sizeof d);
	seg_opts(&wo, d);
	CK(wal_open(&wo, &w) == XTC_OK);
	if (w == NULL)
		return;
	for (i = 0; i < 40; i++)
		if (commit(w) == XTC_OK)
			acked++;
	wal_seg_range(w, &lo, &cur);
	CK(acked == 40 && cur == 1);      /* no roll yet: none made ahead */
	g_arm = 1;
	for (i = 0; i < 400 && (rc = commit(w)) == XTC_OK; i++)
		acked++;
	g_arm = 0;
	CK(rc == XTC_E_IO);
	CK(wal_failed(w) == 1);
	CK(commit(w) == XTC_E_IO);        /* fail-stopped */
	(void)xtc_log_drain(xtc_log_default());
	CK(strstr(g_warn, d) != NULL);
	wal_close(w);
	/* The crash: every name made while the fault was armed is lost. */
	for (k = cur + 1; k <= cur + 16; k++) {
		wal_seg_path(d, k, p, sizeof p);
		(void)unlink(p);
	}
	CK(wal_scan_segs(d, 0, count_cb, &n) == XTC_OK);
	CK(n == acked);
	printf("  roll: %d acknowledged, the next commit failed, %d after "
	    "the crash\n", acked, n);
}

static void
t_pre(void)
{
	wal_opts_t wo;
	wal_t *w = NULL;
	char d[300], p[1200];
	uint32_t lo = 0, cur = 1;
	int i, before = 0;

	case_dir("pre", d, sizeof d);
	seg_opts(&wo, d);
	CK(wal_open(&wo, &w) == XTC_OK);
	if (w == NULL)
		return;
	CK(commit(w) == XTC_OK);
	g_arm = 1;
	wal_bg_request(w, 1);             /* runs wal_bg_job inline */
	CK(xtc_atomic_load_i32(&w->pre_st, xtc_mo_acquire) == WAL_PRE_NONE);
	wal_seg_path(d, 2, p, sizeof p);
	CK(access(p, F_OK) != 0);
	CK(commit(w) == XTC_OK);
	CK(wal_failed(w) == 0);
	g_arm = 0;
	/* The commit that rolls makes segment 2 and fsyncs the directory,
	 * then makes segment 3 ahead and fsyncs it again: two. */
	for (i = 0; i < 400 && cur == 1; i++) {
		before = g_dirsyncs;
		CK(commit(w) == XTC_OK);
		wal_seg_range(w, &lo, &cur);
	}
	CK(cur == 2);
	CK(g_dirsyncs - before == 2);
	CK(xtc_atomic_load_i32(&w->pre_st, xtc_mo_acquire) == WAL_PRE_READY);
	CK(wal_failed(w) == 0);
	wal_close(w);
	printf("  pre: a made-ahead segment whose name failed was dropped; "
	    "the roll synced its own\n");
}

static void
t_open(void)
{
	wal_opts_t wo;
	wal_t *w = NULL;
	char d[300];
	int rc;

	case_dir("open", d, sizeof d);
	seg_opts(&wo, d);
	g_arm = 1;
	rc = wal_open(&wo, &w);           /* a new directory */
	g_arm = 0;
	CK(rc == XTC_E_IO);
	if (rc == XTC_OK)
		wal_close(w);
	CK(wal_open(&wo, &w) == XTC_OK);
	if (w == NULL)
		return;
	CK(commit(w) == XTC_OK);
	wal_close(w);
	g_arm = 1;
	rc = wal_open(&wo, &w);           /* append to the existing log */
	g_arm = 0;
	CK(rc == XTC_E_IO);
	if (rc == XTC_OK)
		wal_close(w);
	printf("  open: refused twice (new directory, existing log)\n");
}

static int
dump_one(wal_emit_fn emit, void *emit_ctx, void *user)
{
	(void)user;
	emit(emit_ctx, "ckpt", 4);
	return XTC_OK;
}

static void
t_one(void)
{
	wal_opts_t wo;
	wal_t *w = NULL;
	char p[300];
	int rc;

	snprintf(p, sizeof p, "%s/one.log", g_dir);
	memset(&wo, 0, sizeof wo);
	wo.path = p;
	CK(wal_open(&wo, &w) == XTC_OK);
	if (w == NULL)
		return;
	CK(commit(w) == XTC_OK);
	g_arm = 1;
	rc = wal_checkpoint(w, p, dump_one, NULL);
	g_arm = 0;
	CK(rc == XTC_E_IO);
	CK(wal_failed(w) == 1);
	CK(commit(w) != XTC_OK);
	wal_close(w);
	(void)unlink(p);
	printf("  one: the compaction failed and the log fail-stopped\n");
}

int
main(void)
{
	xtc_log_opts_t lo = XTC_LOG_OPTS_INIT;
	xtc_log_t *log = NULL;
	char p[300];

	lo.floor = XTC_LOG_WARN;
	lo.record_max = (int)sizeof g_warn;
	lo.sink = warn_sink;
	CK(xtc_log_create(&lo, &log) == XTC_OK);
	CK(xtc_log_set_default(log) == XTC_OK);
	t_tmpl(g_dir, sizeof g_dir, "waldirsync");
	if (mkdtemp(g_dir) == NULL) {
		perror("mkdtemp");
		return 1;
	}
	t_roll();
	t_pre();
	t_open();
	t_one();
	snprintf(p, sizeof p, "%s/roll", g_dir);
	t_store_rm(p);
	snprintf(p, sizeof p, "%s/pre", g_dir);
	t_store_rm(p);
	snprintf(p, sizeof p, "%s/open", g_dir);
	t_store_rm(p);
	(void)rmdir(g_dir);
	(void)xtc_log_set_default(NULL);
	xtc_log_destroy(log);
	if (!g_fail)
		printf("ok test_wal_dirsync\n");
	return g_fail;
}
