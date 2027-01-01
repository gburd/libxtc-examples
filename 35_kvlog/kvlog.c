/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/35_kvlog/kvlog.c -- the store.  Every file call is an
 * xtc_aio_* call made from a proc, so the same code runs on a real
 * loop (main.c) and under the simulator (dst.c), where the simulator
 * decides when each one completes and whether it fails.
 */

#include <errno.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>

#include "kvlog.h"

/* A planted bug for dst.c's bug-detection check: put acknowledges
 * without the fsync.  Built in only with -DXTC_DST_INJECT_BUG=1. */
#define KV_BUG_NOSYNC 1
/* Planted bug 2: open creates the log without fsyncing its directory,
 * so a crash can lose the file and every put in it. */
#define KV_BUG_NODIRSYNC 2
/* Planted bug 3: open leaves what follows a bad record in the file, and
 * the puts after it bring those records back. */
#define KV_BUG_NOCUT 3

/* Records kv_open reads per call when it replays the log: 4 KiB, which
 * sits on a proc's stack.  dst.c's build makes it 4 (see the Makefile),
 * so that every replay the simulator runs has to cross blocks. */
#ifndef KV_REPLAY_RECS
#define KV_REPLAY_RECS 128
#endif

/* FNV-1a over the record's first 24 bytes. */
static uint64_t
rec_sum(const unsigned char *r)
{
	uint64_t h = 1469598103934665603ULL;
	int i;

	for (i = 0; i < 24; i++)
		h = (h ^ r[i]) * 1099511628211ULL;
	return h;
}

static void
put64(unsigned char *p, uint64_t v)
{
	int i;

	for (i = 0; i < 8; i++)
		p[i] = (unsigned char)(v >> (8 * i));
}

static uint64_t
get64(const unsigned char *p)
{
	uint64_t v = 0;
	int i;

	for (i = 7; i >= 0; i--)
		v = (v << 8) | p[i];
	return v;
}

/* Make the name of the file at path durable: fsync its directory.
 * Until then a crash can undo the create, whatever the file holds. */
static int
sync_dir(const char *path)
{
	char dir[512];
	const char *slash = strrchr(path, '/');
	int fd, rc;

	if (slash == NULL)
		(void)xtc_strlcpy(dir, ".", sizeof dir);
	else if ((size_t)(slash - path) >= sizeof dir)
		return XTC_E_INVAL;
	else
		(void)snprintf(dir, sizeof dir, "%.*s", (int)(slash - path), path);
	if ((rc = xtc_aio_open_fd(dir, XTC_FS_READ, &fd)) != XTC_OK)
		return rc;
	rc = xtc_aio_fsync(fd);
	(void)xtc_fs_close(fd);
	return rc < 0 ? rc : XTC_OK;
}

/* Read or write all n bytes at off, re-issuing after a short transfer
 * (the kernel may return fewer bytes than asked without an error, and
 * the simulator does so on purpose).  Returns the bytes moved, fewer
 * only at the end of the file, or the failing call's code. */
static int
full_io(int fd, void *buf, int n, int64_t off, int write)
{
	size_t got = 0;
	int done = 0, rc;

	while (done < n) {
		rc = write ? xtc_aio_pwrite(fd, (char *)buf + done,
		                 (size_t)(n - done), off + done, &got) :
		             xtc_aio_pread(fd, (char *)buf + done,
		                 (size_t)(n - done), off + done, &got);
		if (rc != XTC_OK)
			return rc;
		if (got == 0)
			break; /* the end of the file (a write never moves 0) */
		done += (int)got;
	}
	return done;
}

/* The log ends at kv->end, at a record that does not check out.  Remove
 * the rest of the file, durably: the next put goes in the bad record's
 * place, and the records after it would then follow in sequence and be
 * replayed over it.  The truncate blocks the loop's thread, once, in an
 * open that found a bad record (libxtc has no xtc_aio_* call for it). */
static int
cut_log(struct kv *kv)
{
	int rc;

	kv->torn++;
	if (XTC_DST_BUG(KV_BUG_NOCUT))
		return XTC_OK;
	if ((rc = xtc_fs_ftruncate(kv->fd, kv->end)) != XTC_OK)
		return rc;
	return xtc_aio_fsync(kv->fd);
}

/* Replay the log: each record in order, until the end or the first one
 * that does not check out.  The log is read a block of records at a
 * time: a read per record would make the replay of a long log one trip
 * to the kernel for every 32 bytes. */
static int
replay(struct kv *kv)
{
	unsigned char blk[KV_REPLAY_RECS * KV_REC], *r;
	int rc;

	do {
		rc = full_io(kv->fd, blk, (int)sizeof blk, kv->end, 0);
		if (rc < 0)
			return rc;
		for (r = blk; r + KV_REC <= blk + rc; r += KV_REC) {
			if (rec_sum(r) != get64(r + 24) || get64(r) >= KV_KEYS ||
			    get64(r + 16) != kv->seq + 1)
				return cut_log(kv);
			kv->val[get64(r)] = get64(r + 8);
			kv->present[get64(r)] = 1;
			kv->seq = get64(r + 16);
			kv->end += KV_REC;
		}
	} while (rc == (int)sizeof blk);
	return XTC_OK;
}

int
kv_open(struct kv *kv, const char *path)
{
	int rc;

	memset(kv, 0, sizeof *kv);
	rc = xtc_aio_open_fd(path, XTC_FS_READ | XTC_FS_WRITE | XTC_FS_CREATE,
	    &kv->fd);
	if (rc != XTC_OK)
		return rc;
	if ((!XTC_DST_BUG(KV_BUG_NODIRSYNC) &&
	        (rc = sync_dir(path)) != XTC_OK) ||
	    (rc = replay(kv)) != XTC_OK)
		(void)xtc_fs_close(kv->fd);
	return rc;
}

int
kv_put(struct kv *kv, int key, uint64_t val)
{
	unsigned char r[KV_REC];
	int rc;

	if (key < 0 || key >= KV_KEYS)
		return XTC_E_INVAL;
	if (kv->failed)
		return XTC_E_STATE;
	put64(r, (uint64_t)key);
	put64(r + 8, val);
	put64(r + 16, kv->seq + 1);
	put64(r + 24, rec_sum(r));
	rc = full_io(kv->fd, r, KV_REC, kv->end, 1);
	if (rc >= 0 && rc != KV_REC)
		rc = XTC_E_IO;
	if (rc < 0) {
		kv->failed = 1;
		return rc;
	}
	/* The window between the write and the fsync: a test can stop a
	 * put here (xtc_inject in main.c), and the simulator can make it
	 * longer (a buggify point that sleeps). */
	XTC_INJECTION_POINT("kvlog.put.before_sync");
	if (XTC_SIM_BUGGIFY("kvlog.put.slow_sync"))
		(void)xtc_proc_sleep(2 * 1000 * 1000);
	/* Under the simulator, a fault point here sometimes yields inside
	 * the window, so a crash can land between the write and the fsync. */
	if (xtc_sim_fault_point("kvlog.put.window"))
		xtc_yield();
	/* A test can make the fsync fail (xtc_inject in inject.c), the
	 * case a real disk reports with EIO. */
	if (xtc_inject_has_attachment("kvlog.put.fail_sync")) {
		xtc_inject_trigger("kvlog.put.fail_sync");
		kv->failed = 1;
		return XTC_E_SYS(EIO);
	}
	if (!XTC_DST_BUG(KV_BUG_NOSYNC) && (rc = xtc_aio_fdatasync(kv->fd)) < 0) {
		/* After a failed fsync the kernel may have dropped the dirty
		 * pages, and a second fsync can succeed without writing them
		 * (PostgreSQL's "fsyncgate").  So do not retry: stop, and let
		 * the owner reopen, which replays what actually survived. */
		kv->failed = 1;
		return rc;
	}
	kv->end += KV_REC;
	kv->seq++;
	kv->val[key] = val;
	kv->present[key] = 1;
	return XTC_OK;
}

int64_t
kv_get(const struct kv *kv, int key)
{
	if (key < 0 || key >= KV_KEYS || !kv->present[key])
		return -1;
	return (int64_t)kv->val[key];
}

int
kv_close(struct kv *kv)
{
	return xtc_fs_close(kv->fd);
}
