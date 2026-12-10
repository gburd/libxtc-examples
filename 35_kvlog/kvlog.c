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
#include <string.h>

#include <xtc.h>
#include <xtc_inject.h> /* experimental: named, not in <xtc.h> */
#include <xtc_sim.h>    /* experimental: XTC_SIM_BUGGIFY, XTC_DST_BUG */

#include "kvlog.h"

/* A planted bug for dst.c's bug-detection check: put acknowledges
 * without the fsync.  Built in only with -DXTC_DST_INJECT_BUG=1. */
#define KV_BUG_NOSYNC 1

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

int
kv_open(struct kv *kv, const char *path)
{
	unsigned char r[KV_REC];
	int rc;

	memset(kv, 0, sizeof *kv);
	rc = xtc_aio_open(path, XTC_FS_READ | XTC_FS_WRITE | XTC_FS_CREATE);
	if (rc < 0)
		return rc;
	kv->fd = rc;
	/* Replay: each record in order, until the end or the first one
	 * that does not check out (a write the crash cut short). */
	for (;;) {
		rc = xtc_aio_pread(kv->fd, r, KV_REC, kv->end);
		if (rc < 0)
			return rc;
		if (rc < KV_REC)
			break;
		if (rec_sum(r) != get64(r + 24) || get64(r) >= KV_KEYS ||
		    get64(r + 16) != kv->seq + 1) {
			kv->torn++;
			break;
		}
		kv->val[get64(r)] = get64(r + 8);
		kv->present[get64(r)] = 1;
		kv->seq = get64(r + 16);
		kv->end += KV_REC;
	}
	return XTC_OK;
}

int
kv_put(struct kv *kv, int key, uint64_t val)
{
	unsigned char r[KV_REC];
	int rc;

	put64(r, (uint64_t)key);
	put64(r + 8, val);
	put64(r + 16, kv->seq + 1);
	put64(r + 24, rec_sum(r));
	rc = xtc_aio_pwrite(kv->fd, r, KV_REC, kv->end);
	if (rc >= 0 && rc != KV_REC)
		rc = XTC_E_IO; /* a short write: the record is not whole */
	if (rc < 0)
		return rc;
	/* The window between the write and the fsync: a test can stop a
	 * put here (xtc_inject in main.c), and the simulator can make it
	 * longer (a buggify point that sleeps). */
	XTC_INJECTION_POINT("kvlog.put.before_sync");
	if (XTC_SIM_BUGGIFY("kvlog.put.slow_sync"))
		(void)xtc_proc_sleep(2 * 1000 * 1000);
	/* A test can make the fsync fail (xtc_inject in inject.c), the
	 * case a real disk reports with EIO. */
	if (xtc_inject_check("kvlog.put.fail_sync")) {
		xtc_inject_trigger("kvlog.put.fail_sync");
		return XTC_E_SYS(EIO);
	}
	if (!XTC_DST_BUG(KV_BUG_NOSYNC) && (rc = xtc_aio_fdatasync(kv->fd)) < 0)
		return rc;
	kv->end += KV_REC;
	kv->seq++;
	kv->val[key] = val;
	kv->present[key] = 1;
	return XTC_OK;
}

int64_t
kv_get(const struct kv *kv, int key)
{
	return kv->present[key] ? (int64_t)kv->val[key] : -1;
}

int
kv_close(struct kv *kv)
{
	return xtc_fs_close(kv->fd);
}
