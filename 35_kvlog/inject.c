/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/35_kvlog/inject.c -- drive the store into the states a crash
 * test cares about, on real I/O, with injection points.
 *
 * A storage engine has a window between writing a record and making it
 * durable.  A random test almost never stops inside it; an injection
 * point (XTC_INJECTION_POINT in kv_put, between the write and the
 * fsync) stops there every time:
 *
 *   1. The put is held at the point (xtc_inject_attach_wait) while a
 *      controller thread looks at the file: the record is already in it,
 *      and the put has not returned.  So a reader that trusted the file
 *      would see a put nobody acknowledged, which is why the replay
 *      treats the file's tail as "maybe" and a client must retry an
 *      unacknowledged put.  Then the controller releases it
 *      (xtc_inject_wakeup) and the put completes.
 *   2. The fsync is made to fail: kv_put asks xtc_inject_check
 *      whether a test attached "kvlog.put.fail_sync", and if so returns
 *      EIO as a failing disk would.  The put must report the error, the store
 *      must refuse further puts until it is reopened (a second fsync
 *      after a failed one proves nothing), and after the reopen every
 *      acknowledged put must be there.  The failed one may be too: its
 *      write reached the file, and only the fsync failed.
 *   3. A read of the open comes back wrong once ("kvlog.open.bad_read").
 *      The file is good, so no put may be lost.
 *
 * In production nothing is attached, and each point costs one atomic
 * load (xtc_inject_n_attached is 0).
 */

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>
#include <xtc_inject.h> /* experimental: named, not in <xtc.h> */

#include "kvlog.h"

static char path[512];
static int failures, sync_failures, bad_reads;
static int put_returned; /* xtc_atomic */

static void
check(int ok, const char *what)
{
	printf("%s: %s\n", ok ? "ok" : "FAILED", what);
	if (!ok)
		failures++;
}

/* The file's size, read the way an outside observer would. */
static int64_t
file_bytes(void)
{
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;

	return xtc_fs_stat(path, &st) == XTC_OK ? st.bytes : -1;
}

/* Case 1's controller: wait for the record to land, look, release. */
static void *
controller(void *arg)
{
	int i;

	(void)arg;
	for (i = 0; i < 2000 && file_bytes() < KV_REC; i++)
		(void)xtc_thrd_sleep_ns(1000 * 1000);
	check(file_bytes() == KV_REC &&
	        !xtc_atomic_load_i32(&put_returned, xtc_mo_acquire),
	    "held at the point: the record is in the file, the put has not "
	    "returned");
	(void)xtc_inject_wakeup("kvlog.put.before_sync");
	return NULL;
}

static void
count_sync_failure(const char *name, void *user)
{
	(void)name;
	(void)user;
	sync_failures++;
}

static void
count_bad_read(const char *name, void *user)
{
	(void)name;
	(void)user;
	bad_reads++;
}

static void
store_proc(void *arg)
{
	struct kv kv;
	uint64_t seq;
	int rc;

	(void)arg;
	if (kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	/* Case 1: the put waits at the point until the controller releases
	 * it.  The wait blocks this loop's thread, which is what a test
	 * wants: nothing else moves while the controller looks. */
	rc = kv_put(&kv, 1, 111);
	xtc_atomic_store_i32(&put_returned, 1, xtc_mo_release);
	check(rc == XTC_OK && kv.seq == 1, "released: the put completed");
	(void)xtc_inject_detach("kvlog.put.before_sync");

	/* Case 2: the fsync fails. */
	(void)xtc_inject_attach("kvlog.put.fail_sync", count_sync_failure,
	    NULL);
	check(xtc_inject_check("kvlog.put.fail_sync") == 1,
	    "the failure is attached");
	rc = kv_put(&kv, 2, 222);
	check(xtc_err_errno(rc) == EIO && sync_failures == 1 &&
	        kv_get(&kv, 2) == -1,
	    "a failed fsync fails the put, and the table does not take it");
	(void)xtc_inject_detach("kvlog.put.fail_sync");
	check(xtc_inject_n_attached() == 0, "nothing attached any more");
	check(kv_put(&kv, 3, 333) == XTC_E_STATE,
	    "after a failed fsync the store refuses puts until reopened");
	(void)kv_close(&kv);
	if (kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	rc = kv_put(&kv, 3, 333);
	check(rc == XTC_OK, "reopened, the next put succeeds");
	(void)kv_close(&kv);
	if (kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	/* The injected failure came after the write, so the record of key 2
	 * is in the file and the first reopen replayed it: an unacknowledged
	 * put MAY survive, and a client that did not get XTC_OK must not
	 * assume either way.  What must hold is that every acknowledged put
	 * is there, in order. */
	check(kv_get(&kv, 1) == 111 && kv_get(&kv, 3) == 333 &&
	        kv.seq == (kv_get(&kv, 2) == 222 ? 3 : 2),
	    "reopened: both acknowledged puts are there; the failed one may be");
	seq = kv.seq;
	(void)kv_close(&kv);

	/* Case 3: a read comes back wrong once, and the file is good. */
	(void)xtc_inject_attach("kvlog.open.bad_read", count_bad_read, NULL);
	rc = kv_open(&kv, path);
	(void)xtc_inject_detach("kvlog.open.bad_read");
	check(rc == XTC_OK && bad_reads > 0 && kv.seq == seq,
	    "a read that comes back wrong once loses no put");
	if (rc == XTC_OK)
		(void)kv_close(&kv);
}

int
main(int argc, char **argv)
{
	pthread_t ctl;
	xtc_loop_t *loop;
	int fd;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Stops the key-value log between a write and its fsync, "
		       "and fails an fsync, with injection points.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	if (xtc_fs_tmpdir(path, sizeof path) != XTC_OK ||
	    xtc_strlcat(path, "/kvlog.XXXXXX", sizeof path) >= sizeof path ||
	    xtc_fs_mkstemp(path, &fd) != XTC_OK || xtc_fs_close(fd) != XTC_OK)
		return 1;
	if (xtc_inject_attach_wait("kvlog.put.before_sync") != XTC_OK ||
	    pthread_create(&ctl, NULL, controller, NULL) != 0 ||
	    xtc_loop_create(&loop) != XTC_OK ||
	    xtc_proc_spawn(loop, store_proc, NULL, NULL, NULL) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK) {
		fprintf(stderr, "kvlog_inject: setup failed\n");
		return 1;
	}
	(void)pthread_join(ctl, NULL);
	xtc_loop_destroy(loop);
	(void)xtc_fs_unlink(path);
	printf("%s\n", failures == 0 ? "OK" : "FAIL");
	return failures == 0 ? 0 : 1;
}
