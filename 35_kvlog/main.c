/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/35_kvlog/main.c -- the store on a real loop: put a few keys,
 * close, reopen, and check the replay rebuilt the same table.  Then a
 * key out of range, and a log with a damaged record in the middle.
 *
 * The store is in kvlog.c; this program is its plain use.  inject.c
 * stops it between the write and the fsync, and dst.c runs it under
 * the simulator with crashes and disk faults.
 */

#include <stdio.h>
#include <string.h>

#include <xtc.h>

#include "kvlog.h"

static char path[512];
static int failures;

static void
writer(void *arg)
{
	struct kv kv;
	int i;

	(void)arg;
	if (kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	for (i = 0; i < 40; i++)
		if (kv_put(&kv, i % KV_KEYS, 1000 + (uint64_t)i) != XTC_OK)
			failures++;
	printf("wrote 40 puts over %d keys, sequence %llu\n", KV_KEYS,
	    (unsigned long long)kv.seq);
	(void)kv_close(&kv);
	/* Reopen: the table comes back from the file alone. */
	if (kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	printf("reopened: sequence %llu, key 3 = %lld, key 15 = %lld, %d torn\n",
	    (unsigned long long)kv.seq, (long long)kv_get(&kv, 3),
	    (long long)kv_get(&kv, 15), kv.torn);
	if (kv.seq != 40 || kv_get(&kv, 3) != 1035 || kv_get(&kv, 15) != 1031)
		failures++;
	(void)kv_close(&kv);
}

/* A key out of range is refused before it reaches the file, and a log
 * damaged in the middle does not bring back what followed the damage. */
static void
bad_input(void *arg)
{
	struct kv kv;
	unsigned char bad = 0xff;
	size_t n;
	int i, fd, lo, hi;

	(void)arg;
	if (xtc_fs_unlink(path) != XTC_OK || kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	lo = kv_put(&kv, -1, 1);
	hi = kv_put(&kv, KV_KEYS, 1);
	printf("put of key -1 and of key %d: %s, %s; sequence %llu\n", KV_KEYS,
	    xtc_strerror(lo), xtc_strerror(hi), (unsigned long long)kv.seq);
	if (lo != XTC_E_INVAL || hi != XTC_E_INVAL || kv_get(&kv, KV_KEYS) != -1)
		failures++;
	for (i = 1; i <= 5; i++)
		if (kv_put(&kv, i, 100 + (uint64_t)i) != XTC_OK)
			failures++;
	(void)kv_close(&kv);
	/* One byte of record 2 goes bad. */
	if (xtc_fs_open(path, XTC_FS_WRITE, &fd) != XTC_OK ||
	    xtc_fs_pwrite(fd, &bad, 1, KV_REC + 9, &n) != XTC_OK ||
	    xtc_fs_close(fd) != XTC_OK || kv_open(&kv, path) != XTC_OK ||
	    kv_put(&kv, 3, 777) != XTC_OK || kv_close(&kv) != XTC_OK ||
	    kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	printf("record 2 of 5 damaged, then put of key 3 = 777, reopened: "
	       "sequence %llu, key 3 = %lld\n",
	    (unsigned long long)kv.seq, (long long)kv_get(&kv, 3));
	if (kv.seq != 2 || kv_get(&kv, 3) != 777)
		failures++;
	(void)kv_close(&kv);
}

int
main(int argc, char **argv)
{
	xtc_loop_t *loop;
	int fd;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Writes a key-value log, reopens it, and checks the "
		       "replay.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	if (xtc_fs_tmpdir(path, sizeof path) != XTC_OK ||
	    xtc_strlcat(path, "/kvlog.XXXXXX", sizeof path) >= sizeof path ||
	    xtc_fs_mkstemp(path, &fd) != XTC_OK || xtc_fs_close(fd) != XTC_OK ||
	    xtc_loop_create(&loop) != XTC_OK ||
	    xtc_proc_spawn(loop, writer, NULL, NULL, NULL) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK ||
	    xtc_proc_spawn(loop, bad_input, NULL, NULL, NULL) != XTC_OK ||
	    xtc_loop_run(loop) != XTC_OK) {
		fprintf(stderr, "kvlog: setup failed\n");
		return 1;
	}
	xtc_loop_destroy(loop);
	(void)xtc_fs_unlink(path);
	if (failures != 0) {
		printf("FAIL\n");
		return 1;
	}
	printf("OK\n");
	return 0;
}
