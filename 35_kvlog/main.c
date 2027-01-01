/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/35_kvlog/main.c -- the store on a real loop: put a few keys,
 * close, reopen, and check the replay rebuilt the same table.  Then a
 * key out of range, and files that no crash leaves: a log with a damaged
 * record in the middle, and one that is no log.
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

/* Write n bytes at off of the file, and open the log: kv_open's code, or
 * XTC_E_INVAL if the file changed its size or could not be written. */
static int
open_with(const void *buf, size_t n, int64_t off)
{
	struct kv kv;
	xtc_fs_stat_t was = XTC_FS_STAT_INIT, now = XTC_FS_STAT_INIT;
	size_t done;
	int fd, rc;

	if (xtc_fs_open(path, XTC_FS_WRITE | XTC_FS_CREATE, &fd) != XTC_OK ||
	    xtc_fs_pwrite(fd, buf, n, off, &done) != XTC_OK ||
	    xtc_fs_close(fd) != XTC_OK || xtc_fs_stat(path, &was) != XTC_OK)
		return XTC_E_INVAL;
	if ((rc = kv_open(&kv, path)) == XTC_OK)
		(void)kv_close(&kv);
	if (xtc_fs_stat(path, &now) != XTC_OK || now.bytes != was.bytes)
		return XTC_E_INVAL;
	return rc;
}

/* Start again with an empty log of 5 puts, keys 1 to 5. */
static int
five_puts(struct kv *kv)
{
	int i;

	if (xtc_fs_unlink(path) != XTC_OK || kv_open(kv, path) != XTC_OK)
		return -1;
	for (i = 1; i <= 5; i++)
		if (kv_put(kv, i, 100 + (uint64_t)i) != XTC_OK)
			return -1;
	return 0;
}

/* A key out of range is refused before it reaches the file.  A log that is
 * damaged in the middle, and a file that is no log, are refused and left as
 * they were.  A last record that is cut short is ignored. */
static void
bad_input(void *arg)
{
	static const char text[] = "this file is a letter, and not a log at all\n";
	struct kv kv;
	unsigned char bad = 0xff;
	int lo, hi, rc;

	(void)arg;
	if (five_puts(&kv) != 0) {
		failures++;
		return;
	}
	lo = kv_put(&kv, -1, 1);
	hi = kv_put(&kv, KV_KEYS, 1);
	printf("put of key -1 and of key %d: %s, %s; sequence %llu\n", KV_KEYS,
	    xtc_strerror(lo), xtc_strerror(hi), (unsigned long long)kv.seq);
	if (lo != XTC_E_INVAL || hi != XTC_E_INVAL || kv.seq != 5 ||
	    kv_get(&kv, KV_KEYS) != -1)
		failures++;
	(void)kv_close(&kv);

	rc = open_with(&bad, 1, KV_REC + 9);
	printf("record 2 of 5 damaged: open: %s\n", xtc_strerror(rc));
	if (rc != XTC_E_IO)
		failures++;

	/* One good record behind the bad one is enough. */
	if (five_puts(&kv) != 0 || kv_close(&kv) != XTC_OK)
		failures++;
	rc = open_with(&bad, 1, 3 * KV_REC + 9);
	printf("record 4 of 5 damaged: open: %s\n", xtc_strerror(rc));
	if (rc != XTC_E_IO)
		failures++;

	/* The last record alone: it reads as cut short, whatever spoiled it. */
	if (five_puts(&kv) != 0 || kv_close(&kv) != XTC_OK ||
	    open_with(&bad, 1, 4 * KV_REC + 9) != XTC_OK ||
	    kv_open(&kv, path) != XTC_OK || kv.seq != 4 || !kv.torn ||
	    kv_put(&kv, 5, 777) != XTC_OK || kv_close(&kv) != XTC_OK ||
	    kv_open(&kv, path) != XTC_OK) {
		failures++;
		return;
	}
	printf("record 5 of 5 damaged, then put of key 5 = 777, reopened: "
	       "sequence %llu, key 5 = %lld\n",
	    (unsigned long long)kv.seq, (long long)kv_get(&kv, 5));
	if (kv.seq != 5 || kv_get(&kv, 5) != 777)
		failures++;
	(void)kv_close(&kv);

	if (xtc_fs_unlink(path) != XTC_OK)
		failures++;
	lo = open_with(text, 6, 0);
	hi = open_with(text, sizeof text - 1, 0);
	printf("a file of 6 bytes and one of %d that are no log: open: %s, %s\n",
	    (int)sizeof text - 1, xtc_strerror(lo), xtc_strerror(hi));
	if (lo != XTC_E_IO || hi != XTC_E_IO)
		failures++;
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
