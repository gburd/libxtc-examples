/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/35_kvlog/main.c -- the store on a real loop: put a few keys,
 * close, reopen, and check the replay rebuilt the same table.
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
