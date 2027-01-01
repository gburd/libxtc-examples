/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/35_kvlog/kvlog.h -- a crash-safe key-value log: the store
 * that main.c runs on real I/O and dst.c runs on the simulator.
 */

#ifndef KVLOG_H
#define KVLOG_H

#include <stddef.h>
#include <stdint.h>

#define KV_KEYS 16      /* keys are 0 .. KV_KEYS-1 */
#define KV_REC 32       /* bytes per record on disk */

/* The store: an append-only file of fixed-size records, each a key, a
 * value, a sequence number, and a checksum, and an in-memory table of
 * the latest value of each key.  kv_put appends and fsyncs before it
 * returns, so a put that returned XTC_OK survives a crash. */
struct kv {
	int fd;
	int64_t end;            /* bytes of records written */
	uint64_t seq;           /* the last sequence number */
	uint64_t val[KV_KEYS];  /* the latest value of each key */
	int present[KV_KEYS];
	int torn;               /* 1 if the last open cut the log short */
	int failed;             /* a write or fsync failed: reopen */
};

/* Open (or create) the log at path and replay it.  The first record that
 * does not check out ends the log, and the open removes it and what
 * follows it from the file.  After a crash that is the last record, a
 * put nobody saw acknowledged.  Damage to the file can be anywhere, and
 * then the puts after it are lost too, acknowledged or not.  Returns
 * XTC_OK or the failing call's code. */
int kv_open(struct kv *kv, const char *path);
/* Append key = val and make it durable.  Returns XTC_OK, XTC_E_INVAL for
 * a key out of range (nothing is written), or the failing
 * call's code, in which case the put may or may not survive a crash and
 * the store refuses every later put (XTC_E_STATE) until it is closed and
 * opened again. */
int kv_put(struct kv *kv, int key, uint64_t val);
/* The latest value of key, or -1 if it has none. */
int64_t kv_get(const struct kv *kv, int key);
int kv_close(struct kv *kv);

#endif /* KVLOG_H */
