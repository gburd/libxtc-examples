# 35_kvlog -- a crash-safe key-value log, and how to test one

`kvlog.c` is a small storage engine: an append-only file of fixed-size
records (key, value, sequence number, checksum) and an in-memory table
of each key's latest value.  `kv_put` appends a record and fsyncs it
before it returns, so a put that returned `XTC_OK` survives a crash.
`kv_open` replays the file and stops at the first record whose checksum
or sequence number does not check out: that is where a crash cut a
write short, and nothing after it was acknowledged.

Every file call is an `xtc_aio_*` call from a proc, so the same engine
runs on a real loop (`main.c`) and under the deterministic simulator
(`dst.c`), which decides when each call completes and whether it fails.

```sh
make XTC_BUILD=../../build_unix test       # from this directory
```

`main.c` is the plain use: forty puts over sixteen keys, close, reopen,
and the table must come back from the file alone.

## Stopping it where it matters: inject.c

The dangerous moment in `kv_put` is the window between writing the
record and fsyncing it.  A random test almost never stops there;
an injection point does, every time.  `kv_put` has
`XTC_INJECTION_POINT("kvlog.put.before_sync")` in that window.

- `xtc_inject_attach_wait` makes the point block until
  `xtc_inject_wakeup`.  A controller thread waits for the record to
  appear in the file, checks that the put has not returned, and
  releases it.  So the file can hold a put nobody acknowledged, which is
  why a client must retry a put that did not return and why the replay
  owes nothing to a record past the last acknowledged one.
- `kv_put` asks `xtc_inject_check("kvlog.put.fail_sync")` and, when a
  test attached a callback there (`xtc_inject_attach`), triggers it
  (`xtc_inject_trigger`) and fails the put with `XTC_E_SYS(EIO)` as a
  failing disk would.  The test checks the put reports EIO
  (`xtc_err_errno`), the table does not take the value, and the store
  refuses further puts until it is reopened: after a failed fsync the
  kernel may have dropped the dirty pages, so a retried fsync can
  succeed without writing them (PostgreSQL's "fsyncgate").  The reopen
  replays what actually survived: both acknowledged puts, and possibly
  the failed one, whose write reached the file before the fsync failed.
  A client that did not get `XTC_OK` must not assume either way.
- `xtc_inject_detach` removes each attachment, and
  `xtc_inject_n_attached` is 0 at the end.  With nothing attached a
  point costs one atomic load, so the points stay in the shipped engine.
