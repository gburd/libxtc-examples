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
