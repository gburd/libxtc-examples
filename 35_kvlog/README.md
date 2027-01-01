# 35_kvlog -- a crash-safe key-value log, and how to test one

`kvlog.c` is a small storage engine: an append-only file of fixed-size
records (key, value, sequence number, checksum) and an in-memory table
of each key's latest value.  `kv_put` appends a record and fsyncs it
before it returns, so a put that returned `XTC_OK` survives a crash.
`kv_open` replays the file and stops at the first record whose checksum
or sequence number does not check out.  What it does then depends on what
follows:

- At most one record's bytes: a crash cut the last put short, and nobody
  saw it acknowledged.  The open ignores them, and the next put takes
  their place.
- More than that: no crash leaves such a file, since a put is synced
  before the next one starts.  The file is damaged, or it is no log.  The
  open fails with `XTC_E_IO` and leaves the file as it was, with the
  offset of the bad record in `kv->end`.

Going on past damage in the middle would do harm twice.  The
acknowledged puts behind it would be missing, and the next put would go
in the bad record's place, so the old records after it would follow in
sequence and be replayed over newer ones.  Before it decides, the open
reads the record a second time, because a read can come back wrong when
the file is good.  Damage to the last record looks like a put cut short,
and that put is lost; a log that must survive a bad sector needs a
second copy.

Every file call is an `xtc_aio_*` call from a proc, so the same engine
runs on a real loop (`main.c`) and under the deterministic simulator
(`dst.c`), which decides when each call completes and whether it fails.

```sh
make XTC_BUILD=../../build_unix test       # from this directory
```

`main.c` is the plain use: forty puts over sixteen keys, close, reopen,
and the table must come back from the file alone.  Then two inputs that
are not plain: a key out of range, refused with nothing written, and
files with damage in them, or that are no log at all.

## What it costs

A put is one small write and one `xtc_aio_fdatasync`, so the device's
flush sets its rate: about 390 puts a second, 2.6 ms each and 3.9 ms at
the 99th percentile, on SATA SSDs that complete about 1,150 flushes a
second.  A put costs more than one flush because an append moves the end
of the file, which the file system has to commit as well; the same puts
into a file that was written and synced beforehand ran at 1,100 a
second.  With the fsync left out (planted bug 1) the same code does more
than 600,000 puts a second.  That gap is the case for group commit,
which `07_kaka` shows: one fdatasync shared by every append that is
waiting.  `kv_get` is a table lookup, 2 ns.

`kv_open` reads the log 128 records at a time and replays 13.4 million
records a second: 0.30 s for a log of 4 million records (128 MB), 0.31 s
when none of it is in the page cache, and 1.2 s for 16 million.  Read a
record per call and the same replays take 4.9 s and 19.4 s, all of it
CPU time spent entering the kernel.  (Measured with a small driver
around `kvlog.c`, on XFS, a 2-socket 112-core x86-64 Linux host, turbo
off, 2026-12.)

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
- `kv_put` asks `xtc_inject_has_attachment("kvlog.put.fail_sync")` and, when a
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
- A callback on `kvlog.open.bad_read` spoils a byte of what the open
  reads, once.  The open must read again and lose no put.
- `xtc_inject_detach` removes each attachment, and
  `xtc_inject_attached_count` is 0 at the end.  With nothing attached a
  point costs one atomic load, so the points stay in the shipped engine.

## Crashing it on purpose: dst.c

`dst.c` is the template for testing an engine the way libxtc tests
itself.  Each seed is one run of two writer procs on two loops, under
`xtc_sim_exec_run`: the simulator runs both loops on one thread in a
seeded order, against a virtual clock, and delays every file
completion by a seeded latency (`xtc_sim_io_faults_enable`).  A nemesis
proc stops the run at a seeded virtual time (`xtc_exec_stop`): that is
the crash.  The seed also picks which fault classes are on, swarm
style, so some seeds see one alone and others all at once: failing
fsyncs and opens (EIO), some of them taking effect before they fail
(`xtc_sim_io_ns_eio_applied_enable`), torn writes
(`xtc_sim_io_corrupt_enable`), a full disk (`xtc_sim_io_enospc_enable`),
reads that return an older version of the bytes
(`xtc_sim_io_stale_enable`), the engine's own `XTC_SIM_BUGGIFY` slow
path (`xtc_sim_buggify_enable`), the fault point
`xtc_sim_fault_point("kvlog.put.window")` yielding inside a put's
write-to-fsync window (`xtc_sim_fault_points_enable`), and reordered
completions (`xtc_sim_swizzle_enable`).  The mix is drawn from the
simulator's own streams: `xtc_sim_activate` seeds them without running
anything, and `xtc_sim_deactivate` ends that.  The writers draw their
keys with `xtc_sim_rand`, the application's stream, so adding a draw
never moves the schedule, and now and then (`xtc_sim_fault`, a fresh
draw per put) close and reopen their log mid-run: that replay must
return every put so far.

The simulator also rereads short: a read or write may move fewer bytes
than asked without an error, as the kernel may.  The first version of
`kv_open` took a short read as the end of the log and dropped every
record after it; the DST sweep found that at seed 12, and `full_io` now
re-issues the rest.

`kv_open` replays the log a block of records at a time
(`KV_REPLAY_RECS`, 128 in the store).  A writer here makes at most 64
puts, so with that block no replay under the simulator would read a
second one; the Makefile builds the harness's copy of the store with a
block of 4, and every replay then crosses blocks under the faults.

After the run, `xtc_sim_io_ns_crash` applies the power cut: with the
write-back model (`xtc_sim_io_wb_enable`) each file keeps only what its
last fsync covered, and with the namespace model (`xtc_sim_io_ns_enable`)
a create is undone unless its directory was fsynced since.  On some
seeds the sector model (`xtc_sim_io_sector_crash_enable`) replaces the
prefix: each 512-byte sector written since the last fsync survives on
its own coin, as a device that reorders writes leaves it, and
`xtc_sim_io_sector_reverted` counts what it put back.  A second
simulated run reopens each log.  The check: the recovered table is
exactly the table of the first N puts the writer attempted, and N
covers every put it saw acknowledged.  N can exceed the acknowledged
count by one, a put whose fsync finished just before the crash and
whose reply had not yet reached the writer.  On seeds with torn writes
the disk lies (it reports a full write and persists a prefix), so those
seeds check only that nothing wrong comes back: the store refuses a log
with a torn record in the middle, and what it read before that must be
right.  A writer whose mid-run reopen finds the last record torn goes on
from there, and the puts it lost must stay lost.  Recovery opens each log
twice, and both opens must find the same puts.

Each run must end clean: `xtc_sim_check` holds, and in count mode
(`xtc_sim_strict(0)`) `xtc_sim_nondeterminism_count` is 0, so nothing
the run did read the real clock or the environment.  Each writer
compares the simulator's fsync frontier for its fd
(`xtc_sim_io_durable_end`) with the bytes it acknowledged, once a put
has been acknowledged on that descriptor: a log reopened mid-run has a
new descriptor, through which nothing has been synced until then.
Every seed runs twice, and the two runs must agree on what was
acknowledged and what was recovered.  A failing seed prints the command
that replays it, and a seed that failed once is kept: `make test`
replays the seeds the Makefile lists as `PINNED`, the reproducers of a
defect found in this harness, so that its fix cannot be undone
unnoticed.  A seed fixes the store's exact sequence of reads and
writes, so a pin holds only until that sequence changes; the Makefile
says what to do then.  After the sweep the harness prints what the
fault classes did (window yields counted by
`xtc_sim_fault_point_fire_count`, the store's one point by
`xtc_sim_fault_point_reached_count`, buggify sites on by
`xtc_sim_buggify_active_count`, sectors reverted, mid-run reopens) and
fails if one never fired: a sweep that never reached a fault tested
less than it claims.

Three planted bugs prove the harness finds what it is for, the AGENTS.md
"bug-detection latency" yardstick.  `XTC_DST_BUG(1)` acknowledges a put
without its fsync; `XTC_DST_BUG(2)` creates the log without fsyncing its
directory; `XTC_DST_BUG(3)` accepts a log with a bad record in the
middle.  `make check-plant` builds each with `-DXTC_DST_INJECT_BUG=n` and
requires a failing seed.  The first two fail at seed 1 and the third at 8:
it takes a torn write, more puts after it, and a reopen.

```sh
make XTC_BUILD=../../build_unix XTC_SIM_BUILD=../../build_sim test
make XTC_SIM_BUILD=../../build_sim check-plant
make XTC_SIM_BUILD=../../build_sim sweep SEEDS=20000
```

Each simulated fsync is a real fsync of the temporary directory, about
0.2 s a seed on a laptop disk, so `make test` runs 40 seeds and the long
sweep is `make sweep`.
