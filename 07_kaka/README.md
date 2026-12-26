# kaka: a Kafka-shaped log broker on libxtc

`kaka` is the seventh worked example.  It is a single-broker,
partitioned, append-only log service with producer and consumer
clients, modelled on Apache Kafka's data path.  Its purpose is to
exercise the parts of libxtc that the earlier examples do not:
sustained backpressure, per-partition ordering, segmented on-disk
logs, and consumer-group offset tracking.

This document is the design.  It was written as a phased build plan;
the Status section at the end says what was built and how it is
tested.

## What kaka is and is not

kaka implements the Kafka *concepts* on libxtc primitives.  It does
not implement the Kafka wire protocol, ZooKeeper/KRaft consensus, or
multi-broker replication.  The intent is to demonstrate libxtc on a
realistic streaming workload, not to be a drop-in Kafka.

In scope:

  * Topics partitioned into ordered, append-only logs.
  * Producers that publish records to a (topic, partition) with
    acknowledgement.
  * Consumers that read from an offset and commit progress.
  * Consumer groups with at-least-once delivery and per-partition
    assignment.
  * Segmented log storage with offset indexing, reusing the Bitcask
    record/CRC discipline from the rexis example.
  * Bounded memory under a producer flood -- records in closed (rolled)
    segments are evicted from RAM and cold reads go to the segment
    files through an offset index, so the records a partition holds in
    RAM stay bounded (~2 segments) no matter how many messages are
    appended.  (The index itself grows with the log kept on disk: see
    Memory footprint.)  Combined with one request in flight per
    connection (TCP holds back the rest), this is the property that is
    the real test of an actor runtime.

Out of scope (documented, not built):

  * Replication, ISR, leader election.
  * Exactly-once semantics / transactions.
  * Log compaction by key, and time-based retention (only size-based
    retention, `--retention-bytes`, is implemented; off by default).
  * The Kafka binary protocol; kaka uses a small framed protocol of
    its own, the way sqlxtc uses Quack rather than the PostgreSQL
    wire protocol.

## Concept-to-primitive map

This is the heart of the example: every Kafka concept is one libxtc
primitive, chosen deliberately.

| Kafka concept            | libxtc primitive                     | Why |
|--------------------------|--------------------------------------|-----|
| Broker process           | `xtc_app` + `xtc_supervisor`         | The listener is supervised; partition procs are plain procs, and a partition whose storage fails stays up answering STORAGE errors rather than being restarted |
| Partition log            | one `xtc_proc` per partition         | Per-partition serialization falls out of the single-consumer mailbox: all writes to a partition are messages to its proc, so ordering is automatic and lock-free |
| Producer connection      | one `xtc_proc` per TCP connection    | Same per-connection model as rexis/sqlxtc; uses `xtc_proc_wait_fd` for idle-CPU-free I/O |
| Consumer connection      | one `xtc_proc` per TCP connection    | As above |
| Record append            | `xtc_send` to the partition proc     | The mailbox cap is the partition's in-flight write bound |
| Backpressure             | one request in flight per connection; TCP holds the rest (`xtc_credit` shown in a self-test) | The mailbox cap alone drops on overflow; a connection waits for each reply before reading the next frame, so producers throttle instead |
| Segmented log + index    | Bitcask-style records (from rexis)   | Reuses the CRC-framed append log; segments roll at a size threshold |
| Offset / high-water mark | partition proc state                 | The partition proc is the sole writer and reader; FETCH asks it |
| Consumer group state     | (not built)                          | Partition assignment / rebalancing is not implemented; consumers pick their partitions |
| Offset commit store      | coordinator proc + segmented log     | COMMIT / OFFSETS requests; each commit is fdatasync'ed before its ack (commits queued together share the sync) and replayed on restart |
| FETCH reply on the wire  | `xtc_net_send_zc` from 1 MiB, a copying send below | The network card reads the records frame itself; below 1 MiB a zero-copy send costs as much CPU as a copy and runs slower (measured in xtc_net(3)) |
| Per-topic metrics        | `xtc_stats` counters + histograms    | Produce/consume rates, append latency p50/p99 |
| Resource budget          | `xtc_res`                            | `--max-memory` caps record bytes held in RAM; `--max-clients` caps connections |

The single most important line in that table is the partition log:
because a partition is an `xtc_proc` and all appends are messages to
it, **partition ordering and single-writer correctness are free** --
there is no per-partition lock on the write path, only the mailbox.
This is the BEAM insight applied to a Kafka partition.

## Backpressure: the part the mailbox cap does not solve

The review noted that libxtc's bounded mailbox drops messages with
`XTC_E_AGAIN` when full; it does not throttle the sender.  For a log
broker, dropping a produced record is data loss.  kaka therefore
bounds what it accepts instead of dropping:

  1. A connection proc handles one request at a time: it reads a
     frame, sends it to the partition, and waits for the reply before
     it reads the next frame.  Each connection therefore has at most
     one request in flight, and frames it has not reached stay in its
     receive buffer or the socket.
  2. While it waits, it does not read from the socket, so a producer
     that sends faster than the partition acks is slowed by TCP flow
     control.  Between requests it parks on the socket with
     `xtc_proc_wait_fd` instead of spinning.
  3. In the default mode the partition acks only after the records are
     durable (fdatasync before the ack), so a slow disk slows every
     producer behind it.  With `--fsync-interval-ms` the ack follows
     write(2).

The window shape a client with several requests in flight would use is
shown with libxtc's `xtc_credit` regulator (`broker_credit_selftest`
in broker.c, an in-process client): the producer takes a credit before
each PRODUCE and returns it on each reply, so at most N requests are
ever outstanding, and `xtc_credit_peak` reports the observed
high-water for tuning.  This is
the Erlang `:jobs` / RabbitMQ `credit_flow` / GenStage
`max_demand` sliding-window pattern packaged as a primitive.

The result is end-to-end backpressure: a slow disk slows the producer
through TCP flow control, bounding the in-flight (un-acked) request
budget at every hop.  This flow-control property is the one to
benchmark, and the one Kafka itself spends the most engineering on.

**Memory footprint (measured):** the partition log keeps only a bounded
WINDOW of recent records in RAM (partition.c: the in-memory slot vector).
When a segment rolls closed its records are durable on disk, so they are
EVICTED from RAM; a read of an evicted offset is served from the segment
file through the segment's sparse offset index (`plog_fetch`).  The
records held in RAM therefore stay bounded (~2 segments a partition)
regardless of how many messages have been appended (verified by
test_partition's `bounded_memory` case: 20,000 appends, RAM peak ~1300
records, evicted reads still correct).  Recovery does not load records
into RAM: it scans the segments to rebuild the index (CRC-checking the
newest one), and the RAM window starts empty.

What is NOT bounded by that window is the offset index: 16 bytes for
every 4 KiB of log a partition keeps on disk, which is 4 MiB of RAM per
GiB of log.  Measured (see Performance): a broker restarted on one
partition of 0.1, 1, 3.8, and 15.4 GiB sits at 8, 11, 23, and 70 MiB.
`--retention-bytes` bounds the log, and so the index; without it the
index grows with everything ever appended.

## On-disk layout

    <dir>/<topic>-<partition>/
        00000000000000000000.log     segment, CRC-framed records
        00000000000000093124.log     next segment after roll
        ...
    <dir>/__offsets/
        00000000000000000000.log     committed offsets (same format)

Each record on disk is `crc32 | offset u64 | key_len u32 | value_len
u32 | key | value`; the bytes after the CRC are exactly the FETCH wire
encoding.  The offset index (one entry per ~4 KiB) is kept in memory
and rebuilt by scanning the segments at startup, as the rexis Bitcask
rebuilds its key index.  A segment is fdatasync'ed before the next one
is created, so only the newest segment can have a torn tail; it is
truncated at the first bad record.

## Protocol

A small length-framed binary protocol (PROTOCOL.md).  Request types:
PRODUCE, FETCH, COMMIT, OFFSETS (METADATA is reserved).
Each frame is a 4-byte length, a 1-byte type, and a type-specific
body.  The wire format is deliberately minimal; the example is about
the broker internals, not protocol design.

## Phases

Each phase is a separable change set that builds, tests, and leaves
the tree green.

  Phase 0 -- scaffold.  Directory, Makefile (links the in-tree
    libxtc.a like the other examples), README, empty PROTOCOL.md, a
    main.c that starts an `xtc_app`, binds a port, and accepts
    connections that it immediately closes.  Smoke test: connects.

  Phase 1 -- protocol + single in-memory partition.  Framing codec
    with round-trip unit tests.  One hard-coded topic/partition held
    by one partition proc with an in-memory record vector.  PRODUCE
    appends, FETCH reads by offset.  No persistence, no groups.

  Phase 2 -- segmented persistence.  Partition proc writes records to
    a Bitcask-framed segment with an offset index; segments roll at a
    size threshold; recovery rebuilds the index on restart.  A
    differential test (produce N, restart, fetch N) modelled on
    test_db_persist.

  Phase 3 -- credit-based backpressure.  Producer credit budget,
    park-on-exhaustion via xtc_proc_wait_fd, credit return on durable
    append.  Bench harness: a flood producer against a throttled-disk
    partition; assert broker RSS stays within a budget.  (Built
    instead: no credit; a connection has one request in flight and
    reads no more of its socket until the durable ack, so TCP slows
    the producer.  The throttled-disk RSS bench was not built.)

  Phase 4 -- consumer groups.  Group state via xtc_lockmgr keyed by
    (group, partition); offset commits to a Bitcask KV store; rebalance
    on consumer join/leave.  Test: two consumers in a group split the
    partitions, committed offsets survive a broker restart.  (Built
    instead: one coordinator proc owns every committed offset, with no
    lock, in a segmented log like a partition's; membership and
    rebalancing were not built.)

  Phase 5 -- observability + budgets + docs.  xtc_stats for
    produce/consume rates and append latency; xtc_res caps on
    connections and in-flight bytes; a self-contained metrics test
    like rexis test_metrics; a closing design note on what would be
    needed for replication.

## Why this example matters

rexis exercises the read-mostly KV path (xtc_lrlock, slab, res).
sqlxtc exercises the request/reply path with a shared mutable storage
engine.  kaka exercises the third shape: a
high-throughput streaming pipeline with ordering, persistence, and
backpressure -- which is where actor runtimes either prove or
disprove their bounded-resource claims.  It is also the example most
directly comparable to a system (Kafka) that operators already have
strong intuitions about, which makes its resource behaviour easy to
judge.

## Performance

Measured 2026-12-26 on a 2-socket 112-core x86-64 Linux host, turbo
off, with `kaka_load` (this directory): the broker on 8 cores and the
load generator on 11 others of one socket, over loopback TCP, data on
an NVMe drive whose flush takes about 0.83 ms (about 1,200 fdatasyncs a
second) under btrfs.  Each figure is the median
of 5 runs (6 for the commit rates, 3 for the largest restart); a
produce or commit run is 30 s.  Other work was running on the rest of
the socket, and two identical runs differed by up to 6%, so read a
difference smaller than that as none.  Latency is one PRODUCE to its
ack.  These are one host's numbers on one file system: the durable
figures follow the drive's flush rate, and the cost of partitions
below is btrfs's (concurrent fsyncs of different files contend on
its log); it was not measured on XFS or ext4 and is probably not
theirs.

Durable acks (the default), 100-byte records, one record a request,
one partition:

| producers | records/s | p50 | p99 | requests per fdatasync |
|-----------|-----------|-----|-----|------------------------|
| 1         | 1,180     | 0.82 ms | 0.93 ms | 1   |
| 4         | 4,630     | 0.84 ms | 0.95 ms | 4   |
| 16        | 15,500    | 0.98 ms | 1.80 ms | 16  |
| 64        | 40,600    | 1.48 ms | 2.62 ms | 63  |
| 256       | 54,800    | 4.59 ms | 8.13 ms | 134 |

One producer gets what the drive's flush allows; group commit then
shares each flush among the producers present, so the rate grows with
them while the latency barely moves, up to 64.  Past that the loop's
time per request (about 10 us) shows: a partition waits only a
quarter of its last sync for the rest of its producers, and at 256 a
sync carries about 134 of them.  (Waiting longer was measured: it
gained 16% here and lost 9% for producers that pause 2 ms between
requests, so the wait stayed.)

One fdatasync acks at most 256 produces (`PART_BATCH`; it was 64).
That raised 256 producers on a partition from 43,700 to 55,700
records/s (+27%, 5 pairs of runs).  At 64 producers, where both caps
put the same 64 requests behind each sync, 21 pairs of runs measured
-1.08% for the larger cap (range -8.9..+9.8; 14 of the 21 negative,
sign test p = 0.19): inside what two identical runs differ by, so no
cost was found there and one beyond about 3% is excluded.

Partitions do not add throughput on one loop and one drive, they
divide the flushes.  64 producers over 1, 4, 16, and 64 partitions:
40,600, 39,000, 27,900, and 17,800 records/s.  Each partition syncs
its own file, and at 64 partitions the broker issues 17,500 fdatasyncs
a second and spends 3.3 cores in them, most of it contending inside
btrfs's fsync.

What a request carries matters more than how many there are:

| durable, 16 producers, 1 partition | records/s | MiB/s | p50 |
|------------------------------------|-----------|-------|-----|
| batch of 1                         | 15,500    | 1.6   | 0.98 ms |
| batch of 10                        | 149,000   | 15    | 1.00 ms |
| batch of 100                       | 857,000   | 88    | 1.34 ms |
| batch of 1000                      | 1,670,000 | 172   | 9.44 ms |

64 producers over 16 partitions carry 2.9 MiB/s in 100-byte records,
25 MiB/s in 1 kB records, and 323 MiB/s in 16 kB records.

With `--fsync-interval-ms=100` the ack follows write(2) and the drive
is out of the way; what is left is the one loop.  One producer:
33,000 records/s at a p50 of 29 us.  16 to 256 producers: about 80,000
requests/s whatever their number and the partitions, the loop thread
at 0.7 of a core.  In batches of 100: 2.64 million records/s
(272 MiB/s); in 16 kB records: 487 MiB/s.

Reading back a full log (files still in the page cache, so this is
the broker's read path and not the drive): 6 to 8 million 108-byte
records a second, 620 to 810 MiB/s, for 1 consumer on 1 partition
(7.0 million) as for 64 consumers on 16 (7.9 million).  Consumers
share the loop; they do not add to it.  A consumer tailing a live
partition receives a record about 0.1 ms after its producer's ack
(the medians differ by 0 to 115 us over five points, which is about
what the load generator's 3% histogram buckets can resolve).

Consumer-group offset commits are fdatasync'ed before their ack, and
commits queued together share the sync: 1, 4, 16, 64, and 256 clients
commit 1,210, 2,440, 9,070, 28,700, and 44,200 offsets a second, at a
p50 of 0.8, 1.6, 1.7, 2.2, and 5.6 ms.  (One sync per commit gave
about 1,220 a second whatever the clients.)  Up to 64 clients a sync
carries half of them (2, 8, and 32 commits at 4, 16, and 64): they
form two groups that alternate, and a commit waits two syncs.  At 256
a sync carries 63, which is the coordinator's cap of 64 commits a
sync (`GRP_BATCH`), so each commit waits four: the cap, not the
drive, sets that rate.  Raising it was not measured.

Restart: the broker listens at once, and a partition is opened by the
first request that names it, which waits for the scan of that
partition's segments: 29 ms for 0.1 GiB of log, 172 ms for 1 GiB,
638 ms for 3.8 GiB, 2.5 s for 15.4 GiB (about 165 ms per GiB).  A
`kill -9` costs no more than a SIGTERM, and every acked record was
there after both.

The broker runs every connection and every partition on one event
loop, and wherever the drive is not the limit that loop is.  A
partition is already a proc with a mailbox, so spreading partitions
over an executor's loops is the next step; it is not built.

## Status

Built and tested (`make test`, in-process, no daemon):

  * `frame.c` -- wire codec; `test_frame` round-trips every frame type.
  * `partition.c` -- the segmented log; `test_partition` covers offsets,
    growth, recovery across rolls and restarts, bounded RAM, ack-needs-
    sync and fail-stop on a failed sync, torn-tail truncation, cold
    reads through the index, and size-based retention.
  * `broker.c` -- partition and connection procs.  `test_broker` drives
    them through a real xtc loop: PRODUCE/FETCH, the credit window
    (peak in-flight <= 4), metrics and the memory budget (over-cap
    PRODUCE answered with a MEMORY error, nothing stored), group commit
    (200 queued produces, one fdatasync), a failed fsync failing every
    produce of its batch and the partition fail-stop after it,
    the budget tracking live RAM rather than lifetime bytes, and a
    request that outlives its connection's timeout (it owns its payload).
  * `group.c` -- the offset coordinator; `test_group` covers commit /
    fetch, isolation, replay after a restart, and group commit (queued
    commits share an fdatasync, none is acked before it, a full table
    refuses a new key without making it durable and still takes the
    known ones, a restart serves every key's last acked offset, and a
    failed fsync refuses its whole batch).

The networked paths (accept back-off under fd exhaustion, SIGTERM drain
of a loaded broker, COMMIT/OFFSETS across a kill -9, kill -9 crash
recovery of acked records, cold-FETCH latency) were exercised by an
external harness against a running broker when the durable ack went in
(2026-10-13, 4313594a, the fix round for the 1.55 review); that harness
is not in this repository.  `make soak` (test_kaka_soak.sh) runs
a real broker under 8 producers and 8 consumers over TCP and checks
every offset and byte, and `make soak-plant` shows it fails on a broker
that drops or corrupts records.

Durability modes (main.c):

  * default -- a PRODUCE is acked after fdatasync (group commit).
  * `--fsync-interval-ms=N` -- acked after write(2); fdatasync at most
    every N ms, on segment roll, and at shutdown.  A broker crash loses
    nothing (the page cache survives it); a kernel crash or power loss
    can lose up to N ms of acked records.

An ack is a promise; an error is not the opposite promise.  A batch
is written to its segment and then fdatasync'ed, so when the sync
fails (a STORAGE error for every produce of the batch, a GROUP error
for every commit) the records are not acked but may be in the file,
and a broker restarted on that directory serves them: a refused
produce can reappear, and a refused offset commit can take effect.
A client that gets either error must treat the outcome as unknown,
as it would a timeout.  The log is not rolled back on a failed sync.

Not built: replication, consumer-group membership and rebalancing,
METADATA, time-based retention, compaction.
