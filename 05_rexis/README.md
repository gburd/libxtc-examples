# examples/05_rexis -- rexis (Redis-protocol-compatible) server built on xtc

A drop-in replacement for a meaningful subset of `redis-server`, implemented
in about 8,100 lines of C (tests not counted) using xtc primitives.  Demonstrates how to build a
production-shaped network service with hard resource budgets.

## Quick start

```sh
# Build (assumes libxtc.a in ../../build_unix/)
cd examples/05_rexis
make

# Run with default settings (port 6379, no caps)
./rexis-server-xtc

# Run with hard caps for the P99-conference demo
./rexis-server-xtc \
    --port=16379 \
    --cores=2 \
    --max-memory=$((100*1024*1024)) \
    --max-keys=1000000 \
    --max-clients=10000 \
    --max-iops=100000

# Talk to it with the real redis-cli (or any RESP2/RESP3 client)
redis-cli -p 16379 PING
redis-cli -p 16379 SET hello world
redis-cli -p 16379 GET hello
```

## What's supported

38 commands across the major Redis data types:

| Category | Commands |
|---|---|
| Strings | GET, SET (EX, PX, NX, XX), DEL, EXISTS, INCR, DECR, INCRBY, DECRBY |
| Keys | EXPIRE, TTL, KEYS, FLUSHDB, DBSIZE |
| Lists | LPUSH, RPUSH, LPOP, RPOP, LLEN, LRANGE |
| Hashes | HSET, HGET, HDEL, HKEYS, HVALS, HGETALL, HLEN |
| Pub/Sub | SUBSCRIBE, UNSUBSCRIBE, PUBLISH, PUBSUB NUMSUB |
| Connection | PING, ECHO, QUIT, AUTH, SELECT |
| Admin | INFO, COMMAND, CLUSTER NODES |

Both RESP2 (Redis 1.x-5.x) and RESP3 (Redis 6+) protocols are accepted,
as are inline commands (`PING\r\n`, `SET k v\r\n` -- what telnet and
`nc` send; words are split on spaces/tabs and not unquoted).

Pub/Sub is built on libxtc process groups (`xtc_pg`, over the
duplicate-key registry `xtc_reg_put`): SUBSCRIBE joins the
connection's pid to a channel group, PUBLISH fans a RESP push frame out
to every subscriber's mailbox (which the connection proc appends to its
socket), and a closing connection calls `xtc_reg_drop_pid` to leave every
channel it joined.  PUBSUB NUMSUB reports each channel group's size
(`xtc_pg_count`).  See the pubsub walkthrough in the docs example page.

## What's NOT supported (deliberately)

Out of scope for an example.  No Streams, no scripting
(EVAL/Lua), no cluster mode, no modules, no replication, no
Redis-compatible persistence formats (no AOF, no RDB -- rexis has its
own append-only bitcask store instead, see `--persist=DIR` below), no
transactions (MULTI/EXEC), no Sorted Sets (ZADD/ZRANGE).
A full Redis would add another 30k LOC.  Pub/Sub keyspace notifications
and pattern subscriptions (PSUBSCRIBE) are also out of scope.

## Resource budget enforcement

This is the centerpiece for the P99 conference demo.  The caps below
hold under stress:

| Flag | What it bounds | How |
|---|---|---|
| `--cores=N` | Which CPUs the process may run on | `sched_setaffinity(2)` restricts it to CPUs 0..N-1.  It pins; it does not add threads (that is `--loops`) |
| `--loops=N` | Event loops (OS threads) | Connections go to the least-loaded of N `xtc_exec` loops.  One loop holds as many clients as `--loop-clients` allows (up to 4,194,304; libxtc 2.0 has no per-loop proc limit, 1.x stopped at 65,536 procs, so 1.x rexis needed `--loops=2` for 100k clients).  With N > 1 the keyspace is shared by N threads and every command takes a parking reader/writer latch (`xtc_arwlock`); with 1 it takes none |
| `--max-memory=N` | Keyspace + client buffers | One `xtc_res` `XTC_RES_MEM_BYTES` budget charged by every keyspace allocation (including the bucket array) AND by every client query/output buffer's growth above a fixed 16 KiB each.  A write that would pass it gets `-OOM`; a client whose buffer would pass it gets `-OOM` and is closed.  `INFO` `used_memory` is the budget's total (`used_memory_dataset` + `used_memory_clients`).  Not covered: the first 16 KiB of each of a connection's two buffers (bounded by `--max-clients`; allocated on first use), proc stacks, allocator overhead.  0 = no cap |
| `--max-keys=N` | DB key count | Per-DB counter; SET/HSET/LPUSH refused above cap |
| `--max-clients=N` | Concurrent connections (default 10000; 0 = all the loops hold) | Listener checks the live count before spawning a per-conn proc.  An over-limit client gets `-ERR max number of clients reached` (Redis's reply) and a close, as does one that finds every loop full (`--loop-clients=N` lowers the per-loop cap; INFO shows `connected_clients`, `rejected_connections`, `loopN_clients`).  A cap above `--loops` x 4,194,304 is refused at startup with the `--loops` value that fits |
| `--max-fds=N` | Sockets, listener included (default: `--max-clients` + 64) | The `xtc_res` `XTC_RES_FDS` budget, attached with `xtc_res_attach_net`, so `xtc_net_accept` refuses BEFORE accepting: a client past it waits in the kernel backlog and is served when a socket closes.  The soft `RLIMIT_NOFILE` is raised to fit |
| `--max-iops=N` | Commands/sec | Token bucket refilled every second; excess commands are DELAYED (held in the connection's buffer until tokens return), not rejected |
| `--max-request=N` | Largest command (default 64 MiB) | Redis `proto-max-bulk-len`: a bulk whose header announces more is refused at once (`-ERR Protocol error: ...`) and the connection closed; the query buffer grows only to hold one command |
| `--max-output=N` | Unsent reply bytes per client (default 128 MiB) | Redis `client-output-buffer-limit`: a reply that would pass it is replaced WHOLE by `-ERR reply exceeds the client output limit` (never truncated); a pub/sub subscriber that falls that far behind is disconnected |
| `--timeout=SECS` | Idle connections (default 0 = never) | Redis `timeout`: no byte in either direction for SECS closes the connection; subscribers are exempt |

Zero-copy GET: a string value of 4 KiB or more is stored behind a
reference count, and GET sends it straight from the keyspace with
`sendmsg` (the reply header and CRLF come from the output buffer)
instead of copying it into the output buffer.  The reply holds a
reference until its last byte has left, so a SET, DEL or expiry that
replaces the value while a partial send has the fiber parked frees
nothing that is still being sent: the old value is freed by whichever
of the two finishes last.  The bytes held this way count toward
`--max-output`, the 1 MiB backpressure mark and the `--max-memory`
client budget exactly as a copy would.  Smaller values are still
copied; the copy is cheaper than the reference.  Measured 2026-10 on
examples `bc19731` (one loop on one CPU, memtier GET-only, 32
connections, pipeline 8, 3 interleaved runs):
64 KiB GETs 55.7k -> 75.2k per second (+35%; the copy was 28% of the
server's CPU samples, now 0.1%), 1 KiB unchanged within noise (592.6k ->
635.4k).  `INFO` `reply_bytes_by_ref` counts the value bytes sent this
way.  `xtc_rcu` was considered for the lifetime and not used: a slow
client can keep a reply unsent for seconds, and an RCU read section held
across that park would delay every reclamation in the process.

Backpressure: once more than 1 MiB of a client's replies are unsent, its
connection stops reading and running commands until the client drains
them, so a client that pipelines without reading is slowed by TCP flow
control rather than growing the server.  Malformed input is answered
with an error and the connection is closed (the rest of the stream
cannot be trusted).  Under fd exhaustion (EMFILE) the listener backs off
10 ms per failed accept instead of spinning, and recovers when fds free.

Hash flooding: the keyspace table and the persistence index pick a
bucket with SipHash-1-3 under a random key drawn at startup from
`/dev/urandom` (`lhash.h`), so a client cannot choose keys that share a
bucket.  A server that cannot read it does not start: a key made up
some other way could be guessed.  With the unkeyed FNV-1a both used
until 2026-12, 65,536 chosen keys of 112 bytes (16 birthday searches
build them) made every command on one of them walk the whole chain:
2,600 SETs a second down one connection where random keys of the same
length ran at 1.4M (a development host), and one loop serves every
client.  With the keyed hash the same keys run at 1.3M.

Verified by MEASUREMENT in `test/test_rexis_budgets.c`: server RSS
growth while offered 4x the memory cap and while 100 clients each hold a
990 KB partial command, the server's CPU affinity mask, connections
actually served, the reply rate of a pipelined burst (<= 1.5x
`--max-iops`), server CPU while a client holds an oversized partial
bulk and under an fd flood, and the idle timeout.  Run with
`make check-rexis` in a build dir.

## Architecture

```
+------------------------+
|  xtc_app               |  startup / shutdown / supervisor
|     |                  |
|  xtc_supervisor (one_for_one)
|     |
|     +-- listener_proc          accepts; spawns per-conn procs
|
|  unsupervised procs (exit on the shutdown flag):
|     +-- expire_proc            timer-driven TTL expiry
|     +-- metrics_proc           periodic xtc_log of res stats
|     +-- N x conn_proc          one xtc_proc per accepted client;
|         (BEAM-style)           reads RESP cmds, dispatches, writes resp
|
+------------------------+
        |
        v
+------------------------+
| xtc_lrlock-protected   |  Linear-hash table (lhash.h; SipHash-1-3 under
|       database         |  a random key) keyed by string; grows one
|                        |  bucket per insert; values are tagged unions
|                        |  (string/list/hash)
+------------------------+
```

xtc primitives used:

* **xtc_loop / xtc_exec**: the event loop, or N of them with `--loops=N`
* **xtc_net_listen / xtc_proc_wait_fd**: the listening socket, and parking a
  proc on its socket
* **xtc_proc**: one BEAM-style process per accepted connection
* **xtc_lrlock**: wait-free reads on the database
* **xtc_arwlock**: the per-shard reader/writer latch when `--loops` > 1
* **xtc_res**: the resource accountant; the centerpiece
* **xtc_log / xtc_stats**: structured operational logging and counters
* **xtc_pg / xtc_reg**: pub/sub channel groups
* **xtc_scope**: the connection teardown that runs on every exit path
* **xtc_app + xtc_supervisor**: clean startup/shutdown
* **xtc_inject**: fault-injection hooks (unused in steady state, present for tests)

## Files

| File | Lines | Purpose |
|---|---|---|
| `main.c` | 855 | Entry point, arg parsing, app bringup |
| `proto.c` | 501 | RESP2/RESP3 parser + response builder |
| `proto.h` | 176 | Protocol type definitions |
| `db.c` | 1,764 | Database (linear-hash table + lrlock) |
| `lhash.h` | 250 | Linear hashing: the growing table under db.c and the bitcask index, and their keyed hash |
| `db.h` | 288 | Database API |
| `cmd.c` | 1,183 | Command dispatch + 37 handlers |
| `cmd.h` | 81 | Command type definitions |
| `conn.c` | 1,101 | Per-connection xtc_proc |
| `conn.h` | 111 | Connection API |
| `expire.c` | 75 | TTL expiration timer |
| `metrics.c` | 141 | Periodic res-stats logging |
| `bitcask.c` | 1,383 | The `--persist` append-only store |
| `bitcask.h` | 160 | Its API |
| `Makefile` | 94 | Build glue |

Total: about 8,100 lines of C, about 5,800 of them code (tokei over the
Makefile's SRCS and the server headers listed above; the Makefile and the
tests not counted).

## Tests

In `test/`:

| Test | Cases | Coverage |
|---|---|---|
| `test_resp_parser.c` | 40 | RESP2/RESP3 framing, inline commands, malformed input, integer overflow |
| `test_rexis_loopback.c` | 21 | End-to-end round-trips, replies larger than any buffer, slow readers, uncapped LRANGE/KEYS/HGETALL, zero-copy GET, the latency sample against a pipeline of its own period |
| `test_rexis_budgets.c` | 17 | Every `--max-*` cap, measured; request/output limits, client-buffer memory, idle timeout, idle wakeups, EMFILE; clean SIGTERM |
| `test_rexis_pbt.c` | 6 | properties (atomicity, idempotence, FIFO, pipelined overwrite) |
| `test_rexis_restart.c` | 8 | `--persist` across a real restart, per command class; each case under SIGTERM and SIGKILL, and a kill in the middle of a command |

Run via `make check-rexis` in a libxtc build dir (CI runs it in the
examples job).  Loopback, budget, PBT and restart tests spawn a real
`rexis-server-xtc` on a kernel-chosen free port (see
`test/rexis_harness.h`); every test also requires the server to exit
0 on SIGTERM.

## Bench

Any RESP load generator drives it.  The numbers below were taken with
`memtier_benchmark`, a prefill and then a timed run:

```sh
./rexis-server-xtc --port=16379 &
memtier_benchmark -p 16379 -t 4 -c 5 --pipeline=64 -d 32 \
    --key-pattern=P:P --ratio=1:0 -n allkeys \
    --key-minimum=1 --key-maximum=1000000 --hide-histogram
memtier_benchmark -p 16379 -t 5 -c 10 --pipeline=16 -d 32 \
    --key-pattern=R:R --ratio=1:10 --distinct-client-seed \
    --key-minimum=1 --key-maximum=1000000 --test-time=30
```

libxtc's `bench/rexis_compat/` has a small client of its own (a thread
per connection, alternating SET and GET, no pipelining):

```sh
cd bench/rexis_compat
make
./bench --host=127.0.0.1 --port=16379 --clients=1 --requests=100000
```

It reports ops/sec and p50/p99/p999 in the M17 conformance format, and
`--compare` also benchmarks a `redis-server` already listening on port
6379.  On the host below, one client: 54,100 ops/s, p50 17.8 us, p99
24.5 us, p999 38.0 us; 50 clients: 111,500 ops/s, p50 438 us, p99 526
us, p999 796 us.

### Measured

2026-12, libxtc `6432432d`, examples `308e14f`, on a 2-socket 112-core
x86-64 Linux host, turbo off (SMT off, the performance governor, idle
states off on the cores used), loopback, the io_uring backend.  The
server had one core (N for `--loops=N`) and memtier_benchmark 2.2.2
eight other cores of the same socket (ten for the `--loops` table).
GET:SET 10:1, 32-byte values, 1M keys prefilled, 30 s runs after a 3 s
warm-up, median of 5 repetitions [range]; a repetition starts a fresh
server, prefills it, and runs its points one after another.  Other
work ran on the host's other cores at the time, so read the numbers
with their noise: two runs of the same binary differed by up to 3%
without pipelining and up to 8% with it, the median of six such pairs
by as much as 0.8% and 2.3%, and the pipeline 16 median moved between
822k and 902k from one session to the next.  The latency sampler has
since been changed to draw its gap at random (3.5 instructions a
command more); the numbers have not been taken again with it.

One loop on one core:

| connections | pipeline | ops/s | p50 / p99 / p999 ms |
|---:|---:|---:|---|
| 1 | 1 | 45.8k [45.6-47.5] | 0.023 / 0.031 / 0.047 |
| 8 | 1 | 107.4k [106.3-109.3] | 0.071 / 0.143 / 0.143 |
| 32 | 1 | 110.7k [109.5-113.1] | 0.279 / 0.367 / 0.375 |
| 128 | 1 | 105.8k [103.7-110.9] | 1.19 / 1.28 / 1.53 |
| 512 | 1 | 101.1k [100.7-102.4] | 5.06 / 5.38 / 10.4 |
| 2000 | 1 | 100.1k [97.9-102.7] | 20.0 / 36.9 / 51.2 |
| 50 | 4 | 345.9k [337.7-361.6] | 0.559 / 0.671 / 0.727 |
| 50 | 16 | 854.5k [827.1-908.0] | 0.903 / 1.09 / 1.16 |
| 50 | 64 | 1,380k [1,274k-1,428k] | 2.21 / 2.69 / 3.04 |

Without pipelining the core is full from 8 connections up, near 110k
requests a second: each request is a `recvfrom` and a `sendto`, and
the kernel's network path (TCP, and this host's packet filter) is four
fifths of the core.  More connections add queueing, not throughput.
Pipelining shares the two system calls among the commands of a batch,
and then rexis's own code is half the core (the table lookup is the
largest part of it).

A reply of many small elements is mostly number lines (`$1`, `*2000`),
and those are written by hand, not with `snprintf`.  On this load,
one such line a reply, that was worth little; on LRANGE of a list of
2,000 one-byte items (one connection, a development host, 5
interleaved pairs) it took the rate from 7,700 a second [7,550-7,740]
to 17,600 [17,100-17,800].

Valkey 9.1.3 (`--io-threads 1`) on the same core with the same client,
as a reference point, interleaved with the rexis runs: 114.8k at 32
connections (p99 0.535 ms), 112.0k at 512, 745.6k at pipeline 16 (p99
1.99 ms), 1,051k at pipeline 64 (p99 3.65 ms).  Without pipelining
rexis is 3% [2, 5] behind at 32 connections and 9% [9, 10] at 512:
Valkey's loop takes every ready socket from one `epoll_wait` (500 a
call at 512 connections), where rexis parks and wakes a fiber per
request.  Pipelined, rexis is ahead by 16% [12, 22] at 16, with about
half the p99, and by 35% [21, 36] at 64.  On the epoll backend rexis
is 13% slower than on io_uring at 32 connections and 15% at 512 (95.2k
and 85.2k).

Table size and value size, one loop (ops/s):

| keys, 32 B values | 100k | 1M | 5M | 20M |
|---|---:|---:|---:|---:|
| 50 connections, pipeline 16 | 990k | 902k | 755k | 709k |
| 32 connections, no pipelining | 113.7k | 110.7k | 110.7k | 108.3k |
| server RSS | 21 MiB | 152 MiB | 732 MiB | 2.84 GiB |

| value size, 100k keys | 32 B | 1 kB | 16 kB |
|---|---:|---:|---:|
| 50 connections, pipeline 16 | 990k | 559k | 159k |
| 32 connections, no pipelining | 113.7k | 106.1k | 72.3k |

A large table costs: from 100k to 20M keys the pipelined rate falls
28%.  The table is chained, and a GET reads the bucket head, the
entry, the key (the entry's header fills a cache line, so the key
starts in the next one), and the value (its own allocation): four
lines far apart, each a cache miss once the table outgrows the cache
and a TLB miss as well.  Valkey 9, which keeps key and value in one
allocation and prefetches the keys of a pipelined batch, loses 7% over
the same range (774k to 719k; measured in an earlier session, beside
rexis as it was before the three changes of 2026-12), so the lead
rexis has at 100k keys is gone at 20M.

About a quarter of that loss is TLB reach, and one environment
variable gets it back with no code:
`GLIBC_TUNABLES=glibc.malloc.hugetlb=1` makes glibc's malloc ask for
transparent huge pages for its heap (the host's
`/sys/kernel/mm/transparent_hugepage/enabled` must be `madvise` or
`always`).  At 20M keys, 5 interleaved pairs: 709k -> 773k pipelined
(+11% [+3, +16]), and about +2% without pipelining.

`--loops=N`, 80 connections, the server on N cores:

| `--loops` | 1 | 2 | 4 | 6 | 8 |
|---|---:|---:|---:|---:|---:|
| ops/s, no pipelining | 112.6k | 217.9k | 422.7k | 676.3k | 864.9k |
| ops/s, pipeline 16 | 883k | 1.57M | 2.78M | 4.24M | 5.45M |
| p99 ms, pipeline 16 | 1.59 | 1.35 | 1.36 | 0.86 | 0.62 |

Eight loops give 7.7 times one loop without pipelining (where the
client, 9.5 of its 10 cores busy, is close to its own limit) and 6.2
times at pipeline 16.  Most of what the pipelined run loses is the
shard latch: every command, a GET included, takes its key's shard
latch (`xtc_arwlock`), and the latch's internal mutex is 11% of the
eight cores' samples.  The table for 1 to 32 loops on a larger host is under
[Known limitations](#known-limitations).

## Gaps in xtc surfaced by this example

Things this example needed that xtc doesn't provide cleanly today.
Each was an opportunity for a new xtc primitive.  **Four of the eight
originally listed here have since shipped** -- the entries are kept, and
marked, because the list doubles as a record of how consumer pressure
shaped the library:

1. ~~**No built-in hash map / dict primitive.**~~  **SHIPPED.**  Both
   `xtc_chash` (concurrent, RCU-protected, `<xtc_chash.h>`) and
   `xtc_pdict` (per-proc dictionary, `<xtc_pdict.h>`) exist now.  rexis
   still uses its own table (`lhash.h`, linear hashing over intrusive
   chains): one loop owns the keyspace, so it needs no locking or RCU,
   and it grows one bucket at a time with no whole-table rehash.  Until
   2026-10 it was a FIXED 65,536-bucket array that never resized -- at 1M
   keys that cost 40% of its pipelined throughput, at 5M a 4.4x slower
   load (measured 2026-10, examples `831d9b7`).  A consumer that shares a table across loops should reach for
   `xtc_chash`.

2. **No token-bucket rate limiter.**  Still true.  The IOPS cap is
   implemented inline with atomics (~30 LOC).  `xtc_credit`
   (`<xtc_credit.h>`) covers the related *windowed* flow-control case --
   see `examples/07_kaka/broker.c` -- but not a time-based token bucket.

3. **No glob pattern matcher.**  Still true.  `KEYS pattern` needed one;
   ~40 LOC inline.

4. **No `xtc_proc` enumeration.**  Partly addressed: `xtc_inspect`
   (`<xtc_inspect.h>`) can enumerate live procs for observability.  rexis
   still tracks `conn_count` with a manual atomic.

5. **No core-pinning API in `xtc_exec`.**  Still true for pinning
   itself, but the *topology* half now ships: `xtc_ncpus()`,
   `xtc_numa_nnodes()`, `xtc_numa_node_of_cpu()`,
   `xtc_numa_current_node()`.

6. ~~**No non-blocking `xtc_recv` variant.**~~  **SHIPPED (it always
   existed -- this entry was wrong).**  `xtc_recv(&m, &sz, 0)` returns
   immediately; a `0` timeout is documented as non-blocking in
   `<xtc_proc.h>`.  rexis itself uses it in `conn.c`.

7. ~~**No timer inside `xtc_proc`.**~~  **SHIPPED.**  `xtc_proc_sleep()`
   parks the fiber (without blocking the OS thread) for a bounded time;
   a recv timeout also remains a fine way to do periodic work.

8. ~~**No async-fd readiness in `xtc_proc`** -- once "the biggest gap".~~
   **SHIPPED, and rexis now uses it.**  `xtc_proc_wait_fd(fd, interest,
   timeout_ns, &revents)` is exactly the primitive this entry asked for
   by name, and the listener + per-connection procs park on it
   (`conn.c`, `main.c`) instead of busy-polling.

## Persistence (`--persist=DIR`)

With `--persist=DIR` every command that changes the keyspace appends
one record to `DIR/bitcask.v2` before its reply is sent, and a restart
reloads the log.  The keyspace after a restart is the keyspace as of
the last acknowledged command.

One command is one record, written with one `pwritev`, so a crash in
the middle of a command leaves the keyspace before it or after it,
never a part of it: an `RPUSH l a b c` comes back with all three
elements or none, and a `DEL a b c` deletes all three keys or none (its
tombstones go in one batch record).

What is logged is the key's resulting state, not the command: INCR,
DECR, INCRBY and DECRBY log the new number; LPUSH, RPUSH, LPOP and RPOP
the whole list; HSET and HDEL the whole hash (field order included);
SET the value.  A command that removes a key (DEL, or the LPOP, RPOP
or HDEL that empties it) logs a tombstone, and FLUSHDB logs one flush
record that ends every key before it.  A record carries the key's type
and its expiry.  The other commands do not change the keyspace and log
nothing.  Since a list or hash write logs the whole value, a large list
or hash costs its full size in log bytes per write.

**Expiry.**  SET with EX or PX, and EXPIRE, log the key's absolute
expiry time on the wall clock, so a TTL keeps running while the server
is down.  A key whose expiry has passed is not reloaded: a key that
expired while the server was stopped does not come back.  A plain SET
clears the TTL, and INCR keeps it, as in Redis.  The expire process
removes expired keys without logging them; their records carry the
expiry, so they stay gone.

A TTL out of range is refused the way Redis refuses it, and the
refused command changes nothing in memory or in the log.  SET with an
EX or PX of zero or less, or one too far out to hold, answers
`-ERR invalid expire time in 'set' command`; EXPIRE too far out, or
below -9223372036854775 (INT64_MIN / 1000, as in Redis), answers
`-ERR invalid expire time in 'expire' command`.  An EX, PX or EXPIRE
argument that is not an integer answers `-ERR value is not an integer
or out of range`.  EXPIRE with any other value of zero or less
deletes the key (a tombstone in the log) and answers 1 if it existed.

Too far out means an expiry after April 2262, the last instant that
signed 64-bit nanoseconds since 1970 can hold: in 2026 that caps a TTL
at about 235 years, and the cap shrinks a year each year.  Redis counts
milliseconds and allows TTLs far longer; those are the one range of
TTLs Redis accepts and rexis refuses.

**Durability.**  A record is written with `pwrite` before the reply,
and is not fsync'd: an acknowledged command survives the server
crashing or being killed (the kernel holds the write), but not a power
loss or a kernel crash.  A clean shutdown (SIGTERM) fsyncs the log.
There is no option for an fsync per command.  If the log cannot take a
write (an I/O error, a value over 512 MiB, no memory to build the
record of a list, a hash or a multi-key DEL, or no memory for the log's
in-memory index of a new key), the server prints the key and exits
with status 74 before it answers, so no write it could not log is ever
acknowledged.  A log that cannot be reloaded in full
(more keys or memory than `--max-keys` and `--max-memory` allow, or a
malformed record) stops the server at startup rather than serving part
of it.

**Cost.**  Measured 2026-12 on the host and with the method of
[Measured](#measured), the log on a SATA SSD stripe (XFS), 5
interleaved pairs with and without `--persist`.  GET:SET 10:1: about
2% slower without pipelining, 16% [10, 20] at pipeline 16.  SET only: 17%
slower without pipelining (107.4k -> 88.5k), and 57% at pipeline 16
(750k -> 309k), where the `pwritev` per SET is most of the work.  The
log's in-memory index adds 120 bytes a key (RSS at 1M keys: 152 MiB
without, 266 MiB with).  A restart replays the log, about 4 us a key
with the log in the page cache (3 runs each): 0.6 s for 100k keys (a
7 MB log), 3.6 s for 1M (70 MB), 19.5 s for 5M (354 MB), 85 s for 20M
(1.43 GB).  The replay reads each record with two `pread` calls and
each live value with a third.

**Damage.**  Every record's header carries its own checksum, over the
timestamp and the two length fields, and the lengths are believed only
when it matches.  The rule at startup: a crash or kill -9 leaves a torn
tail (a last record whose header checks out but whose body runs past
the end of the file), which is cut off, with a line on stderr naming
the offset and the bytes cut, and the server starts.  Any other damage
refuses the start: the server names the bad record's offset and the
next valid one, and leaves the file as it was, since cutting there
would silently drop every acknowledged write after it.  Restore the
log, or truncate it at the named offset by hand to keep only what
comes before.  If the search for a valid record after the damage
cannot finish (a read fails, or memory runs out), the start is refused
the same way, and the file is left as it was.

What decides between a cut and a refusal is a search: from the first
bad record, the rest of the file is searched, byte by byte, for a
whole record whose checksums match.  If one starts anywhere after the
bad record's first byte, even inside the bad record itself, the start
is refused; if none does, the file is cut at the bad record.  Two
cases follow from it.

Damage to the last record cannot be told from a torn write, so it is
cut like one, and only that record is lost.  The exception is a last
record whose own bytes hold a valid record, which a client can send as
a value: then the start is refused, naming that offset inside the
value.

A power loss is not a crash: the log is not fsync'd (see Durability),
and the kernel may have written some pages of the recent writes and
not others, so a power loss can leave a hole (bytes never written)
before the last record.  If a whole valid record follows the hole, the
start is refused and needs an operator.  If nothing valid follows it
(the hole is in the last record, or only torn or unwritten bytes come
after it), the log is cut at the hole, like a torn tail.

The records inside a multi-key DEL carry a checksum of their own kind,
so damage to that batch never exposes them as records of the log.

**Merge.**  `bitcask_compact()` rewrites the log with only the live
records: superseded values, deleted and flushed keys, tombstones and
flush records drop out, a live key keeps its TTL, and an expired key is
dropped.  The server never calls it, so the log grows until it is
compacted.  It writes the new log to a temp file, `bitcask.compact`,
and renames it to `bitcask.v2` when it is whole; a temp file found at
the start is left over from a crash in the middle and is removed.

**Format.**  A directory from an older rexis (`DIR/bitcask.data`,
which logged only plain SET and DEL, with no header checksum) is
converted at the first start: the old log is renamed to `bitcask.v1`,
its live keys are written to `bitcask.v2` (through a temp file that is
renamed into place, so `bitcask.v2` only ever exists whole), and
`bitcask.v1` is removed, with a line on stderr.  A crash at any step
resumes at the next start: `bitcask.v1` alone, or with the temp file,
is converted again; `bitcask.v1` next to `bitcask.v2` means the
conversion finished, so `bitcask.v1` is removed.  `bitcask.data` next
to `bitcask.v1` is refused, naming both files.

The old log is read with the damage rule above, with one difference:
its headers have no checksum, so a damaged length can make a record in
the middle seem to run past the end of the file.  Such a record is cut
as a torn tail only if no valid record (one whose checksum matches)
follows it; otherwise the start is refused, naming both offsets, and
`bitcask.v1` is left as it was, with no `bitcask.v2`.  A real torn
tail is a prefix of the last write, so nothing valid should follow
it, but the search can match by chance inside the torn bytes.  An
offset there passes only if its lengths fit in the rest of the file
and its checksum matches, which a chance offset does with odds of
2^-32, so a tear of T bytes is refused with odds of at most
T / 2^32 (one in 65,000 for 64 KiB), and far less in practice, since
random bytes seldom parse as lengths that fit.  The other way to
refuse a tear is a value that holds the image of an old record, as a
client could send.  Such a refusal loses nothing: truncating
`bitcask.v1` at the named offset by hand does what the older binary
did on its own.

An older binary cannot read a converted directory.  Pointed at one, it
finds no log and starts empty, leaving `bitcask.v2` alone, though it
creates an empty `bitcask.data`.  The next start of the new binary
removes that empty file, with a warning.  If `bitcask.data` holds
records next to `bitcask.v2` (the older binary took writes there), the
server refuses to start rather than pick one, and names both files.

`test/test_rexis_restart.c` checks each class (counters, TTLs, FLUSHDB,
lists, hashes, deletes) against a real server restarted mid-test, once
with SIGTERM and once with SIGKILL between commands.  Its `midcmd` case
crashes the server in the middle of a log write instead
(`test/rexis_killwrite.c`, loaded with `LD_PRELOAD`, writes half of the
Nth `pwritev` and kills the process) during an RPUSH, LPUSH, HSET, HDEL
and multi-key DEL, and requires the keyspace before or after the
command.  `test_bitcask.c` checks the records through a merge, flips
one bit of every byte of a log, flips every bit of an old log before
its conversion, and fails the damage search's allocation and read
(`bitcask_scan_fail_at`).

## Known limitations

* Plaintext RESP only.  No TLS yet (TLS-Redis is a separate exercise;
  see libxtc's `docs/tls.md` and the existing `xtc_tls` API for the building
  blocks).
* Persistence is a log-structured **bitcask** store, not Redis's AOF/RDB
  formats; see [Persistence](#persistence---persistdir) for what it
  keeps.  Without `--persist` rexis is RAM-only.  The store's file I/O
  is synchronous on the loop thread (a pwrite per write command, no
  fsync); `examples/06_sqlxtc/wal.c` shows the `xtc_aio_*` alternative.
* `KEYS pattern` is O(n) like real Redis -- documented, not a bug.
* The fields of one hash are a list, searched from the head by every
  HSET, HGET, and HDEL: 65,536 HSETs of distinct fields on one key take
  6 s (the same count of SETs: 0.03 s; a development host, 2026-12).
  The keyed table hash protects keys, not the fields inside one.
* `--loops=N` spreads connections, and with N > 1 the keyspace is cut
  into 64 shards by key hash.  The lrlock guards only a table header;
  both copies share the buckets and entries, and writers free entries
  in place, so each shard also has an `xtc_arwlock` (readers share it,
  writers to that shard serialize).  A command takes only the shards of
  its keys, in ascending order (`db_lock`; DEL and EXISTS may name
  several); KEYS, FLUSHDB, expiry and the persistence replay take all
  of them.  SET/s with valkey-benchmark -c 200 --threads 8 -P 16
  -t set -d 32 -r 1000000, median of 3 interleaved runs [range]:

  | `--loops` | 1 | 2 | 4 | 8 | 16 | 32 |
  |---|---:|---:|---:|---:|---:|---:|
  | SET/s | 0.78M [0.78-0.79] | 1.14M [1.14-1.14] | 1.75M [1.70-1.78] | 2.53M [2.48-2.53] | 3.20M [3.06-3.25] | 3.50M [3.33-3.61] |
  | server cores busy | 1.0 | 1.9 | 3.4 | 6.0 | 10.3 | 16.7 |

  Measured on libxtc 2.1.1-37 (`a2134a08`, examples `7748ab9`) on a
  two-socket 64-core x86-64 bare-metal host (128 threads), in 2026-11,
  Debian 13, the server on NUMA node 0 (its first N cores, then their
  SMT siblings) and the client on node 1.  A client four times as wide
  (--threads 32 -c 512) is no faster (2.40M at 8 loops, 2.93M at 16,
  3.36M at 32), so the server, not the client, bounds it.  Every SET
  write-latches its key's shard, and past 16 loops each extra loop adds
  less than a tenth of a loop's worth: 16 more loops buy 9%.  The same
  client against DragonFly (`--proactor_threads N`): 0.38M, 0.72M,
  1.36M, 2.57M, 4.33M, 4.30M; against Valkey (`--io-threads N`) at most
  0.87M (at 2).  rexis leads to 4, they are level at 8, and DragonFly
  leads at 16 and 32.  On a 32-vCPU host in 2026-10 (examples
  `5759d79`), one latch
  for the whole keyspace gave 0.23M at `--loops=2` and 0.14M at
  `--loops=4` (one loop: 0.89M).  The shards are not
  a DragonFly design: any loop runs any command on any shard, so a hot
  key still serializes its writers and its cache lines move between
  cores -- see `docs/examples/rexis-vs-dragonfly.md`.
* An idle connection that has sent nothing costs ~7.3 KB of RSS (its
  fiber stack and per-connection state; Valkey: 0.9 KB): the query and
  output buffers are allocated by the first read and the first reply
  (20,000 idle connections on `--loops=2`: 15.7 KB each when both
  16 KiB buffers were allocated at accept; both figures measured
  2026-10 on a 32-vCPU host).  It does not wake: with no
  `--timeout` and nothing buffered its proc parks on the socket with no
  deadline, and shutdown wakes it explicitly (an fd -> pid table in
  `conn.c`).  Each idle proc used to wake once a second to look at the
  shutdown flag; with 100,000 idle connections on `--loops=2` that cost
  526 CPU ticks per 10 s with no traffic and held memtier to 134k ops/s.
  Now: 8 ticks (the same as with no connections) and 179k ops/s (medians
  of 3 interleaved runs, 2026-10, examples `7f1b7a5`, a 32-vCPU host).
* A client that pipelines an unbounded stream and never reads stalls
  once the socket buffers fill (backpressure, above); Redis instead
  buffers replies without limit for normal clients by default.
* `INFO` output is hand-rolled and approximate; real Redis has
  hundreds of metrics; we expose ~30.  `cmd_total` counts every command;
  `cmd_latency_p50_ns` and `cmd_latency_p99_ns` come from a sample, one
  command in 17 on average (timing every command cost a tenth of the
  pipelined throughput), and `cmd_latency_samples` says how many
  commands that is.  The gap between two timed commands is drawn at
  random, so a client's pipeline cannot fall in step with it.
* `CLUSTER NODES` returns a single-node response unconditionally.

## Comparison vs Valkey and DragonFly

The one-loop rows have a newer measurement under
[Measured](#measured), on another host, and it does not agree with
this table without pipelining: there rexis is 3% to 9% behind Valkey,
here 2% to 3% ahead.  The two differ in CPU, kernel, packet filter,
Valkey version (9.0.6 and 9.1.3), libxtc version, and where the client
ran (the other NUMA node there, the server's own socket here), and
which of those moves the result has not been measured.
Pipelined, both have rexis ahead.  The table below is the one with
DragonFly and with 32 threads.

Measured 2026-11 on libxtc 2.1.1-37 (`a2134a08`, examples `7748ab9`), a
two-socket 64-core x86-64 bare-metal host (128 threads),
Debian 13, loopback, memtier_benchmark GET:SET 10:1, 32 B values, 1M
keys prefilled, the server on NUMA node 0 and the client on node 1,
medians of 3 interleaved runs (the method, every thread count, the
open-loop tails and the persistence table are in
`docs/examples/rexis-vs-dragonfly.md`):

| | Valkey 9.0.6 | DragonFly | rexis-server-xtc |
|---|---:|---:|---:|
| ops/s, 1 thread, no pipelining | 101,000 | 92,000 | 103,000 |
| ops/s, 1 thread, pipeline 16 | 752,000 | 442,000 | 848,000 |
| ops/s, 1 thread, client on the server's node | 169,000 | 147,000 | 174,000 |
| ops/s, 32 threads (`--loops=32`), no pipelining | 645,000 | 2,305,000 | 2,387,000 |
| ops/s, 32 threads, pipeline 16 | 1,064,000 | 9,093,000 | 11,274,000 |
| open-loop p99 at 50k ops/s, 1 thread | 32 us | 32 us | 30 us |
| load 5M keys (pipelined SET; memtier reports whole seconds) | 8 s | 11 s | 6 s |

The old gap at one thread without pipelining is gone: rexis makes 2.1
system calls per request (recvfrom + sendto, and one `io_uring_enter`
per 8 requests; strace -c over 5 s at one thread), Valkey 2.0, DragonFly
2.0, where 1.59 rexis made about 7.  fcontext is the default fiber
switch on glibc x86-64 now, so a switch makes no `rt_sigprocmask` call,
and the io_uring backend submits a park's poll in the same
`io_uring_enter` that waits.  Polls are still one-shot: a
socket whose poll fired is re-armed at its next park (DragonFly keeps one
multishot poll per socket).
With `--loops=N`, rexis scales on this read-heavy load as far as
DragonFly does. That is a 64-shard latched keyspace, not DragonFly's
shard per thread, so a hot key or a write-heavy load still serializes
on a latch (the rexis-vs-dragonfly page shows where its tail rises
first).

We are NOT claiming faster than real Redis here; the value is in the
**bounded behaviour under stress** (all 5 caps hold; real Redis lets you
OOM the host on `maxmemory` overrun via fragmentation).
