# l2book against intrepidkarthi/orderbook

l2book was built to the feature set of
[intrepidkarthi/orderbook](https://github.com/intrepidkarthi/orderbook)
(at `3fffc25`, v0.30.0). This page compares the two at three levels, all
on one machine in one session (2026-12-26):

1. the matching engine;
2. single operations;
3. the whole venue, over TCP.

At every level the comparison uses intrepidkarthi's own harness, or a port
of it that keeps every operation the same. Their engine is written to be
safe to run in production first, and to be fast second; the
[What the numbers do not say](#what-the-numbers-do-not-say) section says
what that costs it here.

**Host:** a 2-socket 112-core x86-64 Linux host, turbo off.

- **CPU:** two sockets of 56 cores (SMT off), 125 GB, two NUMA nodes.
  Turbo is off, so every core runs at its base clock, 1.9 GHz.
  Everything below runs on one socket, memory bound to its node.
- **OS:** Linux 7.3.
- **Tuning:** CPU governor and energy preference `performance`, idle
  states deeper than C1E disabled (and every idle state off on the
  measured cores for the length of a run), transparent huge pages
  `madvise`, NUMA balancing off. Other benchmarks ran on other cores of
  the host at the same time, each pinned to its own, so the socket's
  cache and memory bandwidth were shared.
- **The timer tick:** each core takes a timer interrupt 1,000 times a
  second. A loop that only reads the clock, pinned to the core the
  engine sections use, sees about 1,100 gaps a second of about 6 us each.
  A timed operation of about 100 ns lands on one roughly once in every
  7,000 to 10,000, so on this host the tick sets most of the p99.99
  figures of sections 1 and 2.
- **Compilers:** gcc 14.2 (l2book, `-O3`), g++ 15.3 (CppTrader), Go
  1.26.10, Rust 1.95.0.
- **Code:** libxtc 2026.12.25 (`6432432d`) and this example as of the
  change that carries these numbers.

Each engine runs pinned to one core. Two earlier runs of the same
comparison, on a one-socket 48-core host (2026-11-04) and on a
two-socket 64-core host (2026-11-05), gave the same ranking at every
level. Their clocks were faster, so their absolute figures were lower
(l2book's replay 2.76 ms and 3.85 ms, theirs 9.60 ms and 13.67 ms).

## 1. The engine: one tape, one digest

intrepidkarthi's [cross-engine harness](https://github.com/intrepidkarthi/orderbook/blob/main/docs/CROSS-ENGINE.md)
replays a 50,000-command tape (`bench-basic-v1`: limit GTC submits and
cancels) through an adapter for each engine. It then reduces each
adapter's whole output to a single checksum, their OBDG "core digest",
built from:

- every command's accepted/refused flag;
- every trade;
- the final book.

All engines go through one encoder. An engine is timed only if its digest
matches. The timed region is the replay loop alone.

l2book joins through `l2book-xeng` (`xeng.c`), which follows the same
rules as their adapters.

Results: 21 rounds, interleaved, with the engine order rotated each round.

| engine | language | core digest | median replay | fastest | slowest |
|---|---|---|--:|--:|--:|
| **l2book** | C | agrees | **5.09 ms** | 5.03 | 5.29 |
| [CppTrader](https://github.com/chronoxor/CppTrader) | C++ | agrees | 7.34 ms | 7.31 | 7.40 |
| [geseq/orderbook](https://github.com/geseq/orderbook) | Go | agrees | 15.05 ms | 14.27 | 23.34 |
| intrepidkarthi/orderbook | Go | agrees | 21.73 ms | 20.80 | 23.04 |
| [OrderBook-rs](https://github.com/joaquinbejar/OrderBook-rs) | Rust | agrees | 96.36 ms | 95.81 | 107.57 |

- All five engines produce the same digest: 21,856 trades and a
  3,975-order final book.
- Per command, l2book takes 102 ns and intrepidkarthi's engine 435 ns: 4.3x.

## 2. Single operations: their latency scenarios, ported

Their `pkg/matching/latency_scenarios_test.go` and `latency_test.go` time
one operation at a time against a warm book. `bench_scenarios.c` ports
each scenario operation for operation, keeping the same:

- preload size, price formula and order sizes;
- refill rule;
- accounts;
- STP modes;
- timing: one monotonic clock pair around each call, and a nearest-rank
  quantile over the sorted samples. Theirs (`pctl`) takes
  `sorted[int(q * n)]` and `bench_scenarios` takes
  `sorted[int(q * (n-1))]`: at 200,000 samples the two pick ranks at
  most two apart.

Both sides run 200,000 operations per scenario (their
`-benchtime=200000x`), in 5 interleaved rounds. All figures are ns per
operation, median over the rounds.

| scenario | Go p50 | l2book p50 | Go p99 | l2book p99 | Go p99.9 | l2book p99.9 | Go p99.99 | l2book p99.99 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| CancelHeavy (90% cancel) | 273 | 78 | 479 | 153 | 2363 | 192 | 12487 (1) | 346 |
| AddOnly | 435 | 98 | 3582 | 209 | 11213 | 267 | 43154 | 6366 |
| CancelOnly (201k book) | 280 | 129 | 2933 | 250 | 3884 | 324 | 98022 | 7156 |
| AggressiveWalk (5-lot sweeps) | 1417 | 296 | 5387 | 479 | 12396 | 607 | 38715 | 10182 |
| Mixed 70/20/10 | 400 | 96 | 3170 | 201 | 7225 | 264 | 40352 | 1790 |
| ThinBook (see note) | 349 | 161 | 3060 | 325 | 8814 | 379 | 59077 | 8174 |
| STP Allow | 313 | 151 | 2739 | 359 | 2895 | 455 | 12772 | 8856 |
| STP CancelNewest | 197 | 102 | 261 | 279 | 368 | 354 | 10076 | 6061 |
| STP CancelOldest | 383 | 145 | 2392 | 350 | 2547 | 429 | 13282 | 9143 |
| STP CancelBoth | 259 | 141 | 2364 | 361 | 2521 | 452 | 11509 | 8950 |
| STP Decrement | 312 | 137 | 2400 | 356 | 2555 | 453 | 11719 | 8284 |

(1) Their `BenchmarkLatency_CancelHeavy` (in `latency_test.go`, not the
scenario file) reports p50, p99, p99.9 and max only. For this table one
line was added to it, `b.ReportMetric(float64(pctl(lat, 0.9999)),
"p9999-ns")`, their own `pctl` on their own samples, the same call
their other scenarios make. The 5 rounds gave 9,491-13,157 ns.

- **Medians:** l2book is 1.8x-4.8x faster.
- **Up to p99.9:** this is where the two differ most. The Go engine's
  p99 sits around 2-5 us in nearly every scenario, and its p99.9 is
  7-12 us in AddOnly, Mixed, ThinBook and AggressiveWalk (1-3
  allocations per operation) and 2.4-3.9 us in all the others but one.
  l2book allocates nothing after `book_init`: its p99 is 0.15-0.48 us
  and its p99.9 0.19-0.61 us in every scenario.
- **p99.99:** on this host the column measures the timer tick as much as
  either engine (see **The timer tick** above). l2book's 6-10 us in
  nine rows is the length of one of those gaps. 200,000 operations of
  about 100 ns are 20 ms
  of timed calls, so about 20 ticks land in them, and 20 samples is
  what lies above the p99.99 of 200,000: the two rows with the shortest
  operations (CancelHeavy and Mixed, 0.35 and 1.8 us) fall on either
  side of that from round to round. The two earlier hosts did not show
  it: there l2book's p99.99 stayed below 1.3 us in every scenario. The
  Go engine's column is 39-98 us in AddOnly, CancelOnly, AggressiveWalk,
  Mixed and ThinBook, well above the tick, and 10-13 us in the others.
- **ThinBook:** its 5,000 one-lot levels span more than l2book's
  4,096-tick price window. l2book accepts every level: the 904 above
  the window wait in its overflow store, and `bench_scenarios` prints 0
  refused.
- **What ThinBook times:** the scenario's taker is a good-till-cancelled
  buy of 10 limited at 3020, the same in their test and in this port.
  The first two take the asks at 3000-3020; every later one finds
  nothing at or below 3020 and rests as a bid. So 199,997 of the
  200,000 timed operations rest an order behind a growing queue at one
  price; they do not walk 10 levels. Both engines run the same
  operations, so the row is still like for like. For a real 10-level
  walk across all 5,000 levels, with the taker priced above the book,
  l2book takes 568 ns at the median and 0.79 us at the p99 (5 runs).
  The window then moves once every 400 walks or so, and that walk takes
  about 20 us (worst seen: 30 us).

## 3. The venue, over TCP

`e2e.c` is a single load client that speaks both venues' wire protocols:

- **l2book:** its own protocol, `PROTOCOL.md`;
- **obgw:** their gateway, SoupBinTCP framing, protocol v4.

It runs the same flow against each. Each client thread has its own
session and account, and loops: send a resting limit order and wait for
its acknowledgement, then cancel it and wait for that. A latency sample
is one round trip, from socket write to the reply being read (their
obsoak's definition).

The setup:

- **Venues:** pinned to 12 cores of one socket (memory bound to its
  node), configured as their soak runs them: per-account rate limit
  lifted, no WAL, so neither side syncs a log.
- **l2book:** 4 book shards and the default 2 session-fiber loops, plus
  rows with 1, 4, and 8 fiber loops (`--fiber-loops`).
- **Client:** pinned to 6 other cores of the same socket.
- **Rounds:** 3, interleaved across venues and client counts, each run
  20 s after a 2 s warm-up; the table shows medians.

| venue | clients | round trips/s | p50 | p99 | p99.9 | p99.99 |
|---|--:|--:|--:|--:|--:|--:|
| **l2book** | 1 | 49,360 | 19.5 us | 24.6 us | 38.9 us | 47.1 us |
| **l2book** | 4 | 164,792 | 23.6 us | 29.7 us | 45.1 us | 57.3 us |
| **l2book** | 16 | 184,545 | 73.7 us | 127 us | 131 us | 156 us |
| l2book `--spin-us 0` | 1 | 31,579 | 30.7 us | 36.9 us | 53.2 us | 59.4 us |
| l2book `--spin-us 0` | 16 | 150,095 | 94.2 us | 148 us | 172 us | 188 us |
| l2book, 1 fiber loop | 16 | 95,411 | 156 us | 221 us | 238 us | 254 us |
| l2book, 4 fiber loops | 16 | 345,466 | 34.8 us | 77.8 us | 86.0 us | 102 us |
| **l2book, 8 fiber loops** | 16 | 445,401 | 34.8 us | 49.2 us | 61.4 us | 77.8 us |
| obgw, outbound poll 20 us | 1 | 7,194 | 107 us | 1.05 ms | 1.05 ms | 1.11 ms |
| obgw, outbound poll 20 us | 4 | 21,404 | 180 us | 279 us | 328 us | 1.64 ms |
| obgw, outbound poll 20 us | 16 | 20,699 | 754 us | 852 us | 2.23 ms | 6.55 ms |
| obgw as shipped | 1 | 500 | 2.10 ms | 2.10 ms | 2.23 ms | 2.23 ms |
| obgw as shipped | 4 | 2,000 | 2.10 ms | 2.23 ms | 2.23 ms | 2.36 ms |
| obgw as shipped | 16 | 7,996 | 2.23 ms | 2.75 ms | 3.01 ms | 6.03 ms |

Measured 2026-12-26 on libxtc 2026.12.25 (`6432432d`), on the host
described at the top; obgw built from `3fffc25` with Go 1.26.10. Every
round of every cell is within 2.1% of its median for round trips per
second.

**The echo floor.** A plain blocking TCP echo of 32 bytes between two
cores of that socket takes 15.0 us (p50; p99 18.6 us; 3 runs at 66,000
round trips a second). The earlier two-socket run had the client on the
other socket, where the echo took 19.1 us, and 9.9 us within one socket
of that faster host.

**obgw as shipped.** obgw sends replies by polling each session's outbound
stream every 2 ms (`followStream`, `cmd/obgw/server.go`; their SOAK.md
mentions it). So every round trip takes at least 2 ms, and a closed-loop
client gets exactly 500 round trips per second.

**obgw with a 20 us poll.** For a fairer comparison of the rest of the
path, the second obgw build sets that poll to 20 us. It is the only line
changed. The remaining differences:

- **One client:** p50 is 107 us against l2book's 19.5 us, 5.5x.
- **Throughput:** 6.9x-8.9x lower than l2book at its default, and 21.5x
  lower than l2book with 8 fiber loops at 16 clients.
- **Tail:** p99 is 0.28-1.05 ms where l2book's is 25-127 us.

**l2book.** One client sees 19.5 us, of which the plain echo is 15.0 us,
so l2book's own share of a round trip is about 4.5 us. That share is:

- decode;
- the hop from the session fiber to the book's shard over a ring (about
  1 us at the median to a spinning shard, as the venue's own `/stats`
  reports it);
- matching (0.13 us);
- the hop back;
- encode.

The session fiber does not park between sending a command and writing
its report: it looks for the report, yielding to its loop's other
sessions, for up to `--spin-us`. Before it did that it parked on its
socket at once and the book's thread had to wake the loop with a system
call. The two builds interleaved, with 4 fiber loops and 16 symbols,
gave one client a p50 of 26.1 us before and 20.0 us after.

**More clients.** The session fibers run on an `xtc_exec` of their own
(`--fiber-loops`, default 2), each connection pinned to one loop. With
16 clients, 1, 2, 4, and 8 fiber loops give 95k, 185k, 345k, and 445k
round trips/s, and the p50 falls from 156 us to 35 us. Up to 4 loops
each doubling nearly doubles the rate: a loop carries about 90,000
round trips a second (about 85,000 as the README's tables measure it,
with another client), which takes all of its thread's time, and about
two thirds of that time is the kernel's TCP path (the receives and the
send of each round trip, and the loopback delivery the send runs). The
book shards are not the limit: in a separate sweep over 16 symbols, 1,
2, 4, and 8 shards carried 16 clients at the same rate to within 4%,
and a book handler takes 0.13-0.18 us at the median.

**Busy-polling.** `--spin-us 0` turns off both busy-polls: the shards'
for their next command and the sessions' for their report. That costs
11 us at the median with one client (the hop to a parked shard alone is
5.8 us), and 20 us at 16 clients.

**The far tail.** In the earlier runs each l2book row's p99.99 was
0.7-1.6 ms where its p99.9 was tens of microseconds, and the cause was
not found. It was the engine: `book_expire` and `book_cancel_all` each
walked the whole 131,072-slot order pool, 0.7 ms a walk, and the venue
calls the first on every book every 100 ms. Both walks are bounded now
(by the highest slot ever used, and by the earliest deadline), and the
p99.99 is 47-254 us in the rows above, within 1.3x of the p99.9.

## What the numbers do not say

- **What each engine pays for.** intrepidkarthi's engine stamps every
  order with the wall clock, interns account strings, and keeps
  per-account counters. Its gateway runs an admission gate, a rate
  limiter, a resumable sequenced session (SoupBinTCP) and a goroutine per
  connection, and, when asked, a fsync'd WAL with snapshots. They describe
  all of this in their docs.

  l2book's venue has no WAL, no resume, no authentication and no rate
  limit; its README says so. The engine tables (sections 1 and 2) compare
  matching cores that do comparable work per command. The venue table
  compares two programs that do different amounts of it.

- **One tape and one machine.** Section 1 ranks nothing beyond this tape,
  which is the caveat their CROSS-ENGINE.md section 1 states as well.

- **Durability is not measured.** With a WAL that fsyncs every command,
  both venues would be bound by the disk.

## Reproducing it

- **Section 1:** follow their `.github/workflows/xeng.yml`, adding
  `l2book=<l2book-xeng output>` to `xeng table`.
- **Section 2:** run `make bench_scenarios`, then
  `taskset -c N ./bench_scenarios 200000`. For their side, run
  `go test -run '^$' -bench 'BenchmarkLatency_' -benchtime 200000x -cpu 1 ./pkg/matching/`,
  after adding the one `p9999-ns` line to `BenchmarkLatency_CancelHeavy`
  (footnote 1).
- **Section 3:** `e2e.c` and the round driver are not part of the example;
  they are kept with the release notes.
