# 16_l2book -- a level-2 limit order book on libxtc

**[Live console](https://gburd.github.io/libxtc-examples/l2book/console.html)**
([landing page](https://gburd.github.io/libxtc-examples/l2book/)): this
example's engine, compiled to a 50 KB WebAssembly module, running a market
in your browser.  The console is a reproduction of
[intrepidkarthi/orderbook's console](https://intrepidkarthi.github.io/orderbook/console.html)
on this engine, with the same panels, the same noise-trader market and
the same signals and detectors, ported to C.  A seed opens the same market
on both pages, print for print (`web/README.md`).  `docker compose up`
adds the console's LIVE mode: the venue's own books (below).

A US-equities limit order book and matching venue that uses libxtc's two
concurrency models together, each where it fits:

- **Isolates for the books.**  Each symbol's book is a stackless
  `xtc_tnt` Isolate on the shard (core) the symbol hashes to.  It is the
  only writer of its book (the LMAX single-writer model: no lock on the
  match path), its handler runs one command to completion and returns, and
  it never blocks or allocates.  An Isolate is a few hundred bytes in a
  dense typed arena, dispatched in batches; the shard is the only fiber.
- **Fibers for everything that blocks.**  Each TCP order-entry session,
  each market-data subscriber, each browser (HTTP + SSE), and the flow
  generator is an `xtc_proc`: straight-line code that reads, decodes,
  sends a command to a book, and parks.  `xtc_proc_wait_fd` wakes on the
  socket *or* the fiber's mailbox, so one fiber both reads orders and
  writes back the execution reports the book sends it.

```
 TCP order entry --> session fiber --\                     +--> exec reports -> session mailbox
 market data     --> md fiber        +-- xtc_tnt_send_from --> book Isolate (1 per symbol,
 browser (SSE)   --> web fiber       |   (per-shard ring)       single writer, book.c)
 built-in flow   --> flow fiber -----/                     +--> L2 levels / trades -> md subscribers
```

The engine (`book.c`) is pure C11 with no libc beyond `mem*`, so the same
file compiles to a freestanding `wasm32` module (50 KB with the console's
market, signals and detectors, no imports): the browser console runs the
engine the venue runs.

## Features

The order surface of [intrepidkarthi/orderbook](https://github.com/intrepidkarthi/orderbook),
in C: limit, market, stop, stop-limit, trailing stop, iceberg (the refill
goes to the back of the queue), one-cancels-other, pegged to bid / ask /
mid plus an offset (priced at entry); GTC, IOC, FOK, DAY, GTD; post-only;
cancel, reduce keeping queue priority, replace losing it, cancel-all for
an account, cancel-on-disconnect; price-time FIFO or pro-rata at a level;
five self-trade-prevention modes; pre-open, continuous, halted,
cancel-only and closed sessions with a uniform-price opening auction
(maximum volume, then minimum imbalance, then nearest the reference); a
price-band circuit breaker; L2 level events, trades, and a book digest
that two equal books share.

Prices are int64 ticks (cents) and quantities int64 shares: no floating
point on the money path, no allocation after the book is created.  Any
positive whole number of ticks is a valid price; the price band is a
separate rule the venue turns on.

## Why it is fast

- **Price ladder, not a tree.**  Each side is a dense window of 4096
  levels (+-$20 at a penny tick) under a two-level bitmap: best bid and
  ask, and the next level, are a find-first-set each.
- **The window follows the book.**  A price outside the window is not
  refused.  Its level goes into a small overflow store: per side, an
  array of levels sorted by price.  The best-price search and a sweep
  fall through to it only when the window runs out on that side.  At the
  end of each command the window moves if it has to (a re-base): onto
  the whole book when every level fits in 4096 ticks, and otherwise onto
  the touch, leaving the far levels in the overflow.  A re-base copies
  the occupied levels and shifts the 64 bitmap words; orders hold prices,
  not ladder indices, so no order is touched, and L2 events carry
  prices, so nothing outside the engine can see it.  A US-equity book
  near its touch never leaves the window; there the overflow costs a few
  well-predicted tests per command (when it was added, 2026-11: about 30
  instructions more per operation on `bench_book`'s flows as they then
  were, +5.7%, with no wall-time difference that host could resolve).
  A re-base over a 5,000-level book takes about 20 us.
  The overflow is sized at `book_init` from `max_orders` (every level
  holds at least one order), so it never allocates: 40 bytes per order.
- **Pointer-free pool.**  Orders live in a fixed pool indexed by `uint32`,
  linked FIFO per level; an open-addressed id map gives O(1) cancel.
- **One writer per book, no locks.**  Cross-core traffic is one SPSC ring
  per (sender, shard), and a busy shard costs its senders no system call:
  a sender writes the wake byte only to a shard that is parking.
- **Busy-poll when idle** (`--spin-us`): a shard keeps checking its rings
  before it parks, so a burst never pays a wake.  A session that has
  just sent a command does the same for its report, yielding to its
  loop's other sessions between looks: the book answers in about a
  microsecond, and parking first would cost the book's thread a system
  call to wake the loop.

  A thread that busy-polls holds a CPU, so this pays only when every
  shard and every fiber loop has one of its own.  With fewer, the
  thread that polls is in the way of the one it is waiting for.  So the
  default follows the machine: 50 us when the process may use at least
  `--shards` + `--fiber-loops` CPUs, and 0 (park at once, and say so on
  stderr) when it may not.  The count is `xtc_ncpus()`, which follows
  an affinity mask and a container's CPU quota.  A `--spin-us` on the
  command line is used as given, whatever the count.

  What that is worth, from `l2book --bench 20000` (the default venue, 2
  shards and 2 fiber loops, with its 4 clients in the same process) held
  to a set of CPUs with `taskset`.  Measured 2026-12 on a 24-core
  x86-64 development host that had other work on it, not on the host
  of the numbers below, so read the ratios.  Round trips/s, medians of
  10 runs:

  | CPUs | before 2026-12 (shards poll, sessions park) | polling always, sessions too | the default now | `--spin-us 0` |
  |--:|--:|--:|--:|--:|
  | 1 | 21.8k | 11.9k | 49.2k | 49.1k |
  | 2 | 47.7k | 28.8k | 73.5k | 73.9k |
  | 3 | 67.9k | 91.8k | 77.6k | 76.4k |
  | 4 | 131k | 151k | 151k | 84.9k |
  | 8 | 125k | 188k | 188k | 105k |

  The first column run twice in a round differs by under 1% at 1 and 8
  CPUs, by up to 8% at 2 and 3, and by up to 23% at 4.  With 3 CPUs for
  4 threads the default gives up what polling would win there (92k
  against 78k): it counts the CPUs, not the load.  Below 4 CPUs the
  last two columns are the same configuration.

## Numbers (this host, measured; regenerate on yours)

Measured 2026-12 on libxtc 2026.12.25 (`6432432d`), on a 2-socket
112-core x86-64 Linux host, turbo off (every core at 1.9 GHz), all of it
on one socket.  Medians of 10 runs (`bench_book`) and of 5 (the venue
tables), except where a row or COMPARISON.md gives its own count.

**The bare engine**, one pinned core, `-O3`: `./bench_book 2000000 DEPTH`
holds the book at DEPTH resting orders (`make bench` is the 20,000 rows).
A flow is its share of marketable orders: cancel-heavy 2%, mixed 15%,
sweep 40%; the rest are adds and cancels.

| resting orders | flow | M ops/s | p50 | p99 | p999 |
|--:|---|--:|--:|--:|--:|
| 2,000 | cancel-heavy | 14.1 | 76 ns | 148 ns | 224 ns |
| 2,000 | mixed | 11.4 | 80 ns | 216 ns | 304 ns |
| 2,000 | sweep | 8.9 | 88 ns | 264 ns | 352 ns |
| 20,000 | cancel-heavy | 11.5 | 92 ns | 192 ns | 288 ns |
| 20,000 | mixed | 9.3 | 102 ns | 256 ns | 376 ns |
| 20,000 | sweep | 8.3 | 100 ns | 296 ns | 392 ns |
| 200,000 | cancel-heavy | 8.9 | 118 ns | 248 ns | 360 ns |
| 200,000 | mixed | 7.5 | 126 ns | 308 ns | 452 ns |
| 200,000 | sweep | 6.7 | 120 ns | 356 ns | 492 ns |

No operation does more work on a deeper book; the book's memory stops
fitting the cache.  At 200,000 orders the id map alone is 8 MB against a
2 MB L2, and a profile puts most of `book_submit`'s time in one load,
the map's first probe.  Per-operation figures include the cost of
reading the clock, about 29 ns here; the median to tail shape is the
signal.  The p9999 is not in the table because on this host it measures
the timer tick more than the engine (COMPARISON.md).  The 200,000 rows depend on what else is
using the socket's cache: two sessions hours apart differed by up to 8%.

**The venue**, `l2book --bench 300000` (4 client threads in the venue's
own process, 2 shards, 2 fiber loops, the whole process on 12 cores;
medians of 8 runs):

| what | how | result |
|---|---|---|
| round trip | 4 TCP clients, order + cancel, loopback | 161k round trips/s, p50 24.1 us, p99 30.2 us, p999 35.8 us |
| book handler | the Isolate's `book_*` call | p50 128 ns, p99 213 ns, p999 335 ns |
| session -> book hop | ingress timestamp to handler start | p50 1.03 us, p99 1.39 us (spinning shard); p50 4.2 us, p99 6.8 us with `--spin-us 0` (parked shard) |

**The venue against an outside client**, on its own cores (the venue on
12, a closed-loop client on 6 others, 16 symbols, 30 s runs; a CPU for
every thread, so the busy-polling default is on).  With 4 shards and 4
fiber loops:

| clients | round trips/s | p50 | p99 | p999 | with `--spin-us 0`: round trips/s | p50 | p99 | p999 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 49.2k | 20.0 us | 26.6 us | 43 us | 31.6k | 31.2 us | 38.4 us | 56 us |
| 4 | 188k | 20.7 us | 27.9 us | 34 us | 123k | 32.0 us | 39.9 us | 48 us |
| 16 | 334k | 37.4 us | 81.9 us | 92 us | 275k | 45.1 us | 97.3 us | 111 us |
| 64 | 335k | 178 us | 260 us | 274 us | 281k | 215 us | 311 us | 332 us |

A plain loopback TCP echo between two cores of this host is p50 15.0 us,
so at one client the venue adds 5 us to the kernel's round trip.  It
stops at about 335k round trips/s with 16 clients, and what stops it is
the session layer, not the books:

| round trips/s | 1 | 2 | 4 | 8 |
|---|--:|--:|--:|--:|
| shards (4 fiber loops, 16 clients) | 339k | 335k | 334k | 326k |
| fiber loops (4 shards, 16 clients) | 89.9k | 172k | 334k | 467k |
| fiber loops (2 shards, 64 clients) | 90.7k | 183k | 344k | 598k |

(The last row is from 3 runs, with the venue on 10 cores, one for each
of its threads at 8 loops, and the client on 9; its p50 at 8 loops is
98 us, its p99 174 us.  It may read a few percent low: it was taken
with an idle second venue on the same cores, and it is the one figure
here that the check of what that costs did not cover.)

Each fiber loop carries about 85,000 round trips a second, and at that
rate its thread has no time left.  About a quarter of it is user space
(libxtc, and the example's decode, ring push, and encode).  The rest is
the kernel: mostly TCP (the receives and the send of each round trip,
and the loopback delivery that the send itself runs), and about a tenth
of the thread's time in the runtime's own system calls (the loop's
poll, its wakes, and lock waits).  More clients on the same
loops add nothing (64 give the 335k that 16 do).  More loops do: 8 carry
6.6 times what 1 does.  One shard carries all 16 books at the full
rate: a book call is 0.13-0.18 us, and the hop to a spinning shard about
1 us (about 6 us to a parked one).  `--shards` goes to 8, the most
`xtc_tnt` runs.

None of these includes a log: there is no WAL here.

Against [intrepidkarthi/orderbook](https://github.com/intrepidkarthi/orderbook),
the engine this one takes its feature set from, on the same host
(COMPARISON.md has the method and every number):

- **Same tape, same checksum.**  On their cross-engine tape (50,000
  commands) all five engines produce the same OBDG digest.  Median
  replay time: l2book 5.09 ms, CppTrader 7.34, geseq 15.05, theirs
  21.73, OrderBook-rs 96.4.
- **Their latency scenarios, ported operation for operation.**  l2book's
  medians are 1.8x-4.8x lower.  Its p99.9 is 0.19-0.61 us across the
  scenarios; theirs is 2.4-12 us in all but one.
- **End to end over loopback TCP, one closed-loop client.**  l2book's
  p50 is 19.5 us (49k round trips/s); with 8 fiber loops and 16 clients
  it carries 445k round trips/s at a 35 us p50 (with the comparison's
  client; the client of the tables above reads 467k for the same
  venue, and the two differ by 3% to 6% either way).  Their gateway as
  shipped is 2.1 ms (500 round trips/s), because it polls each
  session's outbound stream every 2 ms.  With that poll set to 20 us it
  is 107 us.  The two venues do not do the same work per order; see
  COMPARISON.md.

## Limits

PROTOCOL.md lists what a book and a session may hold.  The 4,096 stops of
a book are not shared out among the accounts: one client can take them
all, and the venue then rejects every other client's stop on that symbol.

## Run it

```
make XTC_BUILD=../../build_unix check     # engine + console tests, venue self-test
make bench                                 # the bare engine (./bench_book OPS DEPTH)
./l2book --flow                            # venue + flow; pages on :8080
./l2book --bench 20000                     # loopback round-trip latency
make wasm WASM_CC=clang                    # web/book.wasm for the console
make check-wasm                            # book.wasm against known answers (node)
```

A running market in one command, from the libxtc checkout root:

```
docker compose -f examples/16_l2book/compose.yaml up --build
open http://127.0.0.1:8080/console.html
```

`venue` builds libxtc and the example from one tree and runs the venue
with its built-in market maker and noise flow; `flow` is `l2book-flow`, an
outside client trading through the real order-entry port.
`smoke.sh "docker compose"` (or `"podman compose"`) brings it up and
checks it: ready, every book quoted, trades rising, the landing page, the
console, book.wasm, `/symbols` and SSE served, and a restart that comes back.

The console served by the venue starts in LIVE mode (the switch in its
bar lists every symbol, and SIM): the ladder and tape are the venue's
SSE feed, "you" trades through `/order`, and the console's signal code
runs over what the venue publishes.  The spoof and flood buttons, the
seed and "your resting orders" are SIM only.  The feed is level 2 with no
order ids, and the web port has no open-orders endpoint.

## Tests

- `test_book`: 31 unit cases, two differential tests of 200,000 random
  commands each against `refbook.h` (a naive reference matcher sharing no
  code, with no price window), and a determinism check.  The first
  differential keeps prices within +-20 ticks; the second spreads them
  over +-20,000 ticks, ten windows wide, so the window moves 32,889 times
  and the overflow holds up to 26 levels, and neither may change a fill.  The unit cases include prices
  far outside the first window, a 20,000-tick trend up and back,
  intrepidkarthi's ThinBook (5,000 one-lot levels), the opening auction
  over a book wider than the window, and two books with different
  re-base histories that must emit the same events and digests.  Clean
  under ASan and UBSan.  Planted bugs each fail it: LIFO within a level,
  an iceberg refill keeping its place, stops on the wrong side, and
  `-DPLANT_REBASE_NOBITMAP` (a re-base that does not shift one bitmap
  word).
- `test_signals`: the console's market, signals and detectors against
  known answers: intrepidkarthi's own signal and surveillance test vectors,
  Go's `math/rand` golden values, their console's output for seed 1 (79
  and 1,000 steps, and a spoof / flood / "you" run with its 9 alerts), and
  a seed replay.  `check_wasm.mjs` runs the same answers against
  `book.wasm` before every Pages deploy.
- `l2book --self-test`: two TCP sessions and a market-data subscriber
  against a running venue -- rest, cross (both fills), ownership, cancel,
  level and trade on the feed, cancel-on-disconnect, a burst of 32 level
  updates that must all arrive in order, every symbol on every shard,
  and the rule for the `--spin-us` default.
- `smoke.sh`: the compose box, end to end.

## What it found in libxtc

Writing this example found two libxtc bugs, both now addressed in libxtc:
an `xtc_tnt_send` to an Isolate on another shard wrote that shard's
mailbox from the sender's thread and lost messages (fixed: per-pair
rings, and `xtc_tnt_send_from` for senders outside a handler); and a pid
was executor-relative, so a book's `xtc_send` to a fiber on a second
`xtc_exec` reached the proc with the same slot on the book's exec (fixed
in 2.2: a pid now names its loop by a process-wide id).  Until the fix
the fibers ran on one standalone loop, which capped the venue near 140k
round trips/s; they now run on an `xtc_exec` of their own
(`--fiber-loops`, default 2), each connection pinned to one loop.  With
8 fiber loops, 4 shards, and 16 clients, and the comparison's client:
445k round trips/s, p50 35 us (1, 2, and 4 loops: 95k, 185k, 345k; see
`COMPARISON.md`).

## Files

| file | what |
|---|---|
| `book.c`, `book.h` | the matching engine (pure C; native and wasm32) |
| `refbook.h`, `test_book.c` | the reference matcher and the engine tests |
| `bench_book.c`, `hist.h` | the bare-engine benchmark; a log-linear histogram |
| `venue.c`, `venue.h` | the book Isolates and the boot |
| `fibers.c` | sessions, market data, the web console, the flow, as fibers |
| `main.c` | options, `--self-test`, `--bench` |
| `flow.c` | `l2book-flow`, the outside order-flow client |
| `console.c`, `signals.c`, `gorand.c` | the console's market, signals and detectors; Go's `math/rand` |
| `test_signals.c`, `check_wasm.mjs` | their tests, native and against `book.wasm` |
| `wasm.c`, `web/` | the browser exports; the landing page and the console (`web/README.md`) |
| `PROTOCOL.md` | order entry, market data and web endpoints |
| `xeng.c` | `l2book-xeng`, the adapter for intrepidkarthi's cross-engine harness |
| `bench_scenarios.c` | their per-operation latency scenarios, ported |
| `COMPARISON.md` | the comparison with intrepidkarthi/orderbook |
| `Dockerfile`, `compose.yaml`, `smoke.sh` | the box |
