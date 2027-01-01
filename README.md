# libxtc-examples

Example code that uses [libxtc](https://codeberg.org/gregburd/libxtc) in a
variety of modes to demonstrate its utility, functionality, and concepts in
practice.  It ranges from 30-line teaching programs to full applications: a
SQL engine (`06_sqlxtc`), a Redis-compatible server (`05_rexis`), and a
Kafka-shaped broker (`07_kaka`).  The examples use only the public `xtc_*`
API.

## Layout and building

This repository is carried by libxtc as the git submodule `examples/`, and
that is the normal way to build it:

```
git clone --recurse-submodules https://codeberg.org/gregburd/libxtc.git
cd libxtc/dist && autoreconf -i && cd ..
mkdir build_unix && cd build_unix && ../dist/configure && make
make examples          # the teaching examples 01-04, 08, 10, 17-20
make check             # includes check-examples (the teaching examples, 12-16, 20)
make check-rexis       # 05_rexis and its test suite (not part of make check)
```

The larger examples build with their own Makefiles, against a libxtc build
tree (`XTC_BUILD`) and its headers (`XTC_INC`).  Inside the libxtc
checkout the defaults (`../../build_unix`, `../../src/inc`) work:

```
cd examples/06_sqlxtc && make XTC_BUILD=../../build_unix sqlxtc-server
```

Standalone (this repository cloned on its own), point those at an
installed or separately built libxtc:

```
make -C 06_sqlxtc XTC_BUILD=/path/to/libxtc/build_unix \
                  XTC_INC=/path/to/libxtc/src/inc sqlxtc-server
```

`06_sqlxtc/lime` is a nested submodule (the Lime parser generator), needed
only to regenerate the committed SQL parser.  Each example's tests live
next to it (`06_sqlxtc/test`, `05_rexis/test`); its benchmarks in
`06_sqlxtc/bench`.

The libxtc deterministic-simulation tier links the `06_sqlxtc` storage
engine as its durability client, so a libxtc commit pins the exact commit
of this repository it was tested with.

History: split from libxtc's `examples/` (and `test/sqlxtc`, `test/m99`,
`bench/sqlxtc`) in 2026-11 with history preserved.

| File | Demonstrates |
|---|---|
| `01_hello_async.c` | Minimal coroutine: `xtc_coro_spawn`, `xtc_yield`, `xtc_coro_join`, with every error checked.  76 lines. |
| `02_proc_pingpong.c` | Erlang-style processes: `xtc_proc_spawn`, `xtc_send`, `xtc_recv`. Bounce a counter 100 rounds. |
| `03_supervised_app.c` | OTP application: `xtc_app` with a root supervisor (`one_for_all`), two workers, restart-on-crash. |
| `04_lockmgr_demo.c` | Heavyweight lock manager: deadlock between two transactions, six times; a custom victim picker (a card from a shuffled deck, mod the number of candidates) chooses which one the detector aborts, and an `xtc_proc` deals the cards a fiber-yielding quicksort sorts. |
| `05_rexis/` | **Redis-compatible server** with hard resource budgets.  Drop-in for redis-cli. |
| `06_sqlxtc/` | **A from-scratch SQL engine on libxtc** (Lime parser + vectorized executor + B-link/buffer-pool/WAL storage), served over the Quack JSON protocol.  Multi-client; uses xtc throughout. |
| `07_kaka/` | **Kafka-shaped log broker**: partitioned, segmented append-only logs, acks after fdatasync (group commit), and durable consumer-group offsets.  See its README for the design. |
| `08_tnt/` | **The canonical echo demo for libxtc's Tina-faithful Isolate layer** (now a SUPPORTED library API: `src/orc/tnt.c`, `<xtc_tnt.h>`, `man xtc_tnt`).  Thread-per-core, shared-nothing, stackless state machines that return transitions; generational handles, drop-on-full mailboxes, stage-then-commit I/O.  TCP echo server.  See man xtc_tnt(3). |
| `09_pgmock/` | **Mock PostgreSQL backend on the xtc scheduler** (M16.1a): a postmaster proc accepts and spawns one backend xtc_proc per connection, each speaking a hand-rolled minimal PG v3 wire handshake + `SELECT 1` -- ZERO PostgreSQL source.  Proves the runtime seam (no-fork multiplexing, `WaitLatchOrSocket` -> `xtc_proc_wait_fd`) for the future PG adapter.  See its README and the docs Examples page. |
| `10_circuit_breaker.c` | **The circuit-breaker pattern as an `xtc_fsm` (gen_statem)**: CLOSED/OPEN/HALF_OPEN, tripping after N consecutive failures, failing fast while open, and half-opening after a cooldown *state timeout*.  Shows `state_enter`, state timeouts, and synchronous `xtc_fsm_call`/`xtc_fsm_reply` -- the three things hand-rolled breakers get wrong. |
| `11_lorb/` | **A limit order book / matching engine** ported from C++ to C on libxtc: price-time (FIFO) priority, partial fills, and Market/Limit/Stop/Stop-Limit orders (add/cancel/modify).  AVL price-level trees + intrusive FIFO order lists, with `xtc_chash` for the id/price maps and `xtc_slab` for the order/level pools.  Ships a generate-and-process benchmark (throughput + p50/p99/p999), a ported unit-test suite, and a differential test against a reference matcher.  2.48 M orders/s through the engine on one core of a 2-socket 112-core x86-64 host, turbo off (measured 2026-12 on libxtc 2026.12.25).  See its README. |
| `12_continuous_batching/` | **Continuous numerical batching**: shared coefficient setup, variable-length requests, bounded admission, cancellation and BLOCKED/resume. Compares static cohorts with continuous refill under default or batch-aware scheduling; two groups plus a heartbeat. Requires `--enable-sched-policy`; root `make check` runs its self-test in an enabled build. |
| `13_gpu_batching/` | **Async batching on a GPU** (OpenCL Mandelbrot tiles): `xtc_batch_create_async`, the submit/collect split and the FUTURE exec kind, with one persistent waiter thread per device.  A deterministic CPU backend needs no GPU; `--self-test` runs it.  Requires `--enable-sched-policy`.  See its README. |
| `14_hetero_batching/` | **A GPU (OpenCL) and an NPU (Level Zero) fed at once**, one batch group per loop, through the same FUTURE bridge.  The fake backend and `--self-test` need no device.  Requires `--enable-sched-policy`.  See its README. |
| `16_l2book/` | **A level-2 limit order book venue using Isolates and fibers together**: one stackless `xtc_tnt` Isolate per symbol owns its book (single writer, no lock on the match path); supervised fibers run TCP order entry, market data, an HTTP + SSE console and the flow.  The engine is pure C and also compiles to a 50 KB wasm32 module the browser console runs.  The full order surface of intrepidkarthi/orderbook (stops, iceberg, OCO, pegged, STP, auction, ...); `docker compose up` gives a running market.  11.5 M ops/s bare engine on a cancel-heavy flow over a 20,000-order book, and 334k round trips/s over loopback TCP from 16 clients, on a 2-socket 112-core x86-64 host, turbo off (measured 2026-12 on libxtc 2026.12.25); see its README. |
| `15_usdt/` | **A lock convoy and a lost reply, to find with the USDT probes** (`man xtc_usdt`): eight fibers sleep while holding one `xtc_amutex` (`convoy`), the same work done right (`fixed`), and a server that drops one reply in ten (`lostwake`).  Every mode exits 0; the bugs show only as time.  `tools/dtrace/xtc_lock_contention.d` and `xtc_park_latency.d` find them.  `make check` runs all three.  See its README and `docs/guide/12-tracing.md`. |
| `17_checkout/` | **A checkout service: `xtc_saga` + `xtc_pool` + `xtc_pdict`.**  Seven orders, each a proc running a four-step saga (quote, reserve, charge, ship) over two pooled backend connections; four fail at different steps and are compensated in reverse (refund, release), and in one the refund itself fails and the order is flagged for reconciliation by hand.  The request context lives in the proc's dictionary.  Checks the ledger balances.  See its README. |
| `18_clickstream/` | **Web analytics: `xtc_stream` + `xtc_bloom` + `xtc_hll`.**  Four front-end logs, one proc per loop, each a lazy map/filter pipeline; a Bloom filter drops lines the shipper delivered twice; per-shard HyperLogLog sketches merge into the distinct-user count.  Checked against an exact oracle.  See its README. |
| `19_edgeacl/` | **An edge gateway's IP access table: `xtc_cskip` + `xtc_rcu` + `xtc_cfg` sessions.**  Eight sessions on four loops do floor lookups in a range table while a feed rewrites it; every live answer is checked against per-version snapshots.  Settings read through `xtc_cfg_ref`, overridden per session, changed globally at run time, and rolled back per request.  See its README. |
| `20_jobq/` | **A job queue with leases and fencing tokens, tested by its own deterministic simulation**: a supervised queue that recovers from a journal, an object store that refuses stale writes by token, four workers and a producer on four loops.  `dst.c` uses only the public `xtc_sim.h`: a seeded fault mix (latency, reordering, starvation, clock jitter, the service's own `XTC_SIM_BUGGIFY` sites), a nemesis that kills the queue and workers and cuts loops off, the invariants checked at quiescence, and every seed run twice to prove the replay.  Three planted bugs, each caught within seven seeds.  `make check` runs it (300 seeds, about 1 s).  See its README. |
| `21_logship/` | **A log shipper: the six `xtc_chan` kinds, one per hop.**  Three request handlers feed a slow collector through an mpsc queue, an mpmc free list of record buffers, a watch for the log level, a broadcast for ERROR alerts to a pager and a lagging dashboard, a demand channel whose credit paces the shipper, and a oneshot for the final report.  Says when to choose a channel over a mailbox.  See its README. |
| `22_drain/` | **A service that starts when ready and drains on shutdown: `xtc_sync` + `xtc_launch` + `xtc_dispatch`.**  A barrier of procs and an OS thread, a semaphore of database connections, a gate that refuses late requests and drains the rest, abort tokens for the grace period, a statement timeout, and the shutdown run on the loop from an operator thread.  See its README. |
| `23_quorum/` | **Quorum reads and writes composed with futures: `xtc_future` + `xtc_exec`.**  Three replicas, one per loop; writes as `when_all` with per-reply timeouts, reads as `when_any` then a `then` step with read repair, `map` to decode, and a destroyed promise for a refusal, beside a compute job sliced by the yield budget.  See its README. |
| `24_sessions/` | **A session server's processes, from birth to a stuck one: `xtc_proc` + `xtc_recovery`.**  Sessions spawned linked to a listener that traps exits, request and reply under a monitor with a receive mark, a correlated fan-out, waiting for room in a full mailbox, a contained crash whose fd, lock and memory the recovery registry releases, and a masked session stopped with `xtc_exit_pid_timeout`.  See its README. |
| `25_pageio/` | **The I/O layer under a buffer pool: `xtc_fs` direct I/O + `xtc_iosched` + `xtc_dio_sched` + `xtc_bdev`.**  A direct-I/O page file with aligned buffers, a write-behind queue, scans whose read depth a tuner sizes, one vectored read into scattered frames, and a backup image written through a block device.  See its README. |
| `26_spool/` | **A durable spool in the maildir layout: `xtc_aio` namespace calls + `xtc_fs_watch`.**  Deliveries written in `tmp/`, synced, renamed into `new/`, and the directory synced, so they survive a crash; a consumer that wakes on a watch; `XTC_FS_NOFOLLOW` keeping a planted symlink out.  See its README. |
| `27_tenants/` | **Every byte accounted for, per tenant and per request: `xtc_mctx` + `xtc_res` + `xtc_slab` + `xtc_alloc_audit`.**  A memory context per request under a per-tenant budget, a session table of slab offsets, a shared rollup in an arena group discarded when a worker wedges, API keys behind a protection key, and the allocation auditor over every proc.  See its README. |
| `28_inventory/` | **One concurrency control per kind of data: `xtc_lockmgr` + `xtc_lrlock` + `xtc_lwlock` + `xtc_rcu`.**  Stock rows under a lock manager (intent locks, an all-or-none vector request, an upgrade bounded by a locker deadline, a deadlock the store detects itself, failchk); prices read by every order under a left-right lock whose readers never wait; statistics under an lwlock; a dashboard and receipts published through two RCU domains.  See its README. |
| `29_tlsfront/` | **A TLS front end: tenants by SNI, client certificates, resumption.**  Three tenants on one port, each with its own certificate (`xtc_tls_ctx_set_sni_cb`); an operators' tenant that asks for a client certificate and names the caller from it; ALPN; channel binding; a handshake deadline; two instances that share session-ticket keys and rotate them; one port that serves plaintext or TLS through a custom transport.  Makes its certificates at run time.  See its README. |
| `30_sandbox/` | **Untrusted work in child processes.**  `sandbox`: a parser pool of forked `xtc_osproc` workers that survives a parser that crashes or hangs; an external tool run as an exec'd child; a thumbnailer that is a libxtc program of its own (`xtc_xproc`), sent images by descriptor; a renderer process tied to its session.  `ocrd`: an OCR engine as a supervised child process (`xtc_xproc_child_body`), restarted after a crash and drained with `xtc_app_shutdown`, its answers taken by a router that learns each incarnation's pid as it starts (`notify_up`).  See its README. |
| `31_discod/` | **A service-discovery daemon**: UDP heartbeats, an instance per proc with a lease in the registry (`XTC_REG_DUP`, `XTC_REG_MONITOR`, the reaper), a UNIX control socket that authorizes by the peer's kernel credentials, health checks that resolve and dial under a deadline, and load balancers that watch a service through a process group.  See its README. |
| `32_relay/` | **A log relay on raw `xtc_io`, polled once per frame of the host program's own loop**: per-producer registrations tagged with their record, a chatty producer paused for a frame with `xtc_io_mod_fd`, a stop requested from another thread with `xtc_io_wakeup`, spool appends through `xtc_io_aio_submit` where the backend completes file I/O; then forwarding upstream with a credit window, a pull stream over a demand channel, owned casts with a dtor, and a cancellable flush.  See its README. |
| `33_confd/` | **A server's settings, PostgreSQL style: `xtc_cfg` + `xtc_runtime` + `xtc_log`.**  Typed settings loaded from a conf file (bad lines skipped), two client sessions with SET, BEGIN, COMMIT, ROLLBACK, RESET and SHOW with sources, SET GLOBAL, reload on SIGHUP, restart-only settings fed to the runtime knobs and refused on reload, the log floor following `log_min_messages`, and a per-client leak check.  See its README. |
| `34_observe/` | **A small service, instrumented: `xtc_stats` families + `xtc_tail` + `xtc_trace`.**  Latency histograms by route and queue gauges by worker, read back as an exporter would; the slow request's timeline from the event ring; its causal chain followed by HLC cause links; the admin view of the loop; a report on an `xtc_par` pool.  See its README. |
| `35_kvlog/` | **A crash-safe key-value log and how to test it: `xtc_aio` + `xtc_inject` + `xtc_sim`.**  An injection test stops a put between its write and its fsync and fails an fsync; a deterministic simulation crashes two writers at seeded points under latency, torn writes, ENOSPC, stale reads and EIO, applies the power cut, recovers, and replays every seed.  Three planted bugs, each caught within 8 seeds.  See its README. |
| `36_compute/` | **Placing CPU and device work next to a loop: `xtc_preempt` + `xtc_thread` + `xtc_accel` + `xtc_batch` + `xtc_sched`.**  One workload placed five ways (preempted on the loop, involuntarily preempted, a pinned thread behind a fence, the blocking pool, a device); an inference-style scheduler that admits requests to a device budget from another loop and preempts the youngest; and a DST of a real compute thread.  See its README. |

## What each example proves

**01** -- the core async/await contract works end-to-end with a real
loop, single fiber, single yield.

**02** -- message passing across processes; the messaging API is
sufficient to build request/reply RPC patterns; sender pid is encoded
in the payload by user-space (no implicit reply-to).

**03** -- the M10/M10.5 supervisor stack composes: app owns loop +
registry + root sup; sup owns children with restart policy; an
external watcher proc can request orderly shutdown via `xtc_app_stop`.

**04** -- the M13c lock manager detects real deadlocks
(circular wait), aborts a victim per policy, and surfaces stats.

**10** -- the L4 gen_statem (`xtc_fsm`) is enough to express a real
protective control machine.  The circuit breaker leans on all three
gen_statem features: the OPEN cooldown is a *state timeout* (armed in
one place), the CLOSED/OPEN/HALF_OPEN transitions each run `enter()`,
and "may I proceed?" is a synchronous `xtc_fsm_call` answered by
`xtc_fsm_reply`.  Note the subtlety the example calls out: a real event
cancels a pending state timeout, so a fail-fast query while OPEN must
re-arm the cooldown -- exactly the gen_statem trap.

**05** -- the flagship demonstration: a Redis-compatible server
implementing RESP2/RESP3 protocol with hard resource budgets
enforced via `xtc_res`. Demonstrates the full xtc API surface:
`xtc_loop`, `xtc_proc`, `xtc_exec`, `xtc_lrlock`, `xtc_arwlock`, `xtc_res`,
`xtc_log`, `xtc_stats`, `xtc_pg`, `xtc_app`, `xtc_supervisor`, and `xtc_inject`.
Supports 37 Redis commands including strings, lists, hashes, and pub/sub.

**11** -- a matching engine is a realistic non-actor workload for the
map/pool primitives: `xtc_chash` as the order/price index (with the
required `xtc_rcu` read-side bracket on every lookup) and `xtc_slab`
as the order/level pools.  It also shows the discipline of porting a
reference C++ data structure faithfully while fixing its latent
AVL-delete and book-edge bugs, proven by an invariant fuzzer (30 seeds
x 2M ops) and clean ASan/UBSan runs where the stock C++ original
crashes.

**20** -- an application can be tested the way libxtc tests itself.  The
same service code runs on real threads (`main.c`) and under the
simulator (`dst.c`), and the simulator finds what a stress test cannot
replay: a stale lease holder's write after a newer one, an acknowledged
job lost to a crash, a shutdown that waits on a lost message.  Each
failure comes with the seed that replays it.

**12** -- batch membership and scheduling policy are separate controls.
The same unsigned vector kernel runs in all four mode/policy combinations;
its self-test checks exact scalar results and that a late short request
finishes before the original long one only under continuous admission.
See [the example README](12_continuous_batching/README.md). In a
`--enable-sched-policy` build, root `make check` runs its self-test; a
default build skips it explicitly.

**17** -- a saga is the right shape for a checkout that spans systems
with no shared transaction: each step's undo is plain C next to the step,
and `xtc_saga_run` unwinds exactly the completed prefix, newest first.
The pool is the concurrency limit (orders park, the loop does not), and
the per-process dictionary carries the request's context to code that
cannot take it as an argument.

**18** -- the probabilistic structures pay off where an exact answer
needs shared, growing state: the Bloom filter deduplicates in fixed
memory and never lets a repeat through, and per-shard HyperLogLog sketches
merge exactly, so shards share nothing while they run.  The stream
combinators make the pipeline a chain of one-job functions.

**19** -- an ordered map answers the range question a hash table cannot,
and RCU lets every loop read it while a writer changes it, with the
writer retiring what it replaced.  The settings layer gives each session
its own view of a global knob, transactional per-request overrides, and
source precedence, the shape PostgreSQL's GUCs need.

## Building

The Makefile target `examples` is built by:

```
make 01_hello 02_pingpong 03_supervised_app 04_lockmgr_demo 10_circuit_breaker
make tnt_echo 17_checkout 18_clickstream 19_edgeacl 20_jobq
```

The other examples build with their own Makefiles (`cd 05_rexis && make`).
Each binary links statically against `libxtc.a` and pthread.
