# 22_drain -- a service that starts when ready and drains on shutdown

`drain.c` runs a small request service from start to a clean shutdown.
It has two database connections, a config an operator can reload, and an
operator thread outside the runtime that decides when to stop.  Each
synchronization need of that life cycle uses the `xtc_sync` primitive
made for it.

```sh
make 22_drain && ./22_drain                # from a libxtc build tree
make XTC_BUILD=../../build_unix test       # from this directory
```

| need | primitive |
|---|---|
| start only when the database and the config are both ready | `xtc_barrier`, with an OS thread and two procs as its parties |
| at most two requests on the database | `xtc_sem` of two permits |
| know what is in flight, refuse new work, wait for the rest | `xtc_gate` |
| stop long work when the grace period runs out | `xtc_abort_source`, one token per report |
| bound a query | `xtc_launch` with a deadline |
| a config read by renderer threads, rewritten by the operator | `xtc_thrd_rwlock` (no fiber touches it) |
| counters shared by procs and pool threads | a recursive `xtc_amutex` |
| the operator thread waits for its cue | `xtc_notify`, created not to spin |
| run the shutdown on the loop from the operator thread | `xtc_dispatch`, awaited as a future, and cancelled |
| every blocking call on one bounded pool, the operator thread's too | `xtc_runtime_set_blocking_threads`, `xtc_blocking_run_off_loop`, `xtc_blocking_shutdown` |

The script is fixed: ten requests, the operator's shutdown command after
the eighth, two requests still waiting to be admitted when it comes.  So
the output is the same every time (`expected.txt`), and `make check` in
the libxtc build tree diffs against it:

```
request  3 report: stopped: the shutdown's grace period ran out
request  5 query : statement timeout (30 ms)
request  9 quick : refused: shutting down
request 10 report: refused: shutting down
shutdown: 1 request still running when the grace period ran out; aborted
cache warm-up: cancelled at shutdown
shutdown record: clean shutdown: config 2, 1 aborted at the grace period
```

## The start: a barrier with mixed parties

`xtc_barrier_create_opts` makes a barrier of three parties: the acceptor
proc, the database pool proc, and the operator thread.  A fiber party
parks; the operator thread is a plain OS thread, and it usually arrives
last, microseconds before the release, so `spin_ns` lets it poll that long
before it sleeps.  Nothing is admitted until all three have arrived: the
pool has posted its connections, and the operator has published the
first config.

## Admission: a gate

Every request enters the gate (`xtc_gate_enter`) when it is admitted and
leaves it (`xtc_gate_leave`) when it has answered, however it ends.  The
shutdown calls `xtc_gate_shutdown` first, so every later `enter` fails
and the request is refused at the door; then `xtc_gate_drain` waits for
the count to reach zero.  `xtc_gate_count` says how many are still in
flight when the grace period ends.  A gate counts; it does not know what
the requests are, so the service does not need a registry of them to
shut down.

## The database: a semaphore

The pool proc creates the semaphore empty and posts two permits once it
has connected (`xtc_sem_post`).  A request first tries
`xtc_sem_try_acquire`, which takes a free connection without parking,
then waits in line with `xtc_sem_acquire` and a one-second limit.  A
fiber that waits parks; the loop keeps running the others.
`xtc_sem_count` at the end proves both connections came back.

## The grace period: an abort source

Each report request holds a token (`xtc_abort_source_token`) and checks
`xtc_abort_token_is_aborted` before each page.  When the drain's grace
period runs out with work still in flight, the shutdown fires the source
(`xtc_abort_source_fire`) with a reason, and the report stops at its next
page and says why (`xtc_abort_token_reason`).  Firing reaches every token
at once and asks nothing of the work but a check at a point where
stopping is safe.  The quick requests carry no token; they finish within
the grace period anyway.

## The query's timeout: xtc_launch

A query runs its statement on a child fiber with `xtc_launch` and a 30 ms
deadline.  The statement would take a second; at the deadline the child
is killed and `xtc_launch` returns `XTC_E_AGAIN`, which the request
tests with `xtc_err_is_timeout`, as it does the drain's grace period
and the operator's hard limit: one test for a timeout whether the call
predates `XTC_E_TIMEDOUT` or not.  The connection belongs
to the parent request, which releases it as usual.

## The config: a thread reader/writer lock

Report pages are rendered on the blocking pool's threads
(`xtc_blocking_run`), and the operator thread rewrites the config.  Both
are plain threads and no fiber touches the config, so `xtc_thrd_rwlock`,
which blocks the OS thread, is the right lock.  On a loop, a lock that
blocks the thread would stall every fiber on that loop; use
`xtc_arwlock` there.  Each page checks that the two fields it read agree,
which they would not if a read saw half of a reload.

## The counters: a recursive amutex

Procs on the loop and renderer threads both update the counters.
`xtc_amutex` works in both places: a fiber that contends parks, and a
plain thread blocks.  It is created with `xtc_amutex_create_flags` and
`XTC_AMUTEX_RECURSIVE` because the snapshot holds it while calling a
helper that takes it too.

## The operator: notify and dispatch

The operator thread waits for its cue on an `xtc_notify` created with
`xtc_notify_create_opts` and `spin_ns` 0: the wait is long, so polling
would only burn a CPU.  To shut down, it cannot call the gate and the
abort source from its own thread and wait there for procs; instead it
runs `shutdown_fn` on the loop with `xtc_dispatch` and waits for the
returned future with `xtc_future_wait`, which works on a plain thread.
It keeps a ten-second hard limit; past it, `xtc_dispatch_cancel` would
cancel the shutdown itself.  When the shutdown finishes in time,
`xtc_dispatch_detach` releases the handle.

The operator also started a cache warm-up on the loop with
`xtc_dispatch` at boot.  It is not finished at shutdown, so the operator
cancels it; its future still resolves, exactly once, with
`XTC_E_ABORTED`.

## The shutdown record: the pool from a plain thread

Every blocking call of the service runs on the blocking pool, which
`xtc_runtime_set_blocking_threads(4)` fixes at four threads before its
first use, so a slow disk never has more than four of the service's
calls on it at once.  The report pages reach it from fibers with
`xtc_blocking_run`.  When the drain is done, the operator thread writes
and fsyncs a shutdown record for the next start to read.  It is a plain
OS thread, not a fiber: `xtc_blocking_run` there would run the write on
the operator thread itself, outside the pool's bound.
`xtc_blocking_run_off_loop` queues it on the pool and blocks the
operator thread until a pool thread has done it, and the call's result
comes back the same way.  It still blocks the caller for the whole
write; it moves the call onto the pool, it does not free the caller to
do other work meanwhile (only a fiber gets that).

When the loop has returned and the operator thread is joined, nothing
will block any more, so `main` calls `xtc_blocking_shutdown`, which
joins the pool's threads.  A process about to exit does not need it to
be correct; a leak checker that counts threads does, and so does an
embedder that unloads the library or starts the service again (a later
offload restarts the pool).

## Not shown

`xtc_arwlock` (the parking reader/writer lock) and plain
`xtc_barrier_create`: other examples use them (`06_sqlxtc` and
`05_rexis` the first, `19_edgeacl` the second).
