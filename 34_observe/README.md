# 34_observe -- a small service, instrumented

`observe.c` runs a request service on one loop (three clients, a front
end, two workers, one request in eight on a slow path) and keeps the
numbers an operator alerts on.

```sh
make XTC_BUILD=../../build_unix test       # from this directory
```

## Metrics

- `observe_in_flight`, a gauge: `xtc_gauge_add` +1 when a client sends,
  -1 when the worker replies.  At the end `xtc_gauge_read` must say 0: a
  request that never got its reply shows up here.
- `observe_request_seconds`, a labelled family of histograms with one
  child per route (`{route="get"}`, `{route="scan"}`), from
  `xtc_metric_family_hist`.  The bounds are fixed (1 to 64 ms), so a
  dashboard can key on the `le` labels; the histograms record
  nanoseconds and expose seconds through `hist_scale`.
- `observe_worker_queue`, a family of gauges, one per worker
  (`xtc_metric_family_gauge`): the front end adds one when it routes a
  request, the worker takes one off when it starts it.

Reading them back the way an exporter does: `xtc_metrics_iterate`
walks the registry (two families and a gauge), and for each route
`xtc_hist_iterate` walks the buckets, `xtc_hist_sum` gives the sum (so
the mean is the sum over the count), and `xtc_hist_quantiles` gives the
count from one merge of the per-CPU shards.  A fixed-bound histogram
keeps counts and a sum only, so its quantiles are 0: choose the
log-linear `xtc_hist_create` when the program itself needs a p99, and
fixed bounds when a dashboard computes it from the buckets.

The latencies are wall-clock, so the printed output does not show them:
it shows the request counts and how many took the slow path, and the
program checks that every slow request landed in a 4 ms or slower
bucket (a fast one queued behind a slow one may land there too).

## The timeline: xtc_tail

A histogram says a request was slow, not what happened to it.  The
service records its own events into libxtc's event ring next to the
scheduler's: `xtc_tail_app(APP_START, id)` when a worker starts a
request and `xtc_tail_app(APP_DONE, id)` when it finishes, with names
for the dial9 viewer from `xtc_tail_app_name`.  It turns on the SCHED
and APP sources with `xtc_tail_enable`, and empties the ring first with
`xtc_tail_reset`.

After the run it reads the ring with `xtc_tail_read` and checks, for
the first slow request: the worker that started it started nothing
else until it finished, and start to finish took at least the slow
service time.  Before it trusts an absence ("started nothing else") it
checks `xtc_tail_dropped` and `xtc_tail_count`: if the ring had
wrapped, a missing event would prove nothing.

`XTC_TAIL_ENABLE=all ./observe` turns on the MSG source as well, through
`xtc_tail_from_env`, the zero-code switch for a deployed binary, and
writes the ring to `observe.tail` with `xtc_tail_dump`;
`tools/xtc-tail.py observe.tail` in libxtc prints it.

Note that `XTC_TAIL_PARK` is not recorded for a park in
`xtc_proc_sleep` (xtc_tail(3) lists the parks that are: mailbox,
native aio, and `xtc_proc_wait_fd`), so the program marks the work with
its own APP events rather than looking for the worker's park.

## The causal chain: xtc_trace

With `xtc_trace_enable(1)`, every send and receive is stamped with a
hybrid logical clock, and a receive records the stamp of the send that
caused it.  `xtc_trace_dump` hands the records back in HLC order.  The
program follows the slow request by those cause links, not by who
talks to whom: client 0's eighth send to the front end, the front end's
receive whose cause is that stamp, its next send, the worker's receive
of it, and the worker's reply.  Each hop's receive must be later than
its send, and each send later than the receive before it.  The HLC
keeps that order across loops and threads, which per-event wall-clock
timestamps cannot.  `xtc_hlc_now` reads the clock; `xtc_trace_reset`
empties the ring before the run.

## The loop and the pool

A service that looks idle can be a loop that stopped polling.  An admin
process asks the runtime about every loop while the service is busy
(`xtc_inspect_loops`: the procs homed on each, the tasks it has run),
the way an admin endpoint would, and the program checks it saw the one
loop and all seven procs.

The service runs on a one-loop executor, so the same endpoint reads the
loop's own counters with `xtc_exec_loop_stats`: `busy_ns` and
`poll_wait_ns`, the loop thread's time outside and inside a blocking
poll (busy over the sum is the loop's utilization, the number to alert
on before a loop saturates), and `runq_len`, the work waiting for it.
The slow path is a call that blocks its thread, so a worker hands it to
the offload pool with `xtc_blocking_run`, and the endpoint reads the
pool with `xtc_blocking_stat`: threads, how many are busy, jobs queued,
and `queue_wait_ns`, how long jobs waited for a thread.  A slow request
whose call waited long in that queue was slow because the pool was too
small, not because the call was; the two need different fixes.  The
program checks that all nine slow calls ran on the pool and that the
loop's time only grows between the mid-run read and the end.

An exporter gets the same numbers without code:
`xtc_runtime_set_metrics(1)` makes `xtc_metrics_write_prometheus` add
the runtime's families after the program's own, one sample per live
loop (`xtc_loop_busy_seconds_total{loop="1"}` and the rest) and the
pool's (`xtc_blocking_queue_wait_seconds_total` and the rest).  The
admin endpoint renders the page the way a `/metrics` handler would and
checks both are on it.

The end-of-run report ranks every request by id, CPU work it spreads
over an `xtc_par` pool of three threads (the calling thread is worker 0).
`xtc_par_stat` counts one dispatch and one chunk per item, and
`xtc_inspect_pars` shows each worker of every live pool and how many
chunks it ran.  A pool blocks the thread that calls `xtc_par_run`, so in
a server the report runs off the loop: here it runs after the loop has
stopped.

The ranking is quadratic on purpose, and 72 items are too few to show
what the pool buys.  The same job over 20,000 items takes 293 ms on one
worker, 73.5 ms on 4, 36.8 ms on 8, and 16.4 ms on 18 (17.9 times
faster), the same whether the workers are pinned (`xtc_par_opts_t.cpus`)
or not on an otherwise idle set of cores.  At 2,000 items a dispatch is
2.2 ms on one worker and 0.13 ms on 18, 17.2 times: the hand-off to the
workers starts to show.  (A 2-socket 112-core x86-64 Linux host, turbo
off, 2026-12.)
