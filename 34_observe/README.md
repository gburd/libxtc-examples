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
