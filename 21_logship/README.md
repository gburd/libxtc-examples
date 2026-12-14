# 21_logship -- a log shipper: the six channel kinds, one per hop

`logship.c` ships the log records of three request handlers to a slow
collector (the sink).  ERROR records also raise an alert that an on-call
pager and a dashboard both receive, and the first error turns on DEBUG
logging for a while so the records around an incident carry more detail.
Each hop between the stages is an `xtc_chan`, and each hop uses a
different kind, chosen for what that hop needs.

```sh
make 21_logship && ./21_logship            # from a libxtc build tree
make XTC_BUILD=../../build_unix test       # from this directory
```

| hop | kind | why this kind |
|---|---|---|
| handlers to shipper | `mpsc` | many writers, one reader, FIFO; the reader parks on its waker |
| free record buffers | `mpmc` | a pool: the handlers take, the sink gives back |
| current log level | `watch` | a reader wants the latest value, never the history |
| alerts to pager and dashboard | `broadcast` | every subscriber sees every alert; a slow one is told what it missed, and the sender never waits for it |
| shipper to sink | `demand` | the sink grants credit and the shipper sends only against it |
| sink to reporter | `oneshot` | exactly one final report |

The run is deterministic (one loop, no real I/O), so `expected.txt` is
its output and `make check` in the libxtc build tree diffs against it.
It ends with the checks: every record produced is either dropped at the
source or at the sink, each handler's records arrive in order, every
alert was paged, the dashboard saw or counted every alert, and every
record buffer is back in the pool.

## Why channels and not mailboxes

The stages wait in the two ways a channel offers.

The request handlers are coroutines (`xtc_coro_spawn`).  A handler waits
in the middle of writing a record (for a buffer, then for room in the
queue), so it calls the parking forms, `xtc_chan_mpmc_recv` and
`xtc_chan_mpsc_send` with `XTC_FOREVER`: the call parks the coroutine,
the loop runs the other stages, and the call returns when a buffer comes
back or the shipper makes room.  The code reads straight through.

Every other stage is a plain `xtc_task`: a step function the loop calls,
which returns `XTC_TASK_DONE`, `XTC_TASK_RESCHED` (run me again later), or
`XTC_TASK_PENDING` (park me until my waker fires).  A task has no stack of
its own, so it is cheaper than a coroutine, and it cannot park inside a
call.  A task that finds its channel empty takes its waker with
`xtc_task_waker`, registers it on the channel (`xtc_chan_mpsc_set_waker`,
`xtc_chan_demand_set_consumer_waker`, `xtc_chan_broadcast_recv_set_waker`,
...), and returns `XTC_TASK_PENDING`; the next send runs it again.  The
shipper holds state between its two waits (a record it could not send
yet), and a step function keeps that state in plain variables.

Neither kind has a mailbox, so the stages talk through channels.

Use an `xtc_proc` and its mailbox when the stage needs to be supervised,
linked or monitored, addressed by pid, or written as straight-line code
that blocks in `xtc_recv`.  Use channels when the stages are fixed parts
of one component, created together and torn down together, and you want
a bound on each hop and a choice of semantics per hop.  Every channel is
also safe across threads, so the same stages work when the handlers run
on other loops of an `xtc_exec`.

## What each kind shows

**mpsc: the queue with one reader.**  The handlers `xtc_chan_mpsc_try_send`
into a queue of eight.  When it is full the send returns `XTC_E_AGAIN`,
the handler counts it (`queue full` in the output), and waits for room
with `xtc_chan_mpsc_send(queue, rec, XTC_FOREVER)`: the queue's bound is
the backpressure on the handlers.  The shipper reads with
`xtc_chan_mpsc_try_recv`; when it is empty the shipper returns PENDING and
its waker, registered once with `xtc_chan_mpsc_set_waker`, brings it back
when a record arrives.  The last handler to finish calls
`xtc_chan_mpsc_shutdown`; the shipper drains what is left and then gets
`XTC_E_INVAL`, which is how a reader learns that no more is coming.
`xtc_chan_mpsc_len` gives the shipper the queue depth it reports.

**mpmc: a buffer pool.**  A record lives in one of fourteen preallocated
buffers.  The free list is an `mpmc` channel holding pointers to the free
buffers: any handler takes one with `xtc_chan_mpmc_try_recv`, and the sink
gives it back with `xtc_chan_mpmc_try_send` once the record is indexed.
An empty pool is the second kind of backpressure (`pool empty` in the
output): the handler that finds it empty waits for a buffer with
`xtc_chan_mpmc_recv(freelist, XTC_FOREVER, &v)`, and several handlers may
wait at once.  At the end `xtc_chan_mpmc_len` and a drain after
`xtc_chan_mpmc_shutdown` prove every buffer came home.

**watch: the current log level.**  `xtc_chan_watch_send` replaces the
value; `xtc_chan_watch_recv` reads the latest one.  A handler checks the
level before it takes a buffer and drops a record below it at the source.
A watch keeps no history, which is what a setting wants: a handler that
reads between two changes never needs the first one.

**broadcast: alerts to everyone who listens.**  Each subscriber
(`xtc_chan_broadcast_subscribe`) has its own cursor, and
`xtc_chan_broadcast_recv` reads the next alert it has not seen.  The ring
keeps the last eight alerts.  The pager reads every alert at once: its
waker, registered on its subscription with
`xtc_chan_broadcast_recv_set_waker`, fires on each
`xtc_chan_broadcast_send`.  The dashboard samples on a timer
(`xtc_task_park_on_timer`) and, during the outage on handler 1, falls more
than eight alerts behind: `recv` skips it to the oldest alert still in the
ring and reports how many it lost in `lagged`.  The shipper never waited
for the dashboard; that is the point of the kind.  Both subscribers
`xtc_chan_broadcast_unsubscribe` when they finish.

**demand: credit from a slow consumer.**  The sink is the slowest stage:
it indexes four records per step and then yields.  It grants credit with
`xtc_chan_demand_ask`, keeping a window of six records, and tops the
window up only when half of it is used (`xtc_chan_demand_len` plus
`xtc_chan_demand_outstanding` is the part in use).
`xtc_chan_demand_send` succeeds only against that credit, so the shipper
cannot run ahead of the sink: it holds one record and parks until the sink
asks again.  One waker serves both of the shipper's waits (the queue and
the credit), registered on each channel (`xtc_chan_mpsc_set_waker`,
`xtc_chan_demand_set_producer_waker`); whichever fires, the shipper just
tries again.  The sink parks on `xtc_chan_demand_set_consumer_waker`.  The
shipper passes the end of input on with `xtc_chan_demand_shutdown`, and
the sink drains with `xtc_chan_demand_try_recv` until `XTC_E_INVAL`.

The difference from an mpsc queue: the queue's bound is set by the
channel, the credit by the consumer.  A sink that is having a slow minute
asks for less, and the producer slows without either side choosing a
buffer size for the worst case.  `xtc_stream_from_demand` (xtc_stream(3))
builds a lazy stream on the same channel.

**oneshot: one answer.**  When the wire is closed and drained, the sink
sends its report with `xtc_chan_oneshot_send`.  The reporter registered its
waker with `xtc_chan_oneshot_set_waker` (which fires at once if the report
is already there) and reads it with `xtc_chan_oneshot_try_recv`.  A second
send would return `XTC_E_INVAL`: there is exactly one answer.

## The loop pieces it uses

- `xtc_loop_res` lends every channel the loop's resource accountant, so
  the loop's caps bound the number of channels and of queued messages.
- `xtc_coro_spawn` starts each handler and `xtc_task_spawn` each other
  stage; `xtc_task_waker` gives a task the value its channel stores;
  `xtc_waker_wake` is how one task runs another (the reporter waking the
  readers at shutdown); `xtc_yield` lets a handler give the other
  handlers a turn after each request.
- `xtc_task_park_on_timer` puts the dashboard to sleep until its next
  sample; a wake from `xtc_waker_wake` ends the park early.
- `xtc_timer_set` arms a ten-second watchdog that stops the loop if the
  pipeline wedges.  The reporter disarms it with `xtc_timer_cancel` and
  gives up the handle with `xtc_timer_detach`, so it is freed now rather
  than at `xtc_loop_destroy`.

## Not shown

The channels' cross-thread use (the same calls from other loops' threads)
and the mpsc ring's power-of-two rounding: `xtc_chan_mpsc_create(res, 8,
...)` holds eight, `xtc_chan_mpsc_create(res, 6, ...)` also holds eight.
See xtc_chan(3).
