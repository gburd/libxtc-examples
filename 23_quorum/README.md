# 23_quorum -- quorum reads and writes composed with futures

`quorum.c` runs three replicas of a small key-value store on three loops
of one `xtc_exec`, one replica proc per loop, and a coordinator on a
fourth loop that serves a script of reads and writes.  Every request to a
replica is a future, and the coordinator composes them.  Beside them a
checksum job, a long loop with no park in it, shares the loops without
starving the replicas.

```sh
make 23_quorum && ./23_quorum              # from a libxtc build tree
make XTC_BUILD=../../build_unix test       # from this directory
```

```
put k1=201 v2, 5 ms: resource temporarily unavailable, the slow replica did not answer in time
put k2=300 v1, 50 ms: operation aborted, replica 0 was down
get k2: 300, read repair wrote 1 replica
```

Replica 2 answers after 20 ms by design, so a write that allows 5 ms
times out; replica 0 is told to go down for one write and refuses it.
The output is the same every run (`expected.txt`); figures that depend on
timing (how often the checksum yielded, the class's virtual runtime) are
checked, not printed.

## A request is a future

The coordinator makes a promise/future pair (`xtc_future_create`), puts
the promise in the request, and sends it.  The replica owns the promise
from then on.  It sets it with the answer (`xtc_promise_set`), or, when it
is down, destroys it (`xtc_promise_destroy`), and the future completes
with `XTC_E_ABORTED`.  A replica that refuses a request can never leave
the coordinator waiting.

Why not a reply message and `xtc_recv`?  A future can be composed: "the
first of these three", "all of these three, each within 50 ms", "when
this one arrives, start that".  A reply message has to be matched by
hand for each of those.

## The compositions

| step | combinator |
|---|---|
| a write: all replicas acknowledge | `xtc_future_when_all` |
| each acknowledgement within the write's timeout | `xtc_future_with_timeout` |
| a read: the first answer | `xtc_future_when_any` |
| when the first answer arrives, ask everyone's version | `xtc_future_then` |
| a packed (value, version) word to the value | `xtc_future_map` |
| poll for completion between other work | `xtc_future_ready` |
| wait | `xtc_future_await` |

`when_all` reports the first failure it saw: `XTC_E_AGAIN` for a timed out
acknowledgement (`xtc_err_is_timeout` is true for it), `XTC_E_ABORTED` for
a refusal.  A write that timed out has still been sent, and the slow
replica applies it when it gets to it; the program checks that it did.
A real store would roll a failed write back, or retry it with the same
version.

**A then step must not wait.**  The callback given to `xtc_future_then`
runs on the thread that completed the source future, here a replica's
loop.  It starts the next asynchronous step and returns that step's
future, and the outer future completes when that one does.  Awaiting
inside it would park the replica's loop, not the coordinator.

The read takes the first answer, then the versions of all three, reads
the value from the replica with the newest version, and writes it to any
replica behind it (the read repair).  The replica that was down for the
write of key 2 is the one it repairs.

## Sharing loops with a compute job

The checksum runs three ways: as a coroutine pinned beside the slow
replica (`xtc_exec_async_on`), as a coroutine the executor places
(`xtc_exec_async`), and as a proc in a scheduling class on the
coordinator's loop.  Nothing in its loop parks, so on its own it would
hold the loop for the whole computation.  Each loop has a yield budget
(`xtc_loop_set_yield_budget`, 200 us); the job checks it every 1024
words, with `xtc_yield_check` and an explicit `xtc_yield` in the
coroutines, with `xtc_yield_if_due` in the proc.  So the replica on the
same loop answers within a quantum.  `xtc_yield_due_count` counts how
often a task on a loop went over its budget.

`xtc_exec_class_create` gives the proc's class 100 shares on the
coordinator's loop, a tenth of the default lane's, so when both are
runnable the coordinator runs first.  `xtc_exec_class_shares`,
`_latency`, `_runs`, and `_vruntime` read the class back.  Classes apply
to procs (`xtc_proc_opts_t.sched_class`), not to coroutines.

The rest of the executor's settings, each with the reason it is set:

- `xtc_exec_set_steal_backoff(exec, 1)`: the coroutines are the only
  migratable work, so an idle loop looks for stealable work every 32 ms
  instead of every 1 ms.
- `xtc_exec_set_eager_rebalance(exec, 0)`: no cross-thread nudge per
  enqueue; the job does not need low steal latency.
- `xtc_exec_set_preempt(exec, 2 ms)`: a per-thread CPU-time tick that
  makes the yield check due even without a budget (`XTC_E_NOSYS` where
  the platform has no such timer; the budget still slices the job).
- `xtc_exec_set_stall_budget` and `xtc_loop_set_stall_cb`: report any
  single run over 500 ms to a callback instead of the log.  The checks
  require none; `xtc_loop_stall_count` reads the count.
- `xtc_exec_get_*` read the policies back.

A plain task spawned with `xtc_exec_spawn` records `xtc_shard_id`,
`xtc_shard_count`, and `xtc_exec_loop_id`: the index of the loop it ran
on, which is how shared-nothing code indexes per-loop state.
`xtc_exec_loop_stats` gives each loop's task-run and steal counts.
