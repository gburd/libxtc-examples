# 36_compute -- placing CPU and device work next to a loop

A loop runs many fibers on one thread, so a fiber that computes for
milliseconds holds all of them up.  `offload.c` places one kind of
work (a checksum over a large buffer) four ways, each the right choice
somewhere, and checks each one; then it gives the server's file reads
loops of their own, each with the file-I/O policy that suits it.

```sh
make XTC_BUILD=../../build_unix test       # from this directory
./offload -v                               # also: ticks, the pinned CPU, devices
```

## 1. On the loop, preempted

The cheapest placement: the work stays on the loop, and yields often
enough that the loop's other fibers keep running.  `xtc_preempt_arm`
starts a per-thread CPU-time timer (2 ms here); the compute loop calls
`xtc_preempt_tick_pending` between chunks and yields when a tick is due.
`xtc_preempt_ticks` counts the ticks, `xtc_preempt_disarm` stops the
timer, and `xtc_preempt_supported` says whether the platform has the
timer at all (without it the program yields every chunk).  The check:
an echo fiber on the same loop ran while the compute ran.  The work
still shares the loop's core, which is the cost.

## 1b. On the loop, never yielding

Code that cannot be edited to ask for ticks (a third-party inner loop)
can still be preempted where the platform supports it.  With
involuntary preemption on (`xtc_runtime_set_preempt_involuntary(1)`), a
tick yields the fiber at the instruction it interrupted, but only
inside code the program vouches for: a function marked
`XTC_PREEMPTIBLE`, or a range added with `xtc_preempt_region_add` (a JIT
adds the buffer it emits code into).  Never inside libc or libxtc,
whose per-thread state a loop-mate would disturb.  The program marks its
inner loop and checks that the echo fiber ran while it spun.  Without
the mark, in this statically linked binary, the loop is never
preempted and the echo fiber runs once: the mark is what makes it
safe, and what makes it work.

`xtc_preempt_involuntary_supported` says whether the build and platform
can (Linux x86-64 and aarch64).  A sanitizer build skips the section,
as libxtc's own tests do: the redirect rewrites a signal frame, which
a sanitizer's signal bookkeeping does not expect.  Elsewhere the
section prints that it was skipped, and `make test` allows that.

## 2. On a pinned compute thread, behind a fence

A plain OS thread placed on its own CPU.  `xtc_thread_spawn` starts it
the way libxtc starts its own pool threads: named, registered as a
plain thread (`xtc_thread_register`: its sends and the tail ring carry
the name), and with the synchronous fault signals open, so a fault in
the checksum reaches the crash handler instead of killing the process
with no dump; `xtc_thread_join` waits for it.  The thread then places
itself, because each placement call is a request it can do without:
put in the spawn's options (`cpus`, `sched`, `qos`), a refusal would
fail the spawn instead.  `xtc_topology` lists the CPUs
this process may use, `xtc_thread_set_cpus` pins to one, and
`xtc_thread_set_qos(XTC_QOS_PERFORMANCE)` asks the system not to
throttle it where the platform has a per-thread class (Windows and
macOS; elsewhere it is `XTC_E_NOSYS` and pinning is the placement).
Under a CPU quota smaller than that list (`xtc_cpu_quota`: a container
given 4 CPUs of time on a 48-CPU host) the thread stays unpinned, since
the kernel may run it on any listed CPU and a pin only removes choices.
The thread waits for work and for the stop signal in one call,
`xtc_thrd_wait` over a pipe and an `xtc_notify`, and completes each job
by writing a second pipe, the shape of a device's completion fence.
The submitting fiber parks on that fence with `xtc_accel_wait_fence`,
which holds no thread while it waits.  Where libxtc has no accelerator
support (macOS and Windows) that call is `XTC_E_NOSYS`, and since this
fence is a pipe the fiber parks on it with `xtc_proc_wait_fd` instead.

## 3. On the blocking pool

A library that offers only a blocking call goes through
`xtc_accel_run_blocking`: one pool thread runs it, the fiber parks, and
the call's return value comes back to the fiber.  Prefer a fence when
there is one; this holds a pool thread for the whole call.

The pool's threads run anywhere by default, including on the compute
thread's CPU.  `xtc_runtime_set_blocking_cpus` gives them a set (every
usable CPU but the compute thread's here), which each pool thread pins
itself to as it starts; it must come before the pool's first use, and
`xtc_runtime_get_blocking_cpus` reads it back.  A server uses the same
call to keep its offloads off the cores its loops are pinned to
(`xtc_exec_opts_t.cpus`).  Under a CPU quota or with one usable CPU
the pool stays unpinned, as the compute thread does.

The job is CPU-bound, so the pool also runs under the BATCH scheduling
policy (`xtc_runtime_set_blocking_sched`, read back with
`xtc_runtime_get_blocking_sched`), and the compute thread of placement
2 takes the same with `xtc_thread_set_sched`: a BATCH thread keeps its
share of the CPU but does not preempt a running thread when it wakes.
`XTC_THREAD_SCHED_IDLE` yields more (it runs only on CPU time nothing
else wants), which suits a batch pool on a server's cores but would leave
this job waiting on a busy host.  Both are Linux policies; elsewhere
the calls are `XTC_E_NOSYS` and the program goes on without them.

The pool's throughput follows its thread count for as long as every
thread has a core.  Eighteen fibers on one loop, each making 100
blocking calls of 1.7 ms of checksum, completed 599 calls a second with
one pool thread (`xtc_runtime_set_blocking_threads`), 2,398 with 4,
4,780 with 8, 9,490 with 16, and 10,040 with 17.  An 18th pool thread
on the same 18 cores, which with the loop's makes 19 threads, cost
about 9%: 9,100 calls a second.  In three runs each, a 9th pool thread
on 9 cores cost 7%, and a 5th on 5 cores cost nothing.  (A 2-socket
112-core x86-64 Linux host, turbo off, 2026-12.)

## 4. On a device

`xtc_accel_probe` lists the GPUs and NPUs present (none is not an
error).  A real device completes through a sync_file fence, the same
`xtc_accel_wait_fence` as placement 2; 13_gpu_batching and
14_hetero_batching drive real ones.

## 5. File reads, a policy per loop

A server's file reads go to loops of their own, and each loop gets the
file-I/O policy that suits what it reads.  The program reads one file
over and over on a hot loop and another once on a cold loop, while a
front loop, standing for the server's socket and mailbox loops, keeps
the defaults.

- The cold loop serves an archive read long after it was written.  On
  io_uring a buffered read that misses the page cache waits for the
  device on the submitting thread, so the loop runs nothing else until
  it returns.  `xtc_loop_set_aio_offload(loop, 1)` sends that loop's
  `xtc_aio_*` file calls to the blocking pool, where a pool thread waits
  instead.  A direct read does not have the problem, and a warm read
  is many times faster on the native engine than on the pool, which is
  why the library cannot decide it: only the program knows whether its
  file is cold.
- The hot loop serves cached data in large reads, four at a time.  On
  io_uring such reads go to the ring's io-wq workers, and
  `xtc_loop_set_iowq_workers(loop, 8, 0)` gives this one loop a cap of
  8 bounded workers.  The process-wide `xtc_runtime_set_iowq_workers`
  is read when a ring is created, so changing it around one loop would
  also change any ring another thread creates meanwhile.  The cap is
  about placement and thread count: on a device a few workers already
  saturate, it buys no throughput.

Both are set before `xtc_exec_run`, through `xtc_exec_loop(exec, i)`,
and read back afterwards with `xtc_loop_get_aio_offload` and
`xtc_loop_get_iowq_workers` (an untouched loop reports the process
default).  Where the backend has no io-wq (every one but io_uring) the
cap is `XTC_E_NOSYS`, still recorded so it reads back; `-v` says which
happened.  The files here were just written, so both are cached, and
the setting changes only who waits; every chunk is checked.

The printed output is the same on every host: tick counts, the pinned
CPU, the device list, and whether the io-wq cap reached a ring print
only with `-v`.

## Admitting work to a device budget: batch.c

`batch.c` is the scheduler of an inference server, in miniature.  Two
devices, each with 8 units of memory, and one batch group per device
(`xtc_batch_create_async`), each on its own loop.  A request is 40
steps of device work (a 0.2 ms iteration on the blocking pool stands in
for a kernel launch), and the memory it holds grows a unit every 8
steps, as a decoding sequence's cache does.

- A front-end loop that owns neither group hands each request in
  across loops (`xtc_batch_post`, with a back-off on
  `XTC_E_AGAIN`: there is no blocking submit) to the group its key
  routes to (`xtc_batch_router_create`, `xtc_batch_route`): a key always
  reaches the same device, which keeps its cache warm.
  `xtc_batch_loop_for_device` would place each group on the loop
  nearest its device; with no device present it answers loop 0, and the
  program keeps one loop per device.
- When a growth does not fit (`xtc_batch_recharge` returns
  `XTC_E_AGAIN`), the collect takes back the youngest member
  (`xtc_batch_preempt`): its units free at once, it drops its state, and
  it waits first in line to start over with one unit.  A growing request
  that is itself the youngest waits for room instead, since two that
  could take each other back would recompute each other forever.  The
  oldest keep running and the youngest are recomputed, which is vLLM's
  policy.
- The front end changes requests while they run, from its own loop.  It
  plans growths as a scheduler's planner does: it reads the device's
  free units once (`xtc_batch_get_free_units`, callable from any thread)
  and counts them down as it plans, and a growth they do not cover takes
  another request back in the same all-or-nothing call
  (`xtc_batch_post_change`), so the growth uses the room that frees.  It
  grows one request into every free unit, and then by one unit more,
  which takes the other back: both forms of the call run.  The read is a
  snapshot, so a growth that no longer fits when the engine applies it
  goes to `charge_refused`.  It
  preempts one and recharges it smaller (`xtc_batch_post_preempt`,
  `xtc_batch_post_recharge`); it cancels one (`xtc_batch_post_cancel`,
  outcome `XTC_E_ABORTED`); and it resumes one that a step had BLOCKED
  waiting for input
  (`xtc_batch_post_resume`).  The engine applies cross-loop changes at its
  next iteration boundary, in the order they were made.  A recharge it
  cannot fit is reported to the group's `charge_refused` callback.
- Each device loop runs a scheduling policy (`xtc_sched_policy_set`)
  that prefers a lane with batch members ready; `xtc_sched_get_stats`
  counts its choices, and `xtc_batch_get_async_stats` the cross-loop
  hand-ins.

It needs a libxtc configured `--enable-sched-policy`; elsewhere the
batch calls return `XTC_E_NOSYS` and the program says so and exits 0.
How many preemptions happen depends on the timing, so `-v` prints the
counters and the checked output does not.

## Testing it under the simulator: dst.c

A simulation runs every loop on one thread against a virtual clock, so
a real thread doing work (offload.c's compute thread, a GPU runtime's
callback thread) is outside it.  `dst.c` brings that work in without
letting the thread's real timing leak into the run:

- `xtc_sim_external_begin`, called on the fiber that hands a job to the
  thread, fixes when the completion is delivered: now plus a seeded
  delay.  The thread calls `xtc_sim_external_complete` when it is done;
  at the due time the simulator waits for that, in real time, and runs
  the delivery function, which sends the answer to the fiber.  Lane 0
  keeps deliveries in submission order, as a device queue would.
  Outside a run, begin stores NULL and complete delivers at once, so the
  compute thread's code is the production code.
- `xtc_sim_fd_ready_at` makes a pipe the run owns ready at a seeded
  virtual time (`xtc_sim_rand`): a simulated device's fence, which the
  fiber waits on with `xtc_accel_wait_fence`, as on a real sync_file.
- A nemesis cuts the network from the submitter's loop to the
  monitor's for a seeded window (`xtc_sim_partition_set`); a forward
  then fails with `XTC_E_AGAIN`, and the submitter keeps it and resends
  until it gets through.

Checked per seed: every job answered exactly once, lane 0 in order,
every forward at the monitor, and the second run of the seed identical.
The resend loop has a deadline, and before any run the harness checks
it by moving the virtual clock by hand: `xtc_sim_clock_enable` makes
`xtc_clock_mono` read it, `xtc_sim_clock_advance` moves it past the
deadline, `xtc_sim_clock_set` puts it back, and `xtc_sim_clock_disable`
returns the real clock.  No waiting, and the check is exact.

Planted bug 1 drops the lane; `make check-plant` requires the order
check to fail, and it does at seed 1.

```sh
make XTC_BUILD=../../build_unix XTC_SIM_BUILD=../../build_sim test
```
