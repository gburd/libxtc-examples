# 36_compute -- placing CPU and device work next to a loop

A loop runs many fibers on one thread, so a fiber that computes for
milliseconds holds all of them up.  `offload.c` places one kind of
work (a checksum over a large buffer) four ways, each the right choice
somewhere, and checks each one.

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

## 2. On a pinned compute thread, behind a fence

A plain OS thread placed on its own CPU: `xtc_topology` lists the CPUs
this process may use, `xtc_thread_set_cpus` pins to one, and
`xtc_thread_set_qos(XTC_QOS_PERFORMANCE)` asks the system not to
throttle it where the platform has a per-thread class (Windows and
macOS; elsewhere it is `XTC_E_NOSYS` and pinning is the placement).
The thread waits for work and for the stop signal in one call,
`xtc_thrd_wait` over a pipe and an `xtc_notify`, and completes each job
by writing a second pipe, the shape of a device's completion fence.
The submitting fiber parks on that fence with `xtc_accel_wait_fence`,
which holds no thread while it waits.

## 3. On the blocking pool

A library that offers only a blocking call goes through
`xtc_accel_run_blocking`: one pool thread runs it, the fiber parks, and
the call's return value comes back to the fiber.  Prefer a fence when
there is one; this holds a pool thread for the whole call.

## 4. On a device

`xtc_accel_probe` lists the GPUs and NPUs present (none is not an
error).  A real device completes through a sync_file fence, the same
`xtc_accel_wait_fence` as placement 2; 13_gpu_batching and
14_hetero_batching drive real ones.

The printed output is the same on every host: tick counts, the pinned
CPU, and the device list print only with `-v`.
