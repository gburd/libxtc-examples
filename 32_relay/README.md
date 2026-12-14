# 32_relay -- a log relay on xtc_io, driven by the host program's loop

`relay.c` collects log lines from several producers into a spool file and
forwards them upstream.  The collecting half uses libxtc's I/O layer
alone, polled once per frame of the host program's own loop; the
forwarding half is ordinary libxtc with a loop and procs.

```sh
make 32_relay && ./32_relay            # from a libxtc build tree
make XTC_BUILD=../../build_unix test   # from this directory
```

POSIX only (pipes).  `make check` in the libxtc build tree runs it and
compares its stdout with `expected.txt`; the backend and the spool's
write path go to stderr.

## Why xtc_io on its own

Some programs already have a main loop: a game engine, a GUI toolkit, a
plugin host, an embedded runtime.  They cannot hand control to
`xtc_loop_run`, but they can call a poller once per frame.  `xtc_io` is
the poller the loops use (io_uring, epoll, kqueue, IOCP, ...), driven by
the caller.

## The collecting half

* Each producer's pipe is registered with its producer record as the tag
  (`xtc_io_create`, `xtc_io_reg_fd`), so an event names its producer.
* A producer that sends more than four lines in one frame is paused by
  switching its interest to WRITABLE, which a pipe's read end never
  reports (`xtc_io_mod_fd`), and resumed at the next frame, so one chatty
  producer cannot starve the others.  Registrations are level-triggered,
  so nothing is lost while paused.
* A producer that closes is unregistered (`xtc_io_del_fd`).
* A control thread, not the relay's, asks for a stop with
  `xtc_io_wakeup`; the wake is an event of its own (`XTC_IO_WAKEUP`).
* Spool appends go through `xtc_io_aio_submit` and wait for the
  `XTC_IO_AIO` completion where the backend completes file I/O itself
  (io_uring, kqueue AIO, IOCP), and through `pwrite` where it answers
  `XTC_E_NOSYS` (a readiness backend).

The program reads the spool back and checks each producer's lines are in
order.

## The forwarding half

* The collector is an `xtc_svr`.  Its init arms a continuation
  (`xtc_svr_continue`) that does the slow warm-up before the first
  message, so whoever started it is not held up.
* A reader proc turns the spool into a pull stream over a one-slot demand
  channel (`xtc_stream_from_demand`, `xtc_stream_next`): a line is read
  only when the forwarder asks for one, and the reader waits for that
  ask in `xtc_chan_demand_send_timeout(..., XTC_FOREVER)`.
* Each line is a cast of the forwarder's own buffer (`xtc_svr_cast_dtor`),
  at most eight unacknowledged (`xtc_credit_acquire`; the report shows
  `xtc_credit_in_flight` and `xtc_credit_window`).  Casts sent after the
  collector was stopped come back to their dtor, which counts and frees
  them.
* The flush is a call an operator can cancel (`xtc_svr_call_abortable`
  with an abort token); the second flush stalls and the token cancels it.

## Alternatives not chosen

* **A thread running `xtc_loop_run` beside the host's loop.**  Every
  producer's event then crosses threads into the host's state, which
  needs locks the per-frame poll does not.
* **Reading the spool into memory before forwarding.**  The demand
  channel keeps one line in flight between reader and forwarder, so a
  slow upstream slows the reader instead of filling memory.
* **An unbounded number of casts.**  Without the credit window a slow
  collector's mailbox fills with lines, and its cap turns into silent
  loss for a sender that does not check.
