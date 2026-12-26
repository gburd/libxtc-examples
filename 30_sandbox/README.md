# 30_sandbox -- untrusted work in child processes

Two programs about running code you do not trust, or cannot stop, in an
OS process of its own, so that a crash or a hang costs one request and
not the service.

```sh
make 30_sandbox 30_ocrd && ./30_sandbox && ./30_ocrd   # from a libxtc build tree
make XTC_BUILD=../../build_unix test                   # from this directory
```

POSIX only (forked workers, descriptors over a socketpair).  `make check`
in the libxtc build tree runs both and compares their output with
`expected.txt` and `ocrd-expected.txt`.

## Why a process and not a fiber

A fiber cannot be stopped from outside while it runs C code: there is no
forcible unwind, and a fault in it corrupts the one address space every
other connection shares.  A parser that dereferences NULL on a crafted
file, or loops forever on one, takes the whole service with it.  In a
child process the same bug kills or wedges only the child.  The service
notices (the call fails or times out), reaps it, and starts another.

## sandbox.c: five ways to use a child process

**A parser pool (`xtc_osproc`, a forked worker).**
`xtc_osproc_isolated_spawn` forks a worker that runs `xtc_osproc_serve`, a
loop over framed requests on its control socket.  The service sends one
document per `xtc_osproc_call` and parks for the reply; its loop keeps
running.  A document that crashes the parser fails the call, and the
service reaps the worker and decodes the signal (`xtc_osproc_wait`).  A
document that hangs the parser runs into the call's timeout; the service
finds the worker still running (`xtc_osproc_try_wait`), kills it
(`xtc_osproc_signal`), and replaces it.  Either way, the next document
converts.

**An external tool (`xtc_osproc_spawn` with argv).**  Some formats are
converted by a program the service did not write at all.  It runs as an
exec'd child with a control socket, whose number it finds in `XTC_CTRL_FD`;
the service writes the document, half-closes, reads the result until EOF,
and treats a nonzero exit status as a failure.  The child inherits no
other descriptor of the service (the library closes every one at or above
3 before the exec).

**A worker with a runtime inside (`xtc_xproc_child_main`).**  The
archive expander waits on timers and its mailbox, so it needs a loop, but
it is still a request/reply worker.  Its `xtc_osproc_isolated_spawn` body
calls `xtc_xproc_child_main`, which stands a libxtc runtime up in the
child and delivers each frame the parent sends to the root proc's
mailbox; the root answers with `xtc_xproc_parent_send`, which the
parent's `xtc_osproc_call` reads as the reply.  `xtc_xproc_child_main`
makes the child's loop itself, so the root asks for it with
`xtc_proc_loop` (the loop the calling fiber runs on) and expands an
archive's members side by side, a helper proc each.

**A thumbnailer that is a libxtc program (`xtc_xproc`).**  The image tier
is a whole runtime in a child: its own loop, procs and mailboxes.  The
binary registers the entry (`xtc_xproc_register_entry`) and calls
`xtc_xproc_win_child_maybe` first thing in `main`, so
`xtc_xproc_spawn_entry` can re-exec it into a fresh image with no locks
inherited from the parent's threads.  Jobs are messages
(`xtc_xproc_send`); each carries its image by descriptor
(`xtc_xproc_send_fd`), an unlinked temporary file the child never sees a
name for.  Results come back the same way (`xtc_xproc_parent_send_fd`) to
the proc the service named with `xtc_xproc_recv_from`.  A received
descriptor belongs to the receiver only when it takes the message with
`xtc_recv_match_info` and a full `xtc_msg_info_t`; otherwise the library
closes it.  The monitor's DOWN (`xtc_xproc_monitor`) comes after the last
result, because both come from one sender.  The child installs the crash
handler (`xtc_crash_handler_install`) and the service asks for an end
notice (`xtc_xproc_notify_end`, decoded with `xtc_xproc_end_info`), which
comes between the last result and the DOWN.  Its point is a crash: the
kernel holds a dying process's descriptors open until its core is
written, so the DOWN of a large child that crashes can come minutes
late, while the handler closes the child's side of the channel at once
and the notice tells the service to send it nothing more.

**A renderer that lives as long as its session (`xtc_xproc_spawn` +
`xtc_xproc_link`).**  A preview session forks its renderer
(`xtc_xproc_spawn`: a function pointer, no re-exec, so it starts fast) and
links to it while trapping exits, so a renderer that aborts on a bad scene
reaches the session as an EXIT message with the signal.  The session's
`xtc_proc_at_exit` hook destroys the renderer, so a session the service
ends with `xtc_exit_pid` leaves no renderer process behind; the program
checks that the process is gone.

## ocrd.c: a child process under a supervisor

The OCR engine is a large third-party library that leaks and sometimes
crashes, so it should be restarted the way any failing child is.
`xtc_xproc_child_body` as a child spec's body makes the supervised child
a process (re-exec'd from this binary by entry name), and the supervisor's
policy (`XTC_RESTART_TRANSIENT`), restart budget and backoff apply to it
unchanged.

The client finds the engine by the spec's `reg_name` and sends pages with
`xtc_reg_send_wait`; the body forwards them to the process
(`forward = 1`), and answers arrive on the router proc named `recv_to`, a
proc that outlives every incarnation.  The router must know which
incarnation gave each answer, so that a dead engine's answered pages can
be told from the ones it took down with it.  An answer's sender names its
incarnation, but only once it has spoken; with `notify_up` the body sends
the router each incarnation's pid as it starts (`xtc_xproc_up_info`
decodes it), and with `notify_down` that pid's DOWN after its last
answer.  With `notify_end` it is also told, between the two, that the
engine has stopped answering.  The engine installs the crash handler
(`xtc_crash_handler_install`), so when it crashes that notice comes
before its dump and any core are written; the dump goes to the engine's
stderr.  So the router sees start, answers, end, DOWN, start, and counts
every answer against the engine that gave it.  A smudged page crashes
the engine (`abort()`).  A real engine's crash writes a core wherever
the core limit allows one, which is when the early notice matters; the
crashes these two programs make on purpose (the parser's, the
renderer's, the engine's) first set the child's core limit to zero, so
that running them leaves no core file behind.  The client waits for the
next incarnation with `xtc_reg_whereis_wait`, passing the dead pid so
it does not get the old one back, and the last page goes through.  Then
an operator thread drains the service with `xtc_app_shutdown`: the body
forwards `XTC_APP_SHUTDOWN_MSG` to the engine, the engine returns, and
the drain report shows nothing forced and nothing surviving.  The
supervisor's counters come from `xtc_app_supervisor`
(`xtc_sup_n_children`, `_n_alive`, `_n_restarts`, `_alive`,
`_child_restarts`).

## Design choices

* **`xtc_osproc` for a request/reply worker, `xtc_xproc` for a runtime.**
  A parser that maps one input to one output needs nothing more than
  framed calls on a socket.  A tier that runs its own procs, receives
  messages and descriptors, and should be monitored like a proc gets the
  cross-process process model.
* **Re-exec by entry name where the parent has threads.**  A fork of a
  threaded process copies only the calling thread, and a lock another
  thread held stays locked in the child forever.
  `xtc_xproc_spawn_entry` and the supervised body re-exec a fresh image;
  `xtc_xproc_spawn` (fork only) is used only for the fast-starting
  renderer.
* **Descriptors, not paths, for the data.**  The child never learns a
  file name, so it cannot open anything else under that directory, and the
  temporary files are unlinked before anyone else can open them.
* **The session cleans up after itself.**  The at-exit hook runs on every
  end of the session proc, including a kill.  Note that the link alone
  does not end the renderer when the session proc dies while the service
  process lives on; the hook is what does.

## Alternatives not chosen

* **A thread per untrusted call.**  A thread cannot be killed safely
  either, and a crash in it is a crash of the process.
* **Restarting the worker by hand everywhere.**  ocrd shows the other
  way: let the supervisor do it, with its budget and backoff, and let
  clients find the current incarnation by name.
* **seccomp or a container around the worker.**  Worth adding in
  production, and orthogonal: this example is about surviving the
  worker's failures, not about limiting what it can reach.
