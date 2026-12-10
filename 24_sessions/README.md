# 24_sessions -- a session server's processes, from birth to a stuck one

`sessions.c` runs a small session server: a listener proc and one proc
per client session on a loop, an auditor proc that answers questions and
files records, a pool of three shard procs, and a card reader, a plain OS
thread standing in for a device driver.  It walks through what a session
process needs from its runtime: to be born attached to its listener, to
ask its neighbours things and wait for exactly the answer it asked for, to
have a crash contained and its resources released, and to be stopped when
it is stuck.

```sh
make 24_sessions && ./24_sessions          # from a libxtc build tree
make XTC_BUILD=../../build_unix test       # from this directory
```

```
card 3: crashed, contained; its work was released after signal 11
card 4: finished; denied by the auditor
card 5: stopped by the listener; no result
listener: session 5: masked in its index update, kill deferred
listener: session 5: stopped when its update finished
```

The script is fixed (card 3's session has a wild pointer, card 4 is on
the deny list, card 5's session gets stuck), so the output is the same on
every run (`expected.txt`).

## Born linked: spawn_link and trap_exit

The listener calls `xtc_proc_trap_exit(1)` and spawns each session with
`xtc_proc_spawn_link`.  The link is made before the session runs, so even
a session that ends at once is reported.  Because the listener traps
exits, a session's end arrives as an EXIT message instead of killing the
listener; `xtc_down_decode_ex` says how it ended: finished, crashed (and
which signal), or killed.  The listener also links to the auditor with
`xtc_link`: the server cannot admit anyone without it.

## Asking and waiting for the one answer

A session asks the auditor "may this card log in?" (`ask_auditor`):

1. `xtc_monitor(auditor)`, so the wait cannot hang if the auditor dies:
   its death becomes a DOWN in our mailbox;
2. `xtc_recv_mark`, then send the question with a fresh tag;
3. `xtc_recv_match_since(mark, ...)`: the selective receive looks only at
   mail that arrived after the mark, so a session with a long queue does
   not rescan it for every question;
4. `xtc_demonitor(ref, XTC_DEMONITOR_FLUSH)`: on the answer the monitor is
   no longer needed, and FLUSH also removes a DOWN that raced the answer.

To fan a query out (`query_shards`) the session sends one request to each
shard and collects the replies with `xtc_recv_correlate`, which takes the
first N messages whose leading bytes match the query's id and leaves
everything else queued.

The listener takes cards with `xtc_recv_match_ex`, which shows the
predicate the envelope: the sender's pid and the `XTC_MSG_SYS` flag.  It
accepts only cards from the registered reader thread, and it treats a
message as a DOWN or EXIT only when the library sent it, so a peer cannot
forge one.

## A receiver with a full mailbox

The auditor's mailbox holds two messages (`mailbox_cap`), and each
session files three audit records.  A send to a full mailbox returns
`XTC_E_AGAIN`.  A proc should not block on one slow receiver, so
`send_when_room` asks for a ROOM notice with `xtc_send_notify`, waits for
that one message (`xtc_recv_match_ex`), decodes it with
`xtc_room_decode`, and sends again.  The card reader thread, which has
nothing else to do, uses `xtc_send_wait` instead and blocks until the
listener has room.

## Handing a buffer over

`xtc_send_owned_dtor` hands a buffer to a proc without copying it.  If
the receiver exits before it takes the message, the library calls the
dtor with the buffer instead of freeing it unseen, so whatever the buffer
stood for can be released.  The program sends one to a proc that exits
at once and checks that the dtor got it back.

## A contained crash

`xtc_fault_guard_install` turns a fault in one proc into the end of that
proc.  Each session arms a recovery frame with `xtc_proc_recovery_arm()`
and registers what it holds: its socket (`xtc_proc_recovery_track_fd`),
its lock on the account row (`xtc_proc_recovery_track_locks`, released
with `xtc_lock_release_all`), and the proc's memory context
(`xtc_proc_mctx`, `xtc_proc_recovery_track_mctx`).  Card 3's session
writes through a wild pointer.  The fault lands back at the recovery
frame, which finds the session again through `xtc_proc_userdata` (the
frame's locals may not survive the jump), calls
`xtc_proc_recovery_cleanup` to release everything registered, and exits
with the signal.  The listener's EXIT says SIGNAL 11, and the check at
the end finds every socket closed and no lock held.

A session that ends normally closes its own socket and calls
`xtc_proc_recovery_untrack_fd` first, so a later fault could not close a
reused fd number, then `xtc_proc_recovery_disarm`.  Each session labels
itself with `xtc_proc_set_label` ("card 3"), which is what a dump or the
tail shows.

The fault is real, so this program does not run under ThreadSanitizer
(TSan reports the recovery path's free as signal-unsafe); with card 3's
crash removed it runs clean under TSan.  It does run under
AddressSanitizer.

## A stuck session

Card 5's session runs its index update inside `xtc_uncancelable`: the
update writes a record and its index together, and a kill in the middle
would leave them disagreeing.  It checks for a pending stop at a safe
point with `xtc_cancel_poll`.  The update is stuck behind a remote lock.

The listener stops it with `xtc_exit_pid_deadline`, which waits a
bounded time and says what happened.  Here it says `XTC_KILL_DEFERRED`:
the session is masked, the kill is latched, and asking again would not
help.  The listener frees the remote lock; the update finishes, the mask
drops, and the latched kill takes the session.  To know when the session
has really released everything, the listener waits for a monitor's DOWN,
which comes after the session's exit work.  It unlinks the session first
(`xtc_unlink`): the listener stopped it, so it wants the one DOWN, not an
EXIT as well.

Writing this part found a libxtc bug: `xtc_unlink` removed only the
caller's end of the link, so the session's EXIT still reached the
listener.  The check "no EXIT for the unlinked session" fails against
the old library.

## The device thread

The card reader is a plain OS thread.  It calls `xtc_thread_register`, so
its messages carry a sender identity (a pseudo-pid on `XTC_LOOP_FOREIGN`)
that the listener can check.  For each card it also writes a byte to a
pipe that a plain task (`bell_task`) is parked on with
`xtc_task_park_on_fd`.  The readiness is made on another thread, so the
write is paired with `xtc_loop_wake`: a nudge cannot be lost, while
readiness alone, made on another thread, can be.

## Idle sessions and their stacks

`xtc_runtime_set_stack_reclaim(4096)` turns on stack reclaim: a parked
fiber returns the unused tail of its stack to the OS, keeping 4 KiB below
its stack pointer.  A session server is the case it is for: many sessions
parked between requests, each costing the pages it touched instead of its
whole stack.  `xtc_stack_reclaim_count` shows the parked sessions did give
pages back.
