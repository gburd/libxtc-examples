# 33_confd -- a server's settings, PostgreSQL style

`confd.c` registers a server's settings in `xtc_cfg` (a name, a
description, a kind, a default, bounds), loads them from a
postgresql.conf-style file, and answers `SHOW` for each.

```sh
make XTC_BUILD=../../build_unix test       # from this directory
```

## Why xtc_cfg and not a struct of globals

A struct of globals answers "what is the value"; a server also needs
"is this value allowed", "what kind is it", and later "what does this
session see" and "what changed on reload".  `xtc_cfg` keeps that with
the setting: `xtc_cfg_register` records the kind and the bounds once,
and every way of setting it (the file, a direct set, a session) goes
through the same checks.

## Loading the file

`xtc_cfg_load_file` reads `name = value` lines with `#` comments and
optional quotes, parses each value by the kind its name was registered
with, and applies it.  A line for a name the server does not have
(`shared_buffers`) or a value out of bounds (`max_connections = 0`,
below the minimum of 1) is skipped: a server must come up when one line
of its file is wrong.  The call returns how many lines it applied, so
the program can say how many it skipped.

## SHOW

`SHOW name` does not know the setting's kind from its name, so it asks
`xtc_cfg_kind` and then calls the getter of that kind
(`xtc_cfg_get_int`, `_int64`, `_double`, `_bool`, `_string`, `_enum`).
An unknown name is `XTC_E_INVAL` from `xtc_cfg_kind`, which SHOW
reports as an unrecognized setting.

## Sessions: SET, BEGIN, COMMIT, ROLLBACK, RESET

Two clients connect, each served by an `xtc_proc` on one loop, and each
binds its own `xtc_cfg_session`.  A `SET` in a session
(`xtc_cfg_session_set_int`, `_int64`, `_double`, `_bool`, `_string`,
`_enum`) changes that session only: every getter called while the
session is bound resolves "this session's value, else the global one",
so the other client and the global value do not see it.  The two
clients take turns on the loop's one thread (each yields after every
command), so the isolation holds with both sessions bound at once:
the binding belongs to the fiber, not to the thread.

- `BEGIN` is `xtc_cfg_session_push`: a new level.  `COMMIT`
  (`xtc_cfg_session_commit`) keeps what was set in it; `ROLLBACK`
  (`xtc_cfg_session_abort`) discards it, so `fsync = off` inside the
  rolled-back block never took effect.
- `RESET work_mem` is `xtc_cfg_session_reset`: the session's own value
  goes, and the global one shows through again.
- `SET max_connections = 0` fails with `XTC_E_RANGE`: a session value
  passes the same bounds check as the file and a global set.
- `SHOW` also prints where the value came from, as `pg_settings.source`
  does, from `xtc_cfg_session_source`.  The client's startup packet set
  `application_name` at `XTC_CFG_SRC_CLIENT`; a `SET` is
  `XTC_CFG_SRC_SESSION`; "default" means the session has no value of its
  own and the global one applies.

The query path (`SELECT`) does not look settings up by name: it reads
them through `xtc_cfg_ref` handles, resolved once at startup, with
`xtc_cfg_ref_get_int64`, `_double`, `_bool`, `_int`, and `_string`.  A
handle still resolves through the bound session, so the query sees the
client's `work_mem`.

Strings are lent, not copied, by `xtc_cfg_get_string`: the buffer is
valid only until the next set of that setting.  `SHOW` reads them with
`xtc_cfg_get_string_copy` instead, since another client's `SET` or a
reload could free the lent one; the startup banner, with nothing else
running, uses the lent form.

## SET GLOBAL and reload on SIGHUP

After the clients leave, the admin port changes settings for the whole
server with the global setters (`xtc_cfg_set_int`, `_int64`,
`_double`, `_bool`, `_string`); every session without its own value
sees the new value at once.  An out-of-range value is `XTC_E_RANGE`
here too.

Then the operator edits the file and sends SIGHUP.  The handler only
sets a flag: `xtc_cfg_reload` uses stdio and the registry lock, so it is
not async-signal-safe, and the program calls it from its own code when
it sees the flag (a server calls it from its loop).  The reload applies
every line of the file again, so for a setting the file names the file
wins over the admin port.

A setting's `on_change` callback runs once for every value applied,
changed or not, and a string's callback gets no old value, so the
program uses it only to count.  To say which parameters changed, as
PostgreSQL logs on SIGHUP, it compares each setting's text before and
after the reload.

## Restart settings: the runtime knobs

Some settings size things the runtime creates once: the fiber stack,
the blocking pool, the io_uring worker caps.  Like PostgreSQL's
postmaster-context parameters, they live in the same file and the same
registry, but take effect only at startup: `confd` hands them to
`xtc_runtime_set_stack_size`, `_stack_reclaim`, `_blocking_threads`,
`_iowq_workers`, `_preempt_involuntary`, and `_alloc_audit` before it
creates its loop, and prints what is in force with the matching
`xtc_runtime_get_*`.  Reading back is the point: the runtime rounds a
stack size up to a page, ignores io_uring caps on another backend, and
can refuse involuntary preemption on a platform without it.

The edited file asks for a bigger fiber stack.  The reload applies it to
the registry like any other line, then the server compares each restart
setting with what the runtime has in force, refuses the change with
PostgreSQL's message ("cannot be changed without restarting the
server"), and sets the registry back, so `SHOW` reports the value that
is actually in force.

`debug_alloc_audit = 1` turns on the allocation auditor before any
client connects.  After the clients leave, `xtc_alloc_audit_proc_leaks`
reports what each connection's process still has allocated: a SHOW that
forgot to free its `xtc_cfg_get_string_copy` would show up here as one
allocation left, and the program would exit 1.

## The log, and log_min_messages as its floor

The server logs through an `xtc_log` ring (`xtc_log_create`, eight
records, a sink that prints each drained record without its
timestamp).  It installs the ring as the process default with
`xtc_log_swap_default`, which returns the logger it replaced, so
libxtc's own diagnostics land in the same place and shutdown can put
the old default back.  Records are written with `xtc_logf`.

`log_min_messages` is the ring's floor: that setting's `on_change`
callback calls `xtc_log_set_floor` whenever the global value changes,
from the file, from SET GLOBAL (which lowers it to debug, so the admin
port's DEBUG record appears), or from the reload (which raises it to
warning).  A record below the floor is dropped before it is formatted.
A session's `SET log_min_messages = debug` changes that session's value
only: the floor follows the global value, so the reporter's DEBUG
disconnection record is not logged.

The ring is drained at quiet points with `xtc_log_drain`.  Shutdown
logs twelve records with no drain in between; the ring keeps the newest
eight, drops the four oldest, and `xtc_log_drop_count` says so.  A
logger that blocked the server until its sink caught up is the
alternative it does not take.

## Startup checks, the crash handler, and DEBUG DUMP

Before it reads its file the server:

- checks that the libxtc it runs on has the ABI it was built for:
  `xtc_version_components` against `XTC_VERSION_MAJOR` and
  `XTC_VERSION_MINOR`, naming `xtc_version_string` in the refusal;
- installs `xtc_crash_handler_install`, so a fault prints a backtrace
  and the runtime dump before the core.  `XTC_ASSERT_F` guards the one
  invariant the program relies on (an enum index the registry keeps in
  range); a failure panics with the same dump;
- sizes `work_mem`'s default from the memory free now (`xtc_mem_avail`,
  divided across `xtc_numa_nnodes`), between 4 MiB and 64 MiB, rather
  than a fixed number.  Where the platform cannot say, `xtc_mem_avail`
  returns `XTC_E_NOSYS`, never a guess, and the default stays 4 MiB.

With `-v` it also prints the host (`xtc_runtime_info` for the CPU counts,
`xtc_numa_current_node` for where the main thread runs)
and runs the tuning advisor twice: `xtc_runtime_tuning_check_ex` hands
each finding to a callback, and once the server log is the default,
`xtc_runtime_tuning_check` writes the same findings to it as INFO
records, as an `xtc_app` does at start.  Both depend on
the host, so the checked output leaves them out.

Like `postgresql.auto.conf`, an optional `confd.auto.conf` beside the
file is loaded if it exists.  `xtc_aio_stat` fails with
`XTC_E_SYS(errno)`; `xtc_err_errno(rc) == ENOENT` is "not there", and
any other errno is an error.  NB: `xtc_cfg_reload` re-reads only the
file loaded last, so a server with both files reloads by loading each
again in order; this program can call `xtc_cfg_reload` only because the
run never creates the second file.

`DEBUG DUMP`, a client command, writes `xtc_dump` (the loops and every
live process, under the names they were spawned with) to a file.  The
dump holds pids and addresses, so the program checks that it lists
both connections instead of printing it.
