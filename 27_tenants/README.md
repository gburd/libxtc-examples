# 27_tenants: every byte accounted for, per tenant and per request

`tenants.c` is a multi-tenant request service that keeps its memory under
control the way a database or an API gateway must: each request's
allocations in a context of their own, each tenant under a byte budget,
a session table of compact handles, shared state that can be thrown away
wholesale when a worker wedges, secrets only one fiber at a time may
read, and a leak check on every process.

```sh
make 27_tenants && ./27_tenants        # from a libxtc build tree
./27_tenants -v                        # also: peaks, slab figures, pkey use
make XTC_BUILD=../../build_unix test   # from this directory
```

Three tenants (acme, globex and initech) send four rounds of 24
requests; each request runs in its own `xtc_proc` on one loop.

## Memory: a context per request, a budget per tenant

PostgreSQL never frees a query's memory piece by piece: everything a
query allocates lives in a memory context, and the context goes away in
one call when the query ends.  `xtc_mctx` is that.  Each tenant has a
root context, and each request creates a child of it:

```c
xtc_mctx_create(tenant->ctx, "request", 0, &m);
xtc_pdict_put_with_dtor("ctx", m, ctx_dtor);   /* destroyed on any exit */
body = xtc_mctx_calloc(m, 1, size);            /* NULL past the budget */
...
xtc_pdict_erase("ctx");                        /* runs ctx_dtor now */
```

The context goes in the process dictionary with a destructor, so it is
destroyed on every exit path, a kill included, not only the one the code
reaches.  Inside the request, `xtc_mctx_strdup`, `_calloc` and `_alloc`
take memory, and `xtc_mctx_free` returns a scratch buffer early.

A per-round scratch context holds the round's summary lines: many
small strings, none freed one by one, and `xtc_mctx_reset` empties the
context for the next round while keeping it (`-v` prints its name,
`xtc_mctx_name`, and the most it held, `xtc_mctx_total_bytes`).

The tenant's `xtc_res` accountant is attached to its root context
(`xtc_res_attach_mctx`), and children inherit it, so every chunk of every
request counts against the tenant's `XTC_RES_MEM_BYTES` cap.  An
allocation past the cap returns NULL without touching the heap, and the
request fails cleanly: initech's 32 KiB report against a 24 KiB budget
is refused.  An alert (`xtc_res_set_alert(r, XTC_RES_MEM_BYTES, 0.75)`
with `xtc_res_set_alert_fn`) fires once when a tenant crosses 75% of its
cap, which initech's 20 KiB report does in the next round.  The report
reads `xtc_res_rejects`, `xtc_res_used` and, with `-v`, `xtc_res_high`.

A context is cheap enough to make per request.  An empty one is two
allocations and 144 bytes, none of it charged to the tenant; its first
64-byte allocation brings it to 240 bytes, of which 96 are charged (the
64 and a 32-byte chunk header).  Creating a context, making three
allocations in it, and destroying it takes 0.24 microseconds (a
2-socket 112-core x86-64 Linux host, turbo off, 2026-12).

## Sessions: a slab cache addressed by offsets

Each served request logs a session in through the session manager, a
process that is the session table's only writer.  A session is a
fixed-size object from an `xtc_slab` cache; the table (`xtc_chash`)
maps a session id to the object's offset in the cache
(`xtc_slab_offset`), and `xtc_slab_resolve` turns an offset back into
the object.  A handle that is an offset rather than a pointer is what a
cache in shared memory needs, and it is the same call in process-local
mode.  After each round, sessions older than three rounds are removed
(`xtc_chash_remove`, freed after an RCU grace period) and the cache
returns its empty chunks (`xtc_slab_reap`).  The table has auto-shrink on
(`xtc_chash_set_auto_shrink`), so it gives memory back as it empties;
`xtc_chash_size` reports what is left.

Two background reapers cover the caches of the whole program: a reaper
process (`xtc_slab_reaper_spawn`, every 5 ms while the supervisor runs)
and, on Linux with pressure-stall information, a listener
(`xtc_slab_pressure_create`) that reaps every cache when the host runs
short of memory.  Elsewhere the listener reports `XTC_E_NOSYS` and the
program runs without it.  At exit `xtc_slab_reap_all` gives every
cache's empty chunks back at once.

## Rollup: shared state discarded wholesale

The per-tenant totals that three workers update together live in the
arena of an `xtc_arena_group`.  Each worker joins the group
(`xtc_arena_group_add`) before it touches the arena.  One worker wedges
halfway through its update, as a worker stuck on a reply that never
comes would, and leaves the totals disagreeing with the request log.

Killing a fiber that holds shared state half updated is not safe on its
own: the kill does not undo the half update.  The group makes it safe in
two steps.  `xtc_arena_group_discard` kills every member, waits until
each has been reaped (its exit hooks finished too), and only then
resets the arena, so nothing alive can still be writing what is thrown
away.  The supervisor then rebuilds the totals from the durable log with
a fresh cohort.  `xtc_arena_group_size` and `xtc_mctx_total_chunks` on
the arena (`xtc_arena_group_mctx`) show the group empty and the arena
reset.  If a member could not be reaped in time, the discard reports it
and leaves the arena alone; the caller should then fail the whole
process.

## Secrets: a page only an opened fiber can read

Each tenant's API key sits in its own page, and the pages are tagged
with a memory-protection key (`xtc_pkey_alloc`, `xtc_pkey_protect`).
Access is closed by default; the request opens read access for the one
call that hashes the key (`xtc_pkey_set_access(key, 1, 0)`) and closes it
again.  A stray read of the page from anywhere else faults.  The key's
release is a cleanup on acme's context (`xtc_mctx_register_cleanup`), so
destroying the context gives the key back.  Protection keys exist only
on Linux x86 with PKU (`xtc_pkey_supported`); elsewhere the pages are
plain memory, and `-v` says which.

## The audit: no request leaks

`xtc_runtime_set_alloc_audit(1)` wraps the allocator before anything
else runs.  After each round every request process has been reaped, and
`xtc_alloc_audit_proc_leaks(pid, ...)` must report nothing still charged
to it.  So must the worker the discard killed in its sleep loop.  The
library's own caches (the timer heap, the message caches, the task
structures a loop keeps) are charged to no process, so the check sees
only what a request allocated and did not free.  At exit
`xtc_alloc_audit_stats` shows the live count drop as teardown frees the
program's memory.  The auditor serializes
every allocation, so it belongs in a test run, not in production.  The
per-process check is not free either: each call walks the auditor's
whole table.  With `N_ROUNDS` raised to 2000 (48,000 requests) the
program runs 1.5 s, 32,000 requests a second, and four fifths of that
is the 48,000 leak checks.

## Why choose this, and what not

- **Memory contexts** suit work with a clear end (a request, a query, a
  transaction).  Long-lived objects with independent lifetimes want a
  slab cache or the plain allocator.
- **A budget on the context** bounds a tenant's memory without touching
  every allocation site.  It meters context and slab memory only, not
  `xtc_malloc`.
- **Arena groups** are for shared state that can be rebuilt.  State that
  cannot be rebuilt needs a log and a transaction, not a discard.
- **Protection keys** are a hardening layer, not isolation: any code in
  the process can open the key.  For real isolation, use a separate
  process (`xtc_osproc`).
