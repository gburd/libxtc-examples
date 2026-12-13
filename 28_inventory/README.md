# 28_inventory: one concurrency control per kind of data

`inventory.c` is the concurrency control of a small warehouse store.  It
does not use one lock for everything: each kind of data gets the tool
that fits how it is read and written, and the program shows why.

```sh
make 28_inventory && ./28_inventory    # from a libxtc build tree
make XTC_BUILD=../../build_unix test   # from this directory
```

| Data | Read and written | Tool |
|---|---|---|
| stock rows | by transactions that touch several rows and must not see each other half done | `xtc_lockmgr`: per-object modes, intent locks, deadlock detection |
| prices, tax rate | read by every order, changed rarely | `xtc_lrlock` (left-right): readers never wait |
| statistics | bumped by every order, a few words | `xtc_lwlock`: one atomic on the fast path |
| dashboard, receipts | published for readers, replaced often | RCU, two domains |

## Stock: transactions under a lock manager

An order takes intent-exclusive on the stock table and exclusive on each
row it changes, in one request (`xtc_lock_vec`).  The request is
all-or-none: a get that cannot be granted undoes the ones before it, so
a no-wait order (`timeout_ns` 0) for a row under stocktake ends up
holding nothing, backs off and retries; it commits on its third try.
After a commit `xtc_lock_release_all` drops every lock of the locker.

A stock check reads the gear row shared, finds the count wrong, and
upgrades to exclusive to fix it (`xtc_lock_upgrade`).  A reader shares
the row, so the upgrade must wait; the upgrade has no timeout argument,
so the checker bounds it with a locker deadline
(`xtc_lockmgr_id_set_timeout`), and the first attempt times out with
`XTC_E_AGAIN`.  Once the reader leaves, the upgrade is granted, the count
is corrected, and `xtc_lock_downgrade` returns the row to shared so other
readers can share it again.

Two transfers take the same two rows in opposite order and deadlock.
The store runs the detector itself (`XTC_LOCK_DETECT_NONE` and
`xtc_lockmgr_check_deadlocks`, called by a watchdog once both wait,
seen through `xtc_lockmgr_n_waiting`), with the
`XTC_LOCK_VICTIM_YOUNGEST` policy.  The younger transfer gets
`XTC_E_DEADLK`, releases what it holds, and retries after the other
commits; stock is moved, never made or lost.

A client dies holding a row.  Its supervisor monitors it
(`xtc_proc_spawn_monitor`) and, on the DOWN, marks its locker failed
(`xtc_lockmgr_failchk`), which releases every lock it held, so the next
locker gets the row at once.  `xtc_lockmgr_n_held` and
`xtc_lockmgr_stat` show the table empty at the end.

Writing this example found a lock-manager defect, now fixed: a lock
released between a waiter's abort (a deadlock victim, or a failchk) and
the moment that waiter ran was granted to the aborted waiter and lost,
so every later request was refused on a free lock.

## Prices and tax: left-right locks

A left-right lock keeps two copies of the data.  Readers read one copy
and never wait; the writer changes the other copy, swaps them, waits for
readers of the old copy to finish, and brings the old copy up to date.
The catalog is made with `xtc_alrlock_create`, the name that says the
writer runs on a fiber: its wait for readers yields the fiber rather
than spinning the thread.  A price change is an operation
(`xtc_lrlock_apply_op`) that the lock applies to the hidden copy now and
replays on the other after `xtc_lrlock_publish`, so the writer never
copies the whole catalog.  The tax table changes once a day, so it is
made with `xtc_alrlock_create_ex` and `XTC_LRLOCK_COW`: one copy while
idle, the second made on the first write.  Both tables start equal with
one write and `xtc_lrlock_publish_full_sync`.

## Statistics: a lightweight lock

The counters page is a few words every order bumps, so it sits under an
`xtc_lwlock`, the cheapest lock here: a single compare-and-swap to take
and to release.  A fiber always releases it before it parks.

Its diagnostics (`xtc_lwlock_held_by_me`, `_held_by_me_in_mode`) and
lock-order tracker (`xtc_lwlock_track_enable`, `_set_handler`,
`_violations`, `_reset`) keep their held-list per thread, so on a loop
they see every fiber's holds at once.  The program exercises them in a
start-up self-check on the main thread, before the loop runs: it takes
the statistics lock and then the dashboard lock (the documented order),
checks the modes, confirms an exclusive `xtc_lwlock_try_acquire` is
refused while a reader holds it, then takes the two in the reverse order
(the second with `xtc_lwlock_acquire_cond`), which the tracker reports
as an inversion.

## Dashboard and receipts: two RCU domains

The dashboard snapshot is published with an atomic pointer swap and read
under `xtc_rcu_read_lock`; the replaced snapshot goes to
`xtc_rcu_retire_async`, which a library thread frees once no reader can
still see it.  It records `xtc_rcu_current_epoch` as its "as of".

The latest receipt per item changes on every order, so it lives in an
RCU domain of its own (`xtc_rcu_domain_create`), replaced with
`xtc_rcu_domain_retire_async`.  At the close of the day a dashboard
reader is in a long report, holding a read side in the default domain
across a park.  Closing the receipts retires them with
`xtc_rcu_domain_retire` and waits with `xtc_rcu_domain_synchronize`,
which waits only for readers of the receipts domain
(`xtc_rcu_domain_read_lock`/`_read_unlock`), so the receipts are freed
while the dashboard reader is still reading.  With one domain the
close would have waited for the report.  At exit
`xtc_rcu_domain_destroy` drains the receipts domain, `xtc_rcu_fini`
drains the rest, and the program checks every retired record was freed.

## Why choose this, and what not

- **The lock manager** suits transactions over many objects that must
  detect deadlock.  It costs a hash lookup and a partition lock per
  request; a single object wants a plain lock.
- **Left-right** suits data read far more often than written and small
  enough to keep twice.  Writes are applied twice and serialized.
- **The lightweight lock** suits short sections that never park.  A
  section that waits on I/O wants `xtc_amutex` or `xtc_arwlock`.
- **RCU domains** keep one subsystem's slow readers from holding up
  another's reclamation.  One domain is enough until that happens.
