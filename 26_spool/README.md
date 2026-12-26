# 26_spool: a durable spool in the maildir layout

`spool.c` keeps a spool the way Postfix, qmail and Dovecot keep mail: a
delivery writes its file in `tmp/`, syncs it, and renames it into
`new/`, where it appears whole or not at all.  A consumer claims a
message by renaming it from `new/` to `cur/`, processes it, and deletes
it.  A crash leaves at worst a partial file in `tmp/`, which the next
start removes.  The same shape suits any job or upload spool that must
not lose an item it acknowledged.

```sh
make 26_spool && ./26_spool            # from a libxtc build tree
./26_spool -v                          # also: the spool path, watch wakes
make XTC_BUILD=../../build_unix test   # from this directory
```

One loop runs two processes: a producer that delivers twelve messages,
four at a time, and a consumer that wakes when one arrives.  Every
message carries its sequence number and a checksum, and the consumer
checks both.  The producer ends with one delivery the disk refuses,
which must fail.

## Setup and recovery

The spool holds other people's data, so `xtc_fs_mkdir_mode(path, 0700)`
makes it private to its owner (on Windows a 0700 mode gets a DACL naming
only the owner, SYSTEM and Administrators).  The program then plants
what a real spool can hold at start: a partial delivery a crash left in
`tmp/`, and a symlink in `new/` that points at a file outside the spool.

Recovery walks `tmp/` with `xtc_fs_dir_open`/`_next`/`_close` and removes
every entry: nothing there at start belongs to a live delivery.
`xtc_fs_lstat` describes each entry without following a link, so a
symlink is removed itself, never its target.

## A delivery that survives a crash

```c
/* each file of the group: tmp/NAME, its write linked to its fsync */
xtc_aio_req_t w = XTC_AIO_REQ_INIT, f = XTC_AIO_REQ_INIT;

xtc_aio_open_fd(tmp, XTC_FS_WRITE | XTC_FS_CREATE | XTC_FS_EXCL, &fd[i]);
w.fd = f.fd = fd[i];
w.op = XTC_AIO_OP_WRITE;
w.buf = body[i];
w.len = (size_t)msg_build(body[i], BODY_MAX, first + i);
w.flags = XTC_AIO_LINK;          /* the fsync runs only after it */
f.op = XTC_AIO_OP_FSYNC;
req[2 * i] = w;
req[2 * i + 1] = f;

/* the whole group: one submit, every write and fsync in flight */
xtc_aio_submitn(req, 2 * n, 0);
/* a file counts only if its own fsync's res is 0; then each file gets
 * its name in new/, and the names one sync */
xtc_aio_rename(tmp, dst);        /* atomic: whole or absent */
xtc_aio_sync_dir(dir);           /* the new names are durable */
```

The order is the point.  A file's data is durable before its rename,
so `new/` never holds a partial message.  The rename is atomic, but it
is durable only once the directory that holds the new name is synced:
a crash after `xtc_aio_rename` returns and before the directory reaches
disk can bring the file back under its `tmp/` name.  So a delivery
counts as acknowledged only after `xtc_aio_sync_dir(new/)`.

What a delivery costs is its syncs, so the producer delivers in groups
of four and the group shares them.  `xtc_aio_submitn` issues every
file's write and fsync together; `XTC_AIO_LINK` on a write makes its
fsync start only after the write moved every byte, and a write that
falls short cancels the fsync, whose result then says so.  The fsyncs
overlap, so the file system commits them with fewer device flushes than
one after another, and one `xtc_aio_sync_dir` covers all four names.

Measured with this `deliver()` and 1024 deliveries (XFS on a SATA SSD
stripe that completes about 1,150 flushes a second, a 2-socket 112-core
x86-64 Linux host, turbo off, 2026-12):

| producers | one delivery at a time | groups of four |
|---|---|---|
| 1 | 226 deliveries/s, 4.4 ms each | 597 deliveries/s, 6.7 ms each |
| 2 | 267 | 693 |
| 4 | 486 | 778 |
| 8 to 64 | 735 to 820 | 725 to 775 |

One producer delivering one at a time pays two syncs per message and
nothing shares them.  With eight or more producers on the loop the file
system is already committing their syncs together, the device's flush
rate is the limit either way, and grouping in the program adds nothing
there.  The price of a group is latency: a message is acknowledged
when its group is, 6.7 ms against 4.4 ms for one producer.

## A delivery the disk refuses

The other half of "acknowledged means durable" is that a delivery
which did not reach the disk is not acknowledged.  After its twelve
messages the producer makes one more delivery with the process's
file-size limit at zero (`setrlimit(RLIMIT_FSIZE)`), so the kernel
fails the write with `EFBIG`, as a full disk fails one with `ENOSPC`.
The fsync linked to that write is cancelled, `deliver()` sees that the
fsync's result is not 0, takes the write's own error from its request,
renames nothing, and returns `XTC_E_SYS(EFBIG)`.  The program checks
that code, that the message has no name in `new/`, and that its file
is still in `tmp/`, where the next start's recovery would remove it.

Take any of those steps out and the check fails: without `XTC_AIO_LINK`
the fsync of the empty file succeeds and the delivery is acknowledged;
so it is when the fsync's result is ignored, or when the renames run
after a failure.  The check cannot make an fsync fail after a write
that succeeded; that needs a faulty device, or the simulator, where
`35_kvlog` does it.

The `xtc_aio_*` namespace calls (open, stat, rename, unlink, and the
directory read) park only the calling fiber.  On io_uring the first four
are native ring operations; elsewhere they run on the blocking pool.
`xtc_aio_sync_dir` parks the producer while a pool thread opens and
fsyncs the directory (io_uring's fsync takes a descriptor, not a path,
so it runs on the pool there too).  The start-up recovery, which runs
before the loop, uses the blocking `xtc_fs_sync_dir` after it removes
leftovers from `tmp/`.

## A consumer that wakes on arrival

The consumer opens an `xtc_fs_watch` on `new/` (inotify on Linux,
kqueue on the BSDs and macOS, a 100 ms rescan elsewhere and under the
simulator) and parks in `xtc_fs_watch_wait` until something changes.  A
wake says only that the directory changed, not what, and several
changes coalesce into one, so each wake is followed by a full listing
with `xtc_aio_dir_read`, which returns the names sorted.  The watch is
opened before the first listing: a message that lands between the two
is then in the listing or a pending wake, never missed.

## Keeping a hostile entry out

Anyone who can write to `new/` can drop a symlink there, aimed at a file
the consumer would then read, rename or delete.  The consumer asks
`xtc_aio_stat(path, XTC_FS_NOFOLLOW, &st)` what each entry is and removes
anything whose `kind` is not `XTC_FS_KIND_REGULAR` (the link, not its
target).  It opens a claimed file with `XTC_FS_NOFOLLOW` as well, which
closes the window between the stat and the open: a link swapped in
after the stat makes the open fail instead of following it.

## Why choose this, and what not

- **A rename-based spool** gives crash safety with no log and no lock:
  the file system's atomic rename is the commit.  It costs a file and
  an fsync per item and a directory sync per group; for many small
  items a log (`07_kaka`) is cheaper.
- **`xtc_fs_watch`** replaces a polling loop.  It is not a queue: it
  coalesces, so the consumer must rescan after each wake.
- **The `xtc_aio` namespace calls** are for a fiber that must not block
  its loop on a path lookup.  Off a loop, or in setup code, the
  `xtc_fs_*` calls are simpler.

NB: a name that is already taken comes back from `xtc_fs_mkdir_mode`
(and from an `XTC_FS_EXCL` open) as `XTC_E_INVAL`, the same code as a
bad path, so the setup tries a bounded number of random names rather
than retrying on that code.
