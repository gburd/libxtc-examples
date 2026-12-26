# 25_pageio: the I/O layer under a buffer pool

`pageio.c` is the part of a database that moves pages between memory and
disk, cut out of the rest of the engine so each call is visible.  A
buffer pool already caches pages, so the page file bypasses the page
cache (direct I/O), and every buffer that touches it is aligned the way
the descriptor needs.  The program loads a 256-page file, scans it back
six times, reads a run of pages into scattered frames, and copies the
file to a backup image.  Every page carries its number and a checksum,
and every read is verified.

```sh
make 25_pageio && ./25_pageio          # from a libxtc build tree
./25_pageio -v                         # also: paths, timings, the tuner
./25_pageio --image /dev/loop0         # back up to a block device
make XTC_BUILD=../../build_unix test   # from this directory
```

`06_sqlxtc` is the full engine; its buffer manager (`bufmgr.c`) and log
(`wal.c`) do all of this inside a lot of other machinery.  Read this one
first.

## Setup: a direct page file

`xtc_fs_mkstemp` makes a file with a unique name in `xtc_fs_tmpdir()`,
and the program reopens it with `XTC_FS_DIRECT`.  `xtc_aio_fallocate`
gives it its size and its blocks, `xtc_fs_fdatasync` makes that
durable, and `xtc_fs_fstat` checks the result on the descriptor itself.

Preallocating matters to the load that follows.  A direct write into a
hole makes the file system allocate blocks under the file's lock, so
the writes of one batch wait for each other.  Loading 65,536 pages
through the queue at depth 64 and syncing ran at about 38,000 pages a
second into a file sized with `xtc_fs_ftruncate` (sparse), 87,000 into
a preallocated one, and 144,000 into one whose blocks had been written
before (XFS on a SATA SSD stripe, a 2-socket 112-core x86-64 Linux
host, turbo off, 2026-12).  When the preallocation fails, for whatever
reason, the program sizes the file with `xtc_fs_ftruncate`.

Direct I/O binds three things to the device: the file offset, the
transfer length, and the buffer's address.  `xtc_fs_dio_alloc(fd, ...)`
asks the descriptor what it needs (`xtc_fs_dio_align`) and returns a
buffer that satisfies it; the frames and the scan buffer come from it,
and go back with `xtc_fs_dio_free`.  Ask on the descriptor the transfer
will use: a file on a device and the device node itself can need
different alignments.

## Load: a write-behind queue

The load builds each page in its frame and hands it to an
`xtc_iosched`, a single-writer queue on one descriptor.  The queue
issues the writes when the batch fills and once more on
`xtc_iosched_flush`; a frame stays valid until then, which is the one
rule the queue imposes.  With `adaptive = 1` the queue sizes its own
batches with a genetic tuner fed by each flush's throughput.
`xtc_iosched_get_stats` reports what went through.  The queue writes;
it does not sync, so the load ends with `xtc_aio_fdatasync`.

A flush issues its batch as one `xtc_aio_submitn`, so the batch's
writes are in flight together and the batch size is the queue depth.
That is what the tuner is tuning.  Writing 4 KiB pages to a written
1 GiB file through a queue with a fixed batch ran at 29,000 pages a
second at a batch of 1, 73,000 at 8, 141,000 at 64, and 173,000 at 256;
the adaptive queue, bounded at 64 as here, settled at 139,000.  `fio`
submitting and reaping whole batches of the same sizes on the same file
reached 28,000, 72,000, 134,000, and 152,000 (XFS on a SATA SSD stripe,
a 2-socket 112-core x86-64 Linux host, turbo off, 2026-12).

## Scan: a read depth that tunes itself

The scan reads the file with `xtc_aio_preadn`, which issues a batch of
reads together and parks the fiber once until all of them finish; each
request carries its own result.  On the host above, sequential 4 KiB
reads ran at 31,000 pages a second one at a time, 83,000 in batches of
8, and 160,000 in batches of 64, level with `fio` doing the same
(32,000, 81,000, 156,000).  A batch waits for its last read, though, so
a loop of batches holds less than its depth in flight: `fio` keeping 8
random reads in flight all the time reached 49,000 a second where
batches of 8 reached 29,000.  For a steady depth, run several fibers.

How many pages a batch should hold
depends on the device, so it is a tunable: an `xtc_dio_sched` tuner
with one gene (the depth, 1 to 64) proposes a value
(`xtc_dio_sched_current`), the scan uses it for one batch and reports
the pages per second it saw (`xtc_dio_sched_report`), and after each
population of candidates the tuner breeds the next generation from the
best.  With `-v` the program prints the best depth found
(`xtc_dio_sched_best`), the generation count and the mutation rate,
which falls while the fitness improves and rises when it drops.

The tuner does no I/O itself: it is an optimiser over integers, so the
same pattern tunes any knob whose effect you can measure (a flush
interval, a prefetch distance, a batch size).

## Scatter: one read into separate frames

A buffer pool reading ahead puts the pages wherever frames are free,
which are seldom next to each other.  `xtc_aio_preadv` reads four
consecutive pages into four frames at the far end of the pool, in one
call.

## Backup: a block device or a file

The backup goes through `xtc_bdev`, which opens a block device or a
plain file the same way.  On a device it asks the kernel for the logical
and physical sector sizes and the capacity, and opens the device direct.
The program refuses an image that would not fit
(`xtc_bdev_capacity`), checks the copy unit against
`xtc_bdev_logical_sector` (every transfer must be whole sectors), copies
the file, calls `xtc_bdev_flush`, and reads the image back to compare.
Without `--image` the target is a temp file, which reports 512-byte
logical and 4096-byte physical sectors.

The copy buffers take the alignment `xtc_bdev_mem_align` reports: the
device's DMA alignment when the handle opened it direct, 1 for a
buffered descriptor.  The first chunk goes through `xtc_bdev_pwrite`,
which screens each transfer's offset, length and buffer.  The rest go
on an `xtc_iosched` write-behind queue over the handle's own descriptor,
which `xtc_bdev_get_fd` lends (the descriptor stays the handle's: do not
close it or change its flags), so the image is written in batches.  A
queued write skips the screen, so it is for transfers the caller has
already aligned.

## Why choose this, and what not

- **Direct I/O** is for a program with its own cache.  Without one, the
  page cache is the better cache: leave `XTC_FS_DIRECT` off.
- **`xtc_aio_preadn`** replaces a fiber per read when a caller knows
  several reads at once.  Reads that depend on each other (a B-tree
  descent) gain nothing from it.
- **`xtc_dio_sched`** suits a knob with a noisy, shifting optimum.  A
  knob with a known best value should be a constant.
- **`xtc_bdev`** suits raw devices and images.  For files, `xtc_fs` and
  `xtc_aio` on the descriptor are simpler.
