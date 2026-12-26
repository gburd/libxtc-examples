/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/25_pageio/pageio.c: the I/O layer under a database buffer
 * pool: a direct-I/O page file, a write-behind queue for dirty pages, a
 * scan whose read depth tunes itself, a scattered read into separate
 * frames, and a backup image written through the block-device layer.
 *
 * A buffer pool keeps pages in frames and moves them to and from one
 * page file.  It wants the page cache out of the way (it IS the cache),
 * so the file is opened XTC_FS_DIRECT, and every buffer that touches it
 * comes from xtc_fs_dio_alloc, which aligns it the way that descriptor
 * needs.  The phases, each on one coroutine so the loop stays live while
 * the fiber waits on the device:
 *
 *   setup    xtc_fs_mkstemp makes a unique page file, which is reopened
 *            direct; xtc_aio_fallocate gives it its size and blocks
 *            (xtc_fs_ftruncate where the platform cannot preallocate)
 *            and xtc_fs_fdatasync makes that durable; xtc_fs_fstat
 *            checks it.
 *   load     every page is built in its frame and queued on an
 *            xtc_iosched write-behind queue, which issues the queued
 *            writes when the batch fills (and once more at the end).
 *   scan     several full passes read the file back with xtc_aio_preadn,
 *            a batch of reads issued together.  How many pages a batch
 *            holds is a tunable: an xtc_dio_sched tuner proposes one,
 *            the scan measures pages per second, and the tuner breeds
 *            better depths from what it saw.
 *   scatter  four consecutive pages are read into four frames that are
 *            not next to each other, with one xtc_aio_preadv.
 *   backup   the file is copied to an image through xtc_bdev, which
 *            probes the target's sector sizes and capacity, refuses an
 *            image that would not fit, and opens a real block device
 *            direct; the frames are queued to it on an xtc_iosched
 *            queue over the handle's descriptor, flushed, and read back.
 *
 * Every page carries its number and a checksum, and every read is
 * verified.  The default output is deterministic (timings and the
 * tuner's choices are printed with -v only).  Exit 0 iff every check
 * holds.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "xtc.h"
#include "xtc_dio_sched.h"
#include "xtc_iosched.h"

#define PAGE 4096u
#define NPAGES 256u
#define FILE_BYTES ((int64_t)NPAGES * PAGE)
#define SCAN_PASSES 6
#define SCAN_MAX 64       /* the most reads one scan batch may hold */
#define CHUNK (16u * PAGE) /* backup copy unit */

/* The page header: its number and a checksum of the rest. */
struct page_hdr {
	uint32_t pgno;
	uint32_t csum;
};

static int verbose;
static int failures;
static char g_path[1024];      /* the page file */
static char g_image[1024];     /* the backup image (a file or a device) */
static int g_image_is_temp;
static int g_fd = -1;          /* the page file, direct when it can be */
static int g_direct;
static uint8_t *g_frames;      /* NPAGES frames, one page each */

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/*
 * The page's checksum: a multiply-xor over the page after its header, a
 * 64-bit word at a time, folded to 32 bits.  (A byte at a time, as
 * FNV-1a is defined, is one multiply per byte, each waiting for the one
 * before it: more CPU per page than the read.)  It tells this program's
 * pages apart and catches one that came back short or shifted, which is
 * all the program asks of it.  It is not what a page file should use: a
 * flipped bit of a word changes only that bit and higher ones of the
 * 64-bit sum, so the top bits of every word are weakly covered, and
 * flipping bit 63 of any two words leaves the checksum unchanged.  A
 * real page file uses CRC-32C.
 */
static uint32_t
page_csum(const uint8_t *p)
{
	uint64_t h = 1469598103934665603ULL, w;
	size_t i;

	for (i = sizeof(struct page_hdr); i < PAGE; i += sizeof w) {
		memcpy(&w, p + i, sizeof w);
		h = (h ^ w) * 1099511628211ULL;
	}
	return (uint32_t)(h ^ (h >> 32));
}

static void
page_build(uint8_t *p, uint32_t pgno)
{
	struct page_hdr h;
	size_t i;

	for (i = sizeof h; i < PAGE; i++)
		p[i] = (uint8_t)(pgno * 131u + i * 7u);
	h.pgno = pgno;
	h.csum = page_csum(p);
	memcpy(p, &h, sizeof h);
}

/* 1 if p holds page pgno, intact. */
static int
page_ok(const uint8_t *p, uint32_t pgno)
{
	struct page_hdr h;

	memcpy(&h, p, sizeof h);
	return h.pgno == pgno && h.csum == page_csum(p);
}

/*
 * The load: build every page in its frame and queue it.  A queued
 * write's buffer must stay valid until the flush that issues it, which
 * a frame does.  The scheduler is adaptive: its own tuner sizes the
 * batches from the throughput of each flush.
 */
static int
load(void)
{
	xtc_iosched_opts_t o;
	xtc_iosched_stats_t st;
	xtc_iosched_t *s;
	uint32_t pg;
	int rc;

	memset(&o, 0, sizeof o);
	o.fd = g_fd;
	o.adaptive = 1;
	o.batch_size = 16;
	o.min_batch = 4;
	o.max_batch = 64;
	o.seed = 25;
	if ((rc = xtc_iosched_create(&o, &s)) != XTC_OK)
		return rc;
	for (pg = 0; pg < NPAGES && rc == XTC_OK; pg++) {
		page_build(g_frames + (size_t)pg * PAGE, pg);
		rc = xtc_iosched_write(s, g_frames + (size_t)pg * PAGE, PAGE,
		    (int64_t)pg * PAGE);
	}
	if (rc == XTC_OK)
		rc = xtc_iosched_flush(s);
	memset(&st, 0, sizeof st);
	xtc_iosched_get_stats(s, &st);
	xtc_iosched_destroy(s);
	if (rc != XTC_OK)
		return rc;
	/* The queue issued the writes; durability is still the caller's. */
	if ((rc = xtc_aio_fdatasync(g_fd)) != 0)
		return rc;
	printf("load: %llu writes, %llu bytes through the write-behind "
	    "queue, synced\n", (unsigned long long)st.writes,
	    (unsigned long long)st.bytes);
	check(st.writes == NPAGES && st.bytes == (uint64_t)FILE_BYTES,
	    "every page went through the queue");
	if (verbose)
		printf("  %llu flushes, batch size now %d, last flush "
		    "%.1f MiB/s\n", (unsigned long long)st.flushes,
		    st.cur_batch, st.last_mbps);
	return XTC_OK;
}

/* One scan batch: read pages [first, first + n) together into buf and
 * verify them.  Returns the number of bad pages, or -1 if the call
 * itself failed. */
static int
scan_batch(uint8_t *buf, uint32_t first, int n)
{
	xtc_aio_req_t req[SCAN_MAX];
	int i, bad = 0;

	for (i = 0; i < n; i++) {
		xtc_aio_req_t r = XTC_AIO_REQ_INIT;

		r.fd = g_fd;
		r.len = PAGE;
		r.buf = buf + (size_t)i * PAGE;
		r.off = (int64_t)(first + (uint32_t)i) * PAGE;
		req[i] = r;
	}
	if (xtc_aio_preadn(req, n) != XTC_OK)
		return -1;
	for (i = 0; i < n; i++)
		if (req[i].res != (int64_t)PAGE ||
		    !page_ok(buf + (size_t)i * PAGE, first + (uint32_t)i))
			bad++;
	return bad;
}

/*
 * The scan.  The read depth (pages per preadn batch) is the one gene of
 * an xtc_dio_sched tuner: each batch uses the depth the tuner proposes
 * and reports the pages per second it achieved, and after every
 * population of candidates the tuner breeds the next from the best.
 */
static int
scan(void)
{
	xtc_dio_sched_spec_t spec;
	xtc_dio_sched_t *g;
	uint8_t *buf;
	int64_t t0, t1;
	double best_fit = 0.0;
	int pass, depth = 1, bad = 0, reads = 0, best = 0, rc, b;
	uint32_t pg;

	memset(&spec, 0, sizeof spec);
	spec.n_genes = 1;
	spec.min[0] = 1;
	spec.max[0] = SCAN_MAX;
	spec.init[0] = 8;
	spec.population = 6;
	spec.seed = 25;
	if ((rc = xtc_dio_sched_create(&spec, &g)) != XTC_OK)
		return rc;
	if ((rc = xtc_fs_dio_alloc(g_fd, (size_t)SCAN_MAX * PAGE,
	    (void **)&buf)) != XTC_OK) {
		xtc_dio_sched_destroy(g);
		return rc;
	}
	for (pass = 0; pass < SCAN_PASSES; pass++) {
		for (pg = 0; pg < NPAGES; pg += (uint32_t)depth) {
			xtc_dio_sched_current(g, &depth);
			if ((uint32_t)depth > NPAGES - pg)
				depth = (int)(NPAGES - pg);
			t0 = xtc_clock_mono();
			if ((b = scan_batch(buf, pg, depth)) < 0) {
				rc = XTC_E_IO;
				goto out;
			}
			t1 = xtc_clock_mono();
			bad += b;
			reads += depth;
			xtc_dio_sched_report(g, (double)depth * 1e9 /
			    (double)(t1 > t0 ? t1 - t0 : 1));
		}
	}
	printf("scan: %d passes, %d page reads in batches the tuner sized, "
	    "%d bad pages\n", SCAN_PASSES, reads, bad);
	check(reads == SCAN_PASSES * (int)NPAGES && bad == 0,
	    "every scanned page read back intact");
	xtc_dio_sched_best(g, &best, &best_fit);
	if (verbose)
		printf("  tuner: generation %llu, best depth %d at %.0f "
		    "pages/s, mutation rate %.2f\n",
		    (unsigned long long)xtc_dio_sched_generation(g), best,
		    best_fit, xtc_dio_sched_mutation_rate(g));
out:
	xtc_fs_dio_free(buf);
	xtc_dio_sched_destroy(g);
	return rc;
}

/*
 * The scattered read.  A buffer pool reading a run of pages ahead puts
 * them in whichever frames are free, which are seldom adjacent; one
 * vectored read fills them all.  The frames are taken in reverse order
 * from the far end of the pool, so no two are neighbours.
 */
static int
scatter(void)
{
	struct iovec iov[4];
	const uint32_t first = 8;
	size_t n = 0;
	int i, rc, bad = 0;

	memset(g_frames, 0, (size_t)NPAGES * PAGE);
	for (i = 0; i < 4; i++) {
		iov[i].iov_base = g_frames + (size_t)(NPAGES - 1 - 2 * i) * PAGE;
		iov[i].iov_len = PAGE;
	}
	rc = xtc_aio_preadv(g_fd, iov, 4, (int64_t)first * PAGE, &n);
	if (rc != XTC_OK)
		return rc;
	for (i = 0; i < 4; i++)
		if (!page_ok(iov[i].iov_base, first + (uint32_t)i))
			bad++;
	printf("scatter: pages %u-%u read into 4 separate frames with one "
	    "call, %d bad pages\n", first, first + 3, bad);
	check(n == (size_t)4 * PAGE && bad == 0, "the vectored read");
	return XTC_OK;
}

/*
 * The backup.  xtc_bdev takes a device path or a plain file the same
 * way; on a device it reads the real geometry and opens direct.  Its
 * transfers must be whole logical sectors, so the copy unit is checked
 * against the probed size, and the image must fit in the capacity.
 * The buffers take the alignment xtc_bdev_mem_align reports for the
 * handle's descriptor (the device's DMA alignment when it opened direct,
 * 1 when it stayed buffered), or the page file's when that is stricter:
 * the copy reads the direct page file into them too.  The first chunk goes through
 * xtc_bdev_pwrite, which screens the transfer; the rest are queued on an
 * xtc_iosched write-behind queue over the handle's own descriptor
 * (xtc_bdev_get_fd, borrowed: it stays the handle's), so they go out in
 * batches.  A queued write skips xtc_bdev's alignment screen, which the
 * copy unit and the buffers already meet.
 */
static int
backup(void)
{
	xtc_bdev_t *b;
	xtc_iosched_opts_t o;
	xtc_iosched_t *s = NULL;
	uint8_t *src = NULL, *img = NULL;
	uint32_t lsec, psec;
	uint64_t cap, off;
	size_t align, fmem = 0, got = 0;
	ssize_t n;
	int rc, diffs = 0;

	if ((rc = xtc_bdev_open(g_image, XTC_BDEV_WRITE, &b)) != XTC_OK)
		return rc;
	lsec = xtc_bdev_logical_sector(b);
	psec = xtc_bdev_physical_sector(b);
	cap = xtc_bdev_capacity(b);
	if (CHUNK % lsec != 0 || cap < (uint64_t)FILE_BYTES) {
		printf("backup: %s cannot take the image (%u-byte sectors, "
		    "%llu bytes)\n", g_image, lsec, (unsigned long long)cap);
		xtc_bdev_close(b);
		return XTC_E_INVAL;
	}
	align = xtc_bdev_mem_align(b);
	/* The copy reads the page file into these buffers too, and that
	 * descriptor is direct when it could be: take the stricter of the
	 * two requirements (both are powers of two). */
	if (xtc_fs_dio_align(g_fd, &fmem, NULL, NULL) == XTC_OK && fmem > align)
		align = fmem;
	if (align < sizeof(void *))
		align = sizeof(void *);   /* xtc_aligned_alloc's minimum */
	/* A queued write holds its buffer until the flush, so the copy
	 * stages the whole file (FILE_BYTES) before flushing once. */
	src = xtc_aligned_alloc(align, (size_t)FILE_BYTES);
	img = xtc_aligned_alloc(align, CHUNK);
	if (src == NULL || img == NULL) {
		rc = XTC_E_NOMEM;
		goto out;
	}
	memset(&o, 0, sizeof o);
	if ((rc = xtc_bdev_get_fd(b, &o.fd)) != XTC_OK)
		goto out;
	o.batch_size = 8;
	if ((rc = xtc_iosched_create(&o, &s)) != XTC_OK)
		goto out;
	/* The first chunk takes the screened call, the rest the queue. */
	for (off = 0; off < (uint64_t)FILE_BYTES && rc == XTC_OK; off += CHUNK) {
		if (xtc_aio_pread(g_fd, src + off, CHUNK, (int64_t)off, &got) !=
		    XTC_OK || got != CHUNK)
			rc = XTC_E_IO;
		else if (off == 0)
			rc = xtc_bdev_pwrite(b, src, CHUNK, 0) == (ssize_t)CHUNK ?
			    XTC_OK : XTC_E_IO;
		else
			rc = xtc_iosched_write(s, src + off, CHUNK,
			    (int64_t)off);
	}
	if (rc == XTC_OK)
		rc = xtc_iosched_flush(s);
	xtc_iosched_destroy(s);
	if (rc != XTC_OK || (rc = xtc_bdev_flush(b)) != XTC_OK)
		goto out;
	for (off = 0; off < (uint64_t)FILE_BYTES; off += CHUNK) {
		n = xtc_bdev_pread(b, img, CHUNK, off);
		if (n != (ssize_t)CHUNK ||
		    xtc_aio_pread(g_fd, src, CHUNK, (int64_t)off, &got) !=
		    XTC_OK || got != CHUNK) {
			rc = XTC_E_IO;
			goto out;
		}
		if (memcmp(src, img, CHUNK) != 0)
			diffs++;
	}
	printf("backup: %lld bytes to an image of %u-byte sectors, flushed, "
	    "read back, %d differences\n", (long long)FILE_BYTES, lsec, diffs);
	check(diffs == 0, "the image matches the page file");
	if (verbose)
		printf("  image %s: physical sector %u, capacity %llu\n",
		    g_image, psec, (unsigned long long)cap);
out:
	xtc_aligned_free(src);
	xtc_aligned_free(img);
	xtc_bdev_close(b);
	return rc;
}

/* The coroutine: the phases in order, on the loop. */
static intptr_t
run(void *arg)
{
	static const char *const phase[] = { "load", "scan", "scatter",
		"backup" };
	int (*const fn[])(void) = { load, scan, scatter, backup };
	int i, rc;

	(void)arg;
	for (i = 0; i < 4; i++) {
		if ((rc = fn[i]()) != XTC_OK) {
			printf("%s failed: %s\n", phase[i], xtc_strerror(rc));
			failures++;
			return rc;
		}
	}
	return XTC_OK;
}

/* Make an empty file with a unique name from tmpl; close it. */
static int
make_temp(char *tmpl)
{
	int fd, rc;

	if ((rc = xtc_fs_mkstemp(tmpl, &fd)) != XTC_OK)
		return rc;
	return xtc_fs_close(fd);
}

/*
 * Setup, off the loop (blocking calls are fine here): a unique page
 * file, reopened direct (a file system without direct I/O, such as
 * tmpfs, refuses that, and the program falls back to a buffered
 * descriptor), sized and preallocated, and the size made durable.  The
 * default backup image is a second temp file of the same size.
 */
static int
setup(void)
{
	xtc_fs_stat_t st = XTC_FS_STAT_INIT;
	char dir[512];
	int rc, fd;

	if (xtc_fs_tmpdir(dir, sizeof dir) != XTC_OK)
		snprintf(dir, sizeof dir, "/tmp");
	snprintf(g_path, sizeof g_path, "%s/pageio-XXXXXX", dir);
	if ((rc = make_temp(g_path)) != XTC_OK)
		return rc;
	g_direct = xtc_fs_open(g_path, XTC_FS_READ | XTC_FS_WRITE |
	    XTC_FS_DIRECT, &g_fd) == XTC_OK;
	if (!g_direct &&
	    (rc = xtc_fs_open(g_path, XTC_FS_READ | XTC_FS_WRITE, &g_fd)) !=
	    XTC_OK)
		return rc;
	/* Give the file its blocks now, where the platform can.  A direct
	 * write into a hole allocates its blocks under the file's lock, so
	 * the writes of a batch would queue behind each other instead of
	 * being in flight together.  Preallocating is an optimisation, so
	 * whatever makes it fail (a platform or file system without it, a
	 * full disk, an I/O error) the file is sized sparse instead; an
	 * error that matters then fails the load's writes. */
	if (xtc_aio_fallocate(g_fd, 0, FILE_BYTES, 0) != 0 &&
	    (rc = xtc_fs_ftruncate(g_fd, FILE_BYTES)) != XTC_OK)
		return rc;
	if ((rc = xtc_fs_fdatasync(g_fd)) != XTC_OK ||
	    (rc = xtc_fs_fstat(g_fd, &st)) != XTC_OK)
		return rc;
	check(st.bytes == FILE_BYTES && st.kind == XTC_FS_KIND_REGULAR,
	    "the page file has its size");
	if ((rc = xtc_fs_dio_alloc(g_fd, (size_t)FILE_BYTES,
	    (void **)&g_frames)) != XTC_OK)
		return rc;
	printf("pageio: %u pages of %u bytes in a %lld-byte page file\n",
	    NPAGES, PAGE, (long long)st.bytes);
	if (verbose)
		printf("  %s, %s\n", g_path, g_direct ? "direct I/O" :
		    "buffered (the file system refused direct I/O)");
	if (g_image[0] != '\0')
		return XTC_OK;
	g_image_is_temp = 1;
	snprintf(g_image, sizeof g_image, "%s/pageio-img-XXXXXX", dir);
	if ((rc = make_temp(g_image)) != XTC_OK ||
	    (rc = xtc_fs_open(g_image, XTC_FS_WRITE, &fd)) != XTC_OK)
		return rc;
	rc = xtc_fs_ftruncate(fd, FILE_BYTES);
	(void)xtc_fs_close(fd);
	return rc;
}

static void
usage(const char *argv0)
{
	printf("usage: %s [-v] [--image PATH]\n"
	    "Writes a %u-page file with direct I/O through a write-behind "
	    "queue, scans it with self-tuning read batches, reads a run "
	    "into scattered frames, and copies it to a backup image\n"
	    "through xtc_bdev.  --image writes the image to PATH, an "
	    "existing file or block device of at least %lld bytes (its "
	    "first %lld bytes are overwritten).\n", argv0, NPAGES,
	    (long long)FILE_BYTES, (long long)FILE_BYTES);
}

int
main(int argc, char **argv)
{
	xtc_loop_t *loop = NULL;
	xtc_task_t *task;
	int i, rc;

	for (i = 1; i < argc; i++) {
		if (strcmp(argv[i], "-v") == 0) {
			verbose = 1;
		} else if (strcmp(argv[i], "--image") == 0 && i + 1 < argc) {
			snprintf(g_image, sizeof g_image, "%s", argv[++i]);
		} else {
			usage(argv[0]);
			return strcmp(argv[i], "--help") == 0 ? 0 : 2;
		}
	}
	if ((rc = setup()) != XTC_OK) {
		printf("setup failed: %s\n", xtc_strerror(rc));
		failures++;
	} else if ((rc = xtc_loop_create(&loop)) != XTC_OK ||
	    (rc = xtc_coro_spawn(loop, run, NULL, &task)) != XTC_OK ||
	    (rc = xtc_loop_run(loop)) != XTC_OK) {
		printf("loop failed: %s\n", xtc_strerror(rc));
		failures++;
	}
	if (loop != NULL)
		xtc_loop_destroy(loop);
	xtc_fs_dio_free(g_frames);
	if (g_fd >= 0)
		(void)xtc_fs_close(g_fd);
	if (g_path[0] != '\0')
		(void)xtc_fs_unlink(g_path);
	if (g_image_is_temp)
		(void)xtc_fs_unlink(g_image);
	if (failures != 0) {
		printf("FAIL: %d check(s) failed\n", failures);
		return 1;
	}
	printf("OK\n");
	return 0;
}
