/*-
 * Copyright (c) 2026, The XTC Project -- All rights reserved.
 * Use of this source code is governed by the ISC License.
 *
 * SPDX-License-Identifier: ISC
 *
 * examples/06_sqlxtc/t_tmp.h
 *	Test-only helper: build an mkstemp template under $TMPDIR (default
 *	/tmp), so test scratch files land where the environment directs
 *	instead of always polluting /tmp.  CI and default runs are
 *	unaffected (TMPDIR unset -> /tmp).
 */
#ifndef SQLXTC_T_TMP_H
#define SQLXTC_T_TMP_H

#include <stdio.h>
#include <stdlib.h>

static inline void
t_tmpl(char *out, size_t cap, const char *prefix)
{
	const char *d = getenv("TMPDIR");
	if (d == NULL || d[0] == '\0')
		d = "/tmp";
	snprintf(out, cap, "%s/%s-XXXXXX", d, prefix);
}

/* Shared check macro for the hand-rolled (non-munit) tests.  A failed
 * CK records file:line and sets g_fail; the test's main() returns
 * g_fail at the end, so every failure is reported, not just the first.
 * Each test translation unit gets its own g_fail.  Marked maybe-unused
 * so a test that includes this only for t_tmpl() (and never uses CK)
 * does not trip -Wunused-variable / -Werror.  Define T_NO_GFAIL before
 * including to suppress it entirely (for a unit that declares its own,
 * e.g. an atomic g_fail). */
#ifndef T_NO_GFAIL
#if defined(__GNUC__) || defined(__clang__)
__attribute__((unused))
#endif
static int g_fail;
#endif
#ifndef CK
#define CK(c) do {                                                        \
	if (!(c)) {                                                       \
		fprintf(stderr, "FAIL %s:%d %s\n", __FILE__, __LINE__, #c); \
		g_fail = 1;                                              \
	}                                                                \
} while (0)
#endif

#include <dirent.h>
#include <string.h>
#include <unistd.h>

/* Remove the directory `dir` and the files in it (it holds no
 * subdirectory).  0, or -1 if the directory is still there. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((unused))
#endif
static int
t_dir_rm(const char *dir)
{
	char p[1400];
	DIR *dh;
	struct dirent *e;

	if ((dh = opendir(dir)) == NULL)
		return -1;
	while ((e = readdir(dh)) != NULL) {
		if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0)
			continue;
		snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
		(void)unlink(p);
	}
	closedir(dh);
	return rmdir(dir);
}

/* Remove a native store: the page file `path` and the directory
 * `path`-wal with the WAL segments, MANIFEST and run files in it, so
 * the path can be reused for a fresh store.  Test helper; errors are
 * ignored (a store that was never opened has neither). */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((unused))
#endif
static void
t_store_rm(const char *path)
{
	char d[1100], p[1400];

	(void)unlink(path);
	snprintf(d, sizeof d, "%s-wal", path);
	if (t_dir_rm(d) != 0)
		(void)unlink(d);             /* a one-file log */
	snprintf(p, sizeof p, "%s.dwb", path);
	(void)unlink(p);
}

#endif /* SQLXTC_T_TMP_H */
