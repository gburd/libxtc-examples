/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/33_confd/confd.c -- a server's settings, shaped like
 * PostgreSQL's: registered with a kind, a default and bounds, loaded
 * from a postgresql.conf-style file, and shown with SHOW.
 *
 * Each setting is registered once with xtc_cfg_register: its name, a
 * one-line description, its kind (bool, int, int64, double, string or
 * enum), its default, and for a number its bounds.  The program then
 * writes a configuration file and loads it with xtc_cfg_load_file,
 * which parses each value by the kind its name was registered with and
 * applies it through the same checks a direct set goes through.  A line
 * for an unknown name, or a value out of bounds, is skipped, not fatal:
 * a server must come up even when one line of its file is wrong, so the
 * load returns how many lines it applied and the program says how many
 * it skipped.
 *
 * SHOW reads a setting by name.  The name alone does not say how to
 * read it, so SHOW asks xtc_cfg_kind first and then calls the getter of
 * that kind.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <xtc.h>

static const char *const level_labels[] = { "debug", "info", "warning",
	"error", NULL };

/* The file the server starts with.  Two lines are wrong on purpose. */
static const char conf_text[] =
    "# confd.conf\n"
    "max_connections = 200\n"
    "work_mem = 8388608            # 8 MiB, in bytes\n"
    "random_page_cost = 1.1\n"
    "log_min_messages = warning\n"
    "application_name = 'confd demo'\n"
    "fsync = on\n"
    "shared_buffers = 128MB        # not a setting this server has\n"
    "max_connections = 0           # below the minimum: skipped\n";

/* Register the server's settings.  Returns 0, or -1 if one fails. */
static int
settings_register(void)
{
	xtc_cfg_spec_t s[6];
	int i;

	for (i = 0; i < 6; i++)
		s[i] = (xtc_cfg_spec_t)XTC_CFG_SPEC_INIT;
	s[0].name = "max_connections";
	s[0].short_desc = "most client connections at once";
	s[0].kind = XTC_CFG_INT;
	s[0].dflt.d_int = 100;
	s[0].min_int = 1;
	s[0].max_int = 10000;
	s[1].name = "work_mem";
	s[1].short_desc = "memory for one sort or hash, in bytes";
	s[1].kind = XTC_CFG_INT64;
	s[1].dflt.d_int64 = 4LL << 20;
	s[1].min_int = 64LL << 10;
	s[1].max_int = 1LL << 40;
	s[2].name = "random_page_cost";
	s[2].short_desc = "planner cost of a random page read";
	s[2].kind = XTC_CFG_DOUBLE;
	s[2].dflt.d_double = 4.0;
	s[2].min_double = 0.0;
	s[2].max_double = 1000.0;
	s[3].name = "log_min_messages";
	s[3].short_desc = "least severe message that is logged";
	s[3].kind = XTC_CFG_ENUM;
	s[3].dflt.d_enum = 1;
	s[3].enum_labels = level_labels;
	s[3].n_enum_labels = 4;
	s[4].name = "application_name";
	s[4].short_desc = "name reported for this server";
	s[4].kind = XTC_CFG_STRING;
	s[4].dflt.d_string = "";
	s[5].name = "fsync";
	s[5].short_desc = "flush writes to disk before acknowledging";
	s[5].kind = XTC_CFG_BOOL;
	s[5].dflt.d_bool = 1;
	for (i = 0; i < 6; i++)
		if (xtc_cfg_register(&s[i]) != XTC_OK)
			return -1;
	return 0;
}

/* SHOW name: print the setting's current value the way its kind reads. */
static void
show(const char *name)
{
	xtc_cfg_kind_t kind;
	const char *str;
	int64_t i64;
	double d;
	int i;

	if (xtc_cfg_kind(name, &kind) != XTC_OK) {
		printf("SHOW %s: unrecognized setting\n", name);
		return;
	}
	printf("SHOW %s: ", name);
	switch (kind) {
	case XTC_CFG_BOOL:
		(void)xtc_cfg_get_bool(name, &i);
		printf("%s\n", i ? "on" : "off");
		break;
	case XTC_CFG_INT:
		(void)xtc_cfg_get_int(name, &i);
		printf("%d\n", i);
		break;
	case XTC_CFG_INT64:
		(void)xtc_cfg_get_int64(name, &i64);
		printf("%lld\n", (long long)i64);
		break;
	case XTC_CFG_DOUBLE:
		(void)xtc_cfg_get_double(name, &d);
		printf("%g\n", d);
		break;
	case XTC_CFG_STRING:
		(void)xtc_cfg_get_string(name, &str);
		printf("'%s'\n", str != NULL ? str : "");
		break;
	case XTC_CFG_ENUM:
		(void)xtc_cfg_get_enum(name, &i);
		printf("%s\n", level_labels[i]);
		break;
	}
}

/* Write conf_text to a new file in the temporary directory; path gets
 * its name.  Returns 0, or -1. */
static int
conf_write(char *path, size_t cap)
{
	size_t done;
	int fd;

	if (xtc_fs_tmpdir(path, cap) != XTC_OK ||
	    xtc_strlcat(path, "/confd.XXXXXX", cap) >= cap ||
	    xtc_fs_mkstemp(path, &fd) != XTC_OK)
		return -1;
	if (xtc_fs_pwrite(fd, conf_text, strlen(conf_text), 0, &done) !=
	        XTC_OK ||
	    done != strlen(conf_text)) {
		(void)xtc_fs_close(fd);
		return -1;
	}
	return xtc_fs_close(fd) == XTC_OK ? 0 : -1;
}

int
main(int argc, char **argv)
{
	static const char *const names[] = { "max_connections", "work_mem",
		"random_page_cost", "log_min_messages", "application_name",
		"fsync", "shared_buffers" };
	char path[512];
	size_t i;
	int applied;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Registers a server's settings, loads them from a "
		       "postgresql.conf-style file, and shows them.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	if (settings_register() != 0 || conf_write(path, sizeof path) != 0) {
		fprintf(stderr, "confd: setup failed\n");
		return 1;
	}
	printf("%d settings registered\n", xtc_cfg_count());
	applied = xtc_cfg_load_file(path);
	printf("loaded the file: %d lines applied, %d skipped\n", applied,
	    8 - applied);
	for (i = 0; i < sizeof names / sizeof names[0]; i++)
		show(names[i]);
	(void)xtc_fs_unlink(path);
	return applied == 6 ? 0 : 1;
}
