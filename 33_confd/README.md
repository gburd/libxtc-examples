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
