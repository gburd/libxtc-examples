#!/bin/bash
#
# Copyright (c) 2026, The XTC Project -- All rights reserved.
# Use of this source code is governed by the ISC License.
#
# SPDX-License-Identifier: ISC
#
# 06_sqlxtc/test/test_tmp_clean.sh
#	The server tests leave nothing behind.  Runs each one with TMPDIR
#	set to a new, empty directory and fails if anything is still there
#	when it ends, or if it left python bytecode beside the sources.
#
#	A store is the page file db.xstore, the file db.xstore.lock and the
#	directory db.xstore-wal, so a test's cleanup has to remove a tree:
#	unlinking a list of file names leaves the directory.
#
#	usage: test_tmp_clean.sh [SCRIPT...]   (default: test/test_sqlxtc_*.sh)
#	Not part of make test (make test-tmp-clean).  It sees only TMPDIR:
#	make test checks (test-tmp-names) that no test script spells out a
#	path under the system temporary directory instead.
set -u

DIR=$(cd "$(dirname "$0")" && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/sqlxtc-tmpclean.XXXXXX")
fail=0

# shellcheck disable=SC2317  # run by the EXIT trap
cleanup() {
    find "$WORK" -mindepth 1 -delete 2>/dev/null
    rmdir "$WORK" 2>/dev/null || true
}
trap cleanup EXIT

[ $# -gt 0 ] || set -- "$DIR"/test_sqlxtc_*.sh
for t in "$@"; do
    name=$(basename "$t" .sh)
    d=$WORK/$name
    mkdir "$d"
    pyc=$(dirname "$t")/__pycache__
    had_pyc=$([ -d "$pyc" ] && echo 1 || echo 0)
    if ! TMPDIR=$d bash "$t" > "$WORK/out" 2>&1; then
        echo "FAIL: $name failed:"
        tail -n 20 "$WORK/out"
        fail=1
    fi
    left=$(ls -A "$d")
    [ "$had_pyc" = 0 ] && [ -d "$pyc" ] && left="$left $pyc"
    if [ -n "$left" ]; then
        echo "FAIL: $name left behind: $(echo "$left" | tr '\n' ' ')"
        fail=1
    else
        echo "ok   $name left nothing in TMPDIR"
    fi
    find "$d" -mindepth 1 -delete 2>/dev/null
    rmdir "$d"
done
exit "$fail"
