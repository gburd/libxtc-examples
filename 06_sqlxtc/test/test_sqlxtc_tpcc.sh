#!/bin/bash
# 06_sqlxtc/test/test_sqlxtc_tpcc.sh
# TPROC-C differential test: the Turso harness's 35 prepared statements
# (bound ? params over Quack) and HammerDB quackoltp.tcl's statements,
# each on its driver's schema, run through sqlxtc and python sqlite3 in
# lockstep; every result (and the UNIQUE error text) must match.

HERE="$(cd "$(dirname "$0")" && pwd)"   # 06_sqlxtc/test
SERVER="${SQLXTC_SERVER:-$HERE/../sqlxtc-server}"

if [ ! -x "$SERVER" ]; then
	echo "  [sqlxtc-tpcc] SKIP: $SERVER not built"
	exit 0
fi
if ! python3 -c "import sqlite3" 2>/dev/null; then
	echo "  [sqlxtc-tpcc] SKIP: python3 with sqlite3 not available"
	exit 0
fi

cd "$HERE"
out=$(python3 -B "$HERE/test_sqlxtc_tpcc.py" 2>&1)
rc=$?
printf '%s\n' "$out" | grep -E -A4 "FAIL" | head -60
printf '%s\n' "$out" | grep -E "^tpcc|^TPCC"
exit $rc
