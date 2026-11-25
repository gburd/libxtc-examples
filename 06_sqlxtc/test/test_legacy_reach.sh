#!/usr/bin/env bash
# examples/06_sqlxtc/test/test_legacy_reach.sh -- the engine cannot reach
# the legacy one-file-WAL recovery.
#
# Phase (b) keeps the recovery of sqlxtc 2.2 (xstore_legacy.c: a bare tree
# rebuilt from a one-file write-ahead log) for tests only, until phase (f)
# replaces it.  It is its own object, and the engine does not link it, so
# the linker decides whether the engine can reach it: a call, a function
# pointer, a macro or an inline wrapper in a header all leave an undefined
# reference to a symbol xstore_legacy.o defines.
#
# The gate checks three things, on objects the Makefile has built:
#   1. xstore_legacy.o defines the five entry points;
#   2. no engine object (the server's set plus the parser and executor,
#      every object of ENGINE_NATIVE) refers to any symbol xstore_legacy.o
#      defines, defined or undefined;
#   3. sqlxtc-server, linked without xstore_legacy.o, holds none of them.
# A selftest then plants a reference in a copy of one engine object (a
# call compiled from a one-line C file, linked in as an extra object) and
# checks that step 2 fails on it.
#
# Usage: test_legacy_reach.sh SERVER OBJ...   (run by make test-legacy-reach)
set -euo pipefail

server=$1
shift
legacy=xstore_legacy.o
entry="xstore_recover xstore_recover_ex xstore_recover_inplace \
xstore_checkpoint_wal xstore_fuzzy_checkpoint"
NM=${NM:-nm}

# The global symbols an object defines, and the ones it refers to.
defined() { "$NM" -g --defined-only "$1" | awk 'NF >= 3 { print $3 }' | sort -u; }
referenced() { "$NM" -g "$1" | awk '{ print $NF }' | sort -u; }

fail=0
leg=$(defined "$legacy")
for e in $entry; do
	if ! grep -qx "$e" <<<"$leg"; then
		echo "  [legacy] FAIL: $legacy does not define $e"
		fail=1
	fi
done

# check_objs OBJ...: print every engine object that names a legacy symbol.
check_objs() {
	local o hit
	for o in "$@"; do
		hit=$(comm -12 <(referenced "$o") <(printf '%s\n' "$leg"))
		[ -z "$hit" ] || echo "$o: $(tr '\n' ' ' <<<"$hit")"
	done
}

bad=$(check_objs "$@")
if [ -n "$bad" ]; then
	echo "  [legacy] FAIL: an engine object refers to the legacy recovery:"
	while IFS= read -r line; do echo "        $line"; done <<<"$bad"
	fail=1
fi
bad=$(comm -12 <(referenced "$server") <(printf '%s\n' "$leg") | tr '\n' ' ')
if [ -n "$bad" ]; then
	echo "  [legacy] FAIL: $server holds legacy symbols: $bad"
	fail=1
fi

# Selftest: an engine object that calls xstore_recover must fail step 2.
tmp=$(mktemp -d "${TMPDIR:-/tmp}/legacy-reach-XXXXXX")
trap 'rm -f "$tmp"/plant.c "$tmp"/plant.o; rmdir "$tmp"' EXIT
printf '%s\n' 'int xstore_recover(void *, const char *);' \
	'int plant(void *b) { return xstore_recover(b, "x"); }' > "$tmp/plant.c"
${CC:-cc} -c -o "$tmp/plant.o" "$tmp/plant.c"
if [ -z "$(check_objs "$tmp/plant.o")" ]; then
	echo "  [legacy] FAIL: the selftest's planted call was not seen"
	fail=1
fi

if [ "$fail" -ne 0 ]; then
	exit 1
fi
echo "  [legacy] OK: $# engine objects and $server name none of the" \
	"$(wc -l <<<"$leg") legacy symbols; the planted call is caught"
