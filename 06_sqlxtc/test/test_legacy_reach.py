#!/usr/bin/env python3
"""Legacy-recovery gate: the engine cannot reach the one-file-WAL recovery.

Phase (b) keeps the legacy recovery (a bare tree rebuilt from a one-file
write-ahead log, then its row log loaded from that tree) for the tests
and two libxtc sim tiers, until phase (f) replaces it with in-place
recovery over the segmented WAL.  The engine must never take it: an
engine store's rows live in the row log, and a tree rebuilt from a
one-file log is not one.  This gate makes "tests only" mechanical.

LEGACY names the entry points.  The gate parses every non-test C source
of 06_sqlxtc (comments and strings blanked, the SQLXTC_VTAB regions
dropped: test_rderr_sites.py's parser), builds the call graph (a
function calls every name it mentions followed by "("), and computes
the functions that can reach a LEGACY name.  It fails if one of them is
not itself in LEGACY or in INSIDE (the legacy path's own helpers), or
if a reference to a LEGACY name sits outside any function (a table of
function pointers, say).  Taking a function's address without calling
it counts too: any mention of the name is an edge.

Exit 0 = clean, 1 = the engine can reach the legacy path.
Usage: test_legacy_reach.py [DIR]   (default: the directory above this
script).
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_rderr_sites import blank_vtab, functions, strip  # noqa: E402

# The legacy recovery's entry points (xstore.h) and the post-recovery
# row-log load.
LEGACY = {
    "xstore_recover", "xstore_recover_ex", "xstore_recover_inplace",
    "xstore_fuzzy_checkpoint", "xstore_checkpoint_wal", "xs_legacy_reload",
    "xs_rl_load",
}
# Helpers that belong to the legacy path: they may reach LEGACY names,
# and nothing outside the path may call them (they are checked as
# reachers like any other function, so an engine caller of one fails).
INSIDE = set()
NAME = re.compile(r"(?<![\w.>])([A-Za-z_]\w*)\s*\(")


def sources(root):
    """The non-test, non-benchmark C sources the engine links from."""
    out = []
    for f in sorted(os.listdir(root)):
        if not f.endswith(".c") or f.startswith(("test_", "p_", "bench_")):
            continue
        out.append(f)
    return out


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    root = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(here)
    calls = {}
    bad = []
    for f in sources(root):
        text = blank_vtab(strip(open(os.path.join(root, f),
                                     encoding="ascii").read()))
        fns = functions(text)
        spans = [(lo, hi) for _, _, lo, hi in fns]
        heads = {text.rfind("\n", 0, lo) for _, _, lo, _ in fns}
        for name, _, lo, hi in fns:
            calls.setdefault(name, set()).update(
                m.group(1) for m in NAME.finditer(text, lo, hi))
        # A legacy name used outside every function body.
        for m in re.finditer(r"(?<![\w.>])(" + "|".join(sorted(LEGACY)) +
                             r")\b", text):
            if any(lo <= m.start() < hi for lo, hi in spans):
                continue
            line = text[text.rfind("\n", 0, m.start()) + 1:
                        text.find("\n", m.start())]
            # A prototype names the function and opens its parameters.
            decl = re.search(r"\b" + m.group(1) + r"\s*\(", line) and \
                "=" not in line and "{" not in line
            defn = m.start() == text.rfind("\n", 0, m.start()) + 1 and any(
                h < m.start() for h in heads) and re.match(
                r"^" + m.group(1) + r"\s*\(", line)
            if not decl and not defn:
                bad.append("%s:%d: %s referenced outside a function" %
                               (f, text.count("\n", 0, m.start()) + 1,
                                m.group(1)))
    reach = set(LEGACY)
    grew = True
    while grew:
        grew = False
        for fn, cs in calls.items():
            if fn not in reach and cs & reach:
                reach.add(fn)
                grew = True
    for fn in sorted(reach - LEGACY - INSIDE):
        path = sorted(calls.get(fn, set()) & reach)
        bad.append("%s() reaches the legacy recovery (via %s)" %
                   (fn, ", ".join(path)))
    if bad:
        print("  [legacy] FAIL: the engine can reach the one-file-WAL "
              "recovery (tests only until phase (f)):")
        for b in bad:
            print("        " + b)
        return 1
    print("  [legacy] OK: %d sources, no caller of the legacy recovery "
          "outside it" % len(sources(root)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
