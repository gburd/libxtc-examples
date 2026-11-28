#!/usr/bin/env python3
"""Self-test of the read-error gate (test_rderr_sites.py).

Each plant below is a read check removed from xstore.c, at a call site
that reaches a B-tree or row-log read only through helpers (so a gate
that looks one level deep misses it: the 16f9d17 gate did, on all
three).  The gate must FAIL on each planted copy of the sources and pass
on the unplanted copy.  Exit 0 when it does, 1 otherwise.

Usage: test_rderr_selftest.py [DIR]   (DIR holds the sources; default:
the directory above this script).
"""
import os
import shutil
import subprocess
import sys
import tempfile

# (name, file, the exact text, its planted replacement)
PLANTS = (
    ("ww_probe tests > 0", "xstore.c",
     "\t\tif ((r = xs_newer_than(bt, ws[i].tableid, ws[i].rowid,\n"
     "\t\t    ws[i].base)) != 0) {\n\t\t\t*bad = ws[i].tableid;",
     "\t\tif ((r = xs_newer_than(bt, ws[i].tableid, ws[i].rowid,\n"
     "\t\t    ws[i].base)) > 0) {\n\t\t\t*bad = ws[i].tableid;"),
    ("ssi_validate drops r < 0", "xstore.c",
     "\t\tif (r < 0) {                 /* unread: nothing is proven */\n"
     "\t\t\txs_rd_err_tid(cx, cx->rset[i].tableid, r);\n"
     "\t\t\treturn r;\n\t\t}\n",
     ""),
    ("row_exists_txn returns r > 0", "xstore.c",
     "\tr = xs_row_live(cx->bt, tableid, rowid);\n\tif (r < 0) {\n"
     "\t\txs_rd_err_tid(cx, tableid, r);\n\t\treturn -1;\n\t}\n"
     "\treturn r;",
     "\tr = xs_row_live(cx->bt, tableid, rowid);\n\treturn r > 0;"),
)
FILES = ("xstore.c", "xstore_legacy.c", "vexec.c", "engine.c", "btree.h")


def gate(gate_py, d):
    return subprocess.run([sys.executable, gate_py, d],
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True).returncode


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    root = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(here)
    gate_py = os.path.join(here, "test_rderr_sites.py")
    bad = 0
    with tempfile.TemporaryDirectory() as d:
        for f in FILES:
            shutil.copy(os.path.join(root, f), d)
        if gate(gate_py, d) != 0:
            print("  [rderr-self] FAIL: the gate fails the unplanted sources")
            return 1
        for name, f, old, new in PLANTS:
            src = open(os.path.join(root, f), encoding="ascii").read()
            if src.count(old) != 1:
                print("  [rderr-self] FAIL: plant '%s' does not apply "
                      "(the code moved: update the plant)" % name)
                bad = 1
                continue
            with open(os.path.join(d, f), "w", encoding="ascii") as o:
                o.write(src.replace(old, new))
            if gate(gate_py, d) == 0:
                print("  [rderr-self] FAIL: the gate passes with plant '%s'"
                      % name)
                bad = 1
            shutil.copy(os.path.join(root, f), d)
    if bad:
        return 1
    print("  [rderr-self] OK: the gate catches all %d plants" % len(PLANTS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
