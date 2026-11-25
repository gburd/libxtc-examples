#!/usr/bin/env python3
"""Self-test of the legacy-recovery gate (test_legacy_reach.py).

Each plant gives the engine a way into the legacy one-file-WAL recovery:
a direct call from engine.c, a call through a new xstore.c helper that
the engine calls, and the address of a legacy entry point stored in a
table.  The gate must FAIL on each planted copy of the sources and pass
on the unplanted copy.  Exit 0 when it does, 1 otherwise.

Usage: test_legacy_selftest.py [DIR]   (default: the directory above
this script).
"""
import os
import shutil
import subprocess
import sys
import tempfile

# (name, file, the exact text, its replacement)
PLANTS = (
    ("engine.c calls xstore_recover", "engine.c",
     "\txstore_rowlog_sweep(g_xbt);\n\treturn SX_OK;\n",
     "\txstore_rowlog_sweep(g_xbt);\n"
     "\t(void)xstore_recover(g_xbt, g_xwal_path);\n\treturn SX_OK;\n"),
    ("engine.c reaches it through an xstore.c helper", "xstore.c",
     "void\nxstore_rowlog_sweep(bt_t *bt)\n{\n",
     "void\nxstore_rowlog_sweep(bt_t *bt)\n{\n"
     "\t(void)xstore_checkpoint_wal(bt, NULL, NULL);\n"),
    ("a table holds xstore_recover_inplace", "engine.c",
     "int\nsx_storage_open(const char *path, unsigned int n_frames)\n",
     "static void *const g_legacy_tab[] = { (void *)xstore_recover_inplace };"
     "\nint\nsx_storage_open(const char *path, unsigned int n_frames)\n"),
)


def gate(gate_py, d):
    return subprocess.run([sys.executable, "-B", gate_py, d],
                          stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT).returncode


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    root = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(here)
    gate_py = os.path.join(here, "test_legacy_reach.py")
    bad = 0
    tmp = tempfile.mkdtemp(prefix="legacy-selftest-")
    try:
        srcs = [f for f in os.listdir(root) if f.endswith(".c")]
        for f in srcs:
            shutil.copy(os.path.join(root, f), tmp)
        if gate(gate_py, tmp) != 0:
            print("  [legacy-selftest] FAIL: the gate fails the clean tree")
            bad = 1
        for name, f, old, new in PLANTS:
            text = open(os.path.join(root, f), encoding="ascii").read()
            if text.count(old) != 1:
                print("  [legacy-selftest] FAIL: plant '%s' does not apply"
                      % name)
                bad = 1
                continue
            with open(os.path.join(tmp, f), "w", encoding="ascii") as fh:
                fh.write(text.replace(old, new))
            if gate(gate_py, tmp) == 0:
                print("  [legacy-selftest] FAIL: the gate passes '%s'" % name)
                bad = 1
            shutil.copy(os.path.join(root, f), tmp)
    finally:
        shutil.rmtree(tmp)
    if not bad:
        print("  [legacy-selftest] OK: the gate fails all %d plants and "
              "passes the clean tree" % len(PLANTS))
    return bad


if __name__ == "__main__":
    sys.exit(main())
