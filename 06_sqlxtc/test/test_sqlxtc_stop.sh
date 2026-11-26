#!/bin/bash
#
# Copyright (c) 2026, The XTC Project -- All rights reserved.
# Use of this source code is governed by the ISC License.
#
# SPDX-License-Identifier: ISC
#
# 06_sqlxtc/test/test_sqlxtc_stop.sh
#	A clean stop under load, CYCLES times (default 20) on one store: a
#	server with the default 256-frame pool and a 1 MiB checkpoint (so
#	the row log flushes into runs and run pages are read from disk)
#	runs writers (single-row and multi-row writes, transactions large
#	enough to spill), snapshot readers (full scans and range scans) and
#	point readers, then gets SIGTERM at a random moment.  Each stop must
#	end with exit 0 within STOP_MS (default 20 s; the drain's own bound
#	is 10 s).  Each restart must hold every acknowledged insert.  Then
#	the same, CYCLES_HOT times (default 4), with 64 connections reading
#	16 hot rows over --storage-direct.  Then a SELECT that would run for
#	minutes, running at SIGTERM: it is cancelled when the drain's 5 s
#	grace ends, the client gets "statement cancelled", and the server
#	exits 0 before the 10 s bound.
#
#	The bug this guards: SIGTERM halted the loops with connection procs
#	still parked on a run-page read, holding a row-log stripe lock, a
#	page latch or an RCU read side, and the store's close then waited on
#	them forever (REVIEW-phaseb B1: 25 of 95 stops hung).  The server
#	now closes every connection before it stops the storage procs.
#
set -u

DIR=$(cd "$(dirname "$0")" && pwd)
SVR_BIN=${SQLXTC_SERVER:-$DIR/../sqlxtc-server}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/sqlxtc-stop.XXXXXX")

if [ ! -x "$SVR_BIN" ]; then
    echo "SKIP: $SVR_BIN not built"
    exit 0
fi
if ! command -v python3 >/dev/null 2>&1; then
    echo "SKIP: python3 not found"
    exit 0
fi

# shellcheck disable=SC2317  # run by the EXIT trap
cleanup() {
    find "$WORK" -mindepth 1 -delete 2>/dev/null
    rmdir "$WORK" 2>/dev/null || true
}
trap cleanup EXIT

cat > "$WORK/stop.py" <<'PY'
import atexit, json, os, random, signal, socket, subprocess, sys, threading, time

SVR, WORK = sys.argv[1], sys.argv[2]
CYCLES = int(os.environ.get("CYCLES", "20"))
CYCLES_HOT = int(os.environ.get("CYCLES_HOT", "4"))
STOP_MS = int(os.environ.get("STOP_MS", "20000"))
rnd = random.Random(int(os.environ.get("SEED", "7")))
FAIL = []


class Conn:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=60)
        self.f = self.s.makefile("rb")
        if not self.f.readline():
            raise EOFError

    def q(self, sql, params=None):
        m = {"q": sql}
        if params is not None:
            m["params"] = params
        self.s.sendall((json.dumps(m) + "\n").encode())
        rows = []
        while True:
            line = self.f.readline()
            if not line:
                raise EOFError
            r = json.loads(line)
            if "row" in r:
                rows.append(r["row"])
            elif "done" in r:
                return rows
            elif "err" in r:
                raise RuntimeError(r["err"])


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


LIVE = []             # the server, killed if this script dies first


@atexit.register
def kill_live():
    for p in LIVE:
        if p.poll() is None:
            p.kill()
            p.wait()


def start(args):
    port = free_port()
    log = open(os.path.join(WORK, "server.log"), "a")
    p = subprocess.Popen([SVR, "-p", str(port), "-t", "4",
                          "-d", os.path.join(WORK, "db")] + args,
                         stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    LIVE[:] = [p]
    for _ in range(400):
        if p.poll() is not None:
            break
        try:
            return p, port, Conn(port)
        except OSError:
            time.sleep(0.05)
    FAIL.append("the server did not start (rc %r)" % p.poll())
    return p, port, None


ACKED = set()          # keys of table a whose insert was acknowledged
alock = threading.Lock()
nextkey = [1]


def writer(port, stop, wid):
    """Writes on keys other writers write too, so a conflict ("could not
    serialize") is expected and retried; any other error fails the test."""
    r = random.Random(rnd.random())
    try:
        c = Conn(port)
        while not stop.is_set():
            try:
                write_one(c, r)
            except RuntimeError as e:
                if "shutting down" in str(e):
                    return
                if "serialize" not in str(e):
                    FAIL.append("writer %d: %s" % (wid, e))
                    return
                try:
                    c.q("ROLLBACK")
                except RuntimeError:
                    pass
    except (EOFError, OSError):
        pass


def write_one(c, r):
    x = r.random()
    if x < 0.4:
        with alock:
            k = nextkey[0]
            nextkey[0] += 1
        c.q("INSERT INTO a VALUES(?, ?)", [k, "a" * 100])
        with alock:
            ACKED.add(k)
        c.q("REPLACE INTO t VALUES(?, ?, ?)", [r.randrange(20000), k, "t" * 200])
    elif x < 0.6:
        c.q("UPDATE t SET v = v + 1 WHERE k = ?", [r.randrange(20000)])
    elif x < 0.75:
        lo = r.randrange(20000)
        c.q("UPDATE t SET v = v + 1 WHERE k BETWEEN ? AND ?", [lo, lo + 50])
    elif x < 0.85:
        c.q("DELETE FROM t WHERE k = ?", [r.randrange(20000)])
    else:
        # Past the 256 KiB spill mark: a STEAL transaction.
        lo = r.randrange(10) * 1008
        c.q("BEGIN")
        for i in range(lo, lo + 1008, 16):
            c.q("REPLACE INTO big VALUES " + ",".join("(?, ?)" for _ in range(16)),
                sum([[k, "b" * 400] for k in range(i, i + 16)], []))
        c.q("COMMIT")


def reader(port, stop, scan):
    r = random.Random(rnd.random())
    try:
        c = Conn(port)
        while not stop.is_set():
            if scan:
                c.q("BEGIN")
                c.q("SELECT count(*), sum(v) FROM t")
                c.q("SELECT count(*) FROM big")
                c.q("COMMIT")
            else:
                lo = r.randrange(20000)
                c.q("SELECT sum(v) FROM t WHERE k BETWEEN ? AND ?",
                    [lo, lo + 100])
                c.q("SELECT v, p FROM t WHERE k = ?", [r.randrange(20000)])
    except (EOFError, OSError):
        pass
    except RuntimeError as e:
        if "shutting down" not in str(e):
            FAIL.append("reader: %s" % e)


def hot(port, stop):
    try:
        c = Conn(port)
        k = 0
        while not stop.is_set():
            c.q("SELECT v, p FROM t WHERE k = ?", [k % 16])
            k += 1
    except (EOFError, OSError):
        pass
    except RuntimeError as e:
        if "shutting down" not in str(e):
            FAIL.append("hot reader: %s" % e)


def stop_server(p, what):
    """SIGTERM; 0 within STOP_MS, else a failure (and SIGKILL)."""
    p.send_signal(signal.SIGTERM)
    t0 = time.time()
    try:
        rc = p.wait(timeout=STOP_MS / 1000.0)
    except subprocess.TimeoutExpired:
        FAIL.append("%s: SIGTERM did not stop the server in %d ms" %
                    (what, STOP_MS))
        p.kill()
        p.wait()
        return None
    if rc != 0:
        FAIL.append("%s: the clean stop exited %d" % (what, rc))
    return time.time() - t0


def verify(c, what):
    got = set(row[0] for row in c.q("SELECT k FROM a"))
    with alock:
        lost = ACKED - got
    if lost:
        FAIL.append("%s: %d acknowledged inserts missing, e.g. %r" %
                    (what, len(lost), sorted(lost)[:3]))


def cycle(i, args, threads):
    p, port, c = start(args)
    if c is None:
        return None
    verify(c, "cycle %s" % i)
    stop = threading.Event()
    ths = [threading.Thread(target=f, args=(port, stop) + a)
           for f, a in threads]
    for t in ths:
        t.start()
    time.sleep(rnd.uniform(1.0, 3.0))
    with alock:
        n0 = len(ACKED)
    d = stop_server(p, "cycle %s" % i)
    stop.set()
    for t in ths:
        t.join(timeout=30)
    c.s.close()
    if os.environ.get("VERBOSE"):
        print("cycle %s: stop %s s, %d inserts acknowledged before it" %
              (i, "%.2f" % d if d is not None else "-", n0), flush=True)
    return d


p, port, c = start(["--checkpoint-mb=1"])
if c is not None:
    c.q("CREATE TABLE a(k INTEGER PRIMARY KEY, p TEXT)")
    c.q("CREATE TABLE t(k INTEGER PRIMARY KEY, v INTEGER, p TEXT)")
    c.q("CREATE INDEX t_v ON t(v)")
    c.q("CREATE TABLE big(k INTEGER PRIMARY KEY, p TEXT)")
    c.q("BEGIN")
    for i in range(0, 20000, 10):
        c.q("INSERT INTO t VALUES " + ",".join("(?, ?, ?)" for _ in range(10)),
            sum([[k, k, "t" * 200] for k in range(i, i + 10)], []))
    c.q("COMMIT")
    c.s.close()
    stop_server(p, "setup")
mixed = [(writer, (w,)) for w in range(4)] + [(reader, (True,))] * 2 + \
    [(reader, (False,))] * 2
worst = 0.0
for i in range(CYCLES):
    if FAIL:
        break
    d = cycle(i, ["--checkpoint-mb=1"], mixed)
    worst = max(worst, d or 0.0)
for i in range(CYCLES_HOT):
    if FAIL:
        break
    d = cycle("hot %d" % i, ["--checkpoint-mb=1", "--storage-direct"],
              [(hot, ())] * 64 + [(writer, (0,))])
    worst = max(worst, d or 0.0)
def long_statement():
    """A SELECT that runs far past the drain's 5 s grace, running at
    SIGTERM: it is cancelled at the grace (a scan checks for a pending
    kill), the client gets the cancel error, the server exits 0 well
    before the 10 s bound, and nothing acknowledged is lost."""
    p, port, c = start([])
    if c is None:
        return
    out = {}

    def run():
        try:
            q = Conn(port)
            q.q("SELECT count(*) FROM t a, t b, t c "
                "WHERE a.k < 2000 AND b.v > a.v AND c.v > b.v")
            out["r"] = "finished"
        except RuntimeError as e:
            out["r"] = str(e)
        except (EOFError, OSError) as e:
            out["r"] = "closed: %r" % e
    th = threading.Thread(target=run)
    th.start()
    time.sleep(1.0)
    t0 = time.time()
    p.send_signal(signal.SIGTERM)
    try:
        rc = p.wait(timeout=STOP_MS / 1000.0)
    except subprocess.TimeoutExpired:
        FAIL.append("long statement: SIGTERM did not stop the server")
        p.kill()
        p.wait()
        rc = None
    took = time.time() - t0
    th.join(timeout=30)
    c.s.close()
    if rc != 0 or took > 7.0:
        FAIL.append("long statement: exit %r after %.1f s (want 0, < 7 s)" %
                    (rc, took))
    if "cancelled" not in out.get("r", ""):
        FAIL.append("long statement: the client saw %r, not the cancel" %
                    out.get("r"))
    print("long statement: exit %r after %.1f s, the client saw %r" %
          (rc, took, out.get("r")), flush=True)


if not FAIL:
    long_statement()
if not FAIL:
    p, port, c = start([])
    if c is not None:
        verify(c, "final")
        c.s.close()
        stop_server(p, "final")
for f in FAIL:
    print("FAIL: " + f)
print("%d + %d stops, slowest %.2f s, %d acknowledged inserts" %
      (CYCLES, CYCLES_HOT, worst, len(ACKED)))
sys.exit(1 if FAIL else 0)
PY

python3 "$WORK/stop.py" "$SVR_BIN" "$WORK"
rc=$?
if [ "$rc" -ne 0 ]; then
    grep -E "sqlxtc: |draining|cancelling" "$WORK/server.log" | tail -5
    echo "FAIL: test_sqlxtc_stop"
    exit 1
fi
echo "OK: every clean stop under load ended, exit 0, nothing acknowledged lost"
exit 0
