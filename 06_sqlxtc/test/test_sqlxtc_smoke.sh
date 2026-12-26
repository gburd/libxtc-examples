#!/bin/bash
# examples/06_sqlxtc/test/test_sqlxtc_smoke.sh -- end-to-end smoke test.
# SAFETY: backgrounds the server with `nohup ... &` and captures its PID
# directly from $!.  Does NOT use `setsid`: that is a Linux coreutils
# binary absent on macOS/BSD, where it made this harness fail with
# "setsid: No such file or directory" (the server never started).  nohup
# alone already detaches from the controlling terminal; the EXIT trap
# below reaps the exact PID, so no session/process-group juggling or
# pgrep guessing is needed.  Matches the portable pattern in
# test_sqlxtc_mt.sh.
# NEVER use `timeout N ./binary` here; that has caused multi-hour hangs.
set -u

PORT=${PORT:-15433}
DIR=$(dirname "$0")
SVR_BIN=${SQLXTC_SERVER:-$DIR/../sqlxtc-server}
if [ ! -x "$SVR_BIN" ]; then
    echo "FAIL: $SVR_BIN not built"
    exit 1
fi
# The server keeps an in-memory database's store under its TMPDIR.
WORK=$(mktemp -d "${TMPDIR:-/tmp}/sqlxtc-smoke.XXXXXX")
LOGFILE=$WORK/log

# Kill stragglers from a previous run.
pkill -9 -f "sqlxtc-server.*-p $PORT" 2>/dev/null || true

# Background the server and capture its PID directly from $! (portable;
# no setsid, no pgrep).
TMPDIR=$WORK nohup "$SVR_BIN" -p "$PORT" -d :memory: \
    < /dev/null > "$LOGFILE" 2>&1 &
SVR_PID=$!

# shellcheck disable=SC2317  # run by the EXIT trap
cleanup() {
    # SIGTERM first: the server drains, closes its store and exits.
    kill -TERM "$SVR_PID" 2>/dev/null || true
    for _ in $(seq 1 50); do
        kill -0 "$SVR_PID" 2>/dev/null || break
        sleep 0.1
    done
    kill -9 "$SVR_PID" 2>/dev/null || true
    [ -n "${S2:-}" ] && kill -9 "$S2" 2>/dev/null
    find "$WORK" -mindepth 1 -delete 2>/dev/null
    rmdir "$WORK" 2>/dev/null || true
}
trap cleanup EXIT

# Give it a moment to bind, then confirm it is still alive AND actually
# accepting connections.  A fixed sleep races the listen socket becoming
# ready (the xstore engine open takes a beat), so poll the port instead:
# portable, and no longer flaky on a slow or loaded host.
ready=0
for _ in $(seq 1 50); do          # up to ~5s
    if ! kill -0 "$SVR_PID" 2>/dev/null; then
        echo "FAIL: server did not start"
        cat "$LOGFILE"
        exit 1
    fi
    if python3 - "$PORT" <<'PY' 2>/dev/null
import socket, sys
try:
    socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=1).close()
except OSError:
    sys.exit(1)
PY
    then
        ready=1
        break
    fi
    sleep 0.1
done
if [ "$ready" -ne 1 ]; then
    echo "FAIL: server did not become ready"
    cat "$LOGFILE"
    exit 1
fi

# Run the python checks.
python3 "$DIR/test_sqlxtc_smoke.py" "$PORT"
ST=$?
[ "$ST" -eq 0 ] || exit "$ST"

# A server that cannot start removes its in-memory store as well: a
# second one on the port in use gives up after retrying the bind for 2 s.
mkdir "$WORK/second"
TMPDIR=$WORK/second "$SVR_BIN" -p "$PORT" -d :memory: > "$WORK/second.log" 2>&1 &
S2=$!
for _ in $(seq 1 60); do
    kill -0 "$S2" 2>/dev/null || break
    sleep 0.1
done
if kill -0 "$S2" 2>/dev/null; then
    echo "FAIL: a second server on port $PORT did not exit"
    exit 1
fi
left=$(find "$WORK/second" -mindepth 1)
if [ -n "$left" ]; then
    echo "FAIL: a server that failed to start left its store:"
    echo "$left"
    exit 1
fi
exit 0
