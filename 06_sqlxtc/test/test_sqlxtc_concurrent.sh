#!/bin/bash
# 06_sqlxtc/test/test_sqlxtc_concurrent.sh -- Phase 3 concurrent stress.
set -u

PORT=${PORT:-15434}
DIR=$(dirname "$0")
SVR_BIN=$DIR/../sqlxtc-server
CLIENTS=${CLIENTS:-100}
QUERIES=${QUERIES:-100}

if [ ! -x "$SVR_BIN" ]; then
    echo "FAIL: $SVR_BIN not built"; exit 1
fi
WORK=$(mktemp -d "${TMPDIR:-/tmp}/sqlxtc-conc.XXXXXX")
LOGFILE=$WORK/log
DBFILE=$WORK/conc.db

pkill -9 -f "sqlxtc-server.*-p $PORT" 2>/dev/null || true

nohup "$SVR_BIN" -p "$PORT" -d "$DBFILE" -n 200 \
    < /dev/null > "$LOGFILE" 2>&1 &
SVR_PID=$!

sleep 0.5
# shellcheck disable=SC2317  # run by the EXIT trap
cleanup() {
    kill -9 "$SVR_PID" 2>/dev/null || true
    find "$WORK" -mindepth 1 -delete 2>/dev/null
    rmdir "$WORK" 2>/dev/null || true
}
trap cleanup EXIT

if ! kill -0 "$SVR_PID" 2>/dev/null; then
    echo "FAIL: server did not start"; cat "$LOGFILE"; exit 1
fi

python3 "$DIR/test_sqlxtc_concurrent.py" "$PORT" "$CLIENTS" "$QUERIES"
ST=$?

# Show server log on failure.
if [ $ST -ne 0 ]; then
    echo "--- server log ---"; tail -50 "$LOGFILE"
fi
exit $ST
