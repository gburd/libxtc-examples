#!/bin/bash
#
# Copyright (c) 2026, The XTC Project -- All rights reserved.
# Use of this source code is governed by the ISC License.
#
# SPDX-License-Identifier: ISC
#
# 06_sqlxtc/bench/run_concurrency.sh
#	The storage redesign's concurrency gate (REVIEW-phaseb B2): two
#	sqlxtc-server builds, A and B, interleaved over ROUNDS rounds (the
#	order swaps each round, so drift on a shared host falls on both).
#	Each run gets a fresh store: -t LOOPS, --storage-frames=FRAMES, 200k
#	rows of 200 B, then CONNS connections for SECS seconds per shape:
#	point, range, update, insert, delete (the rows insert wrote), mixed.
#	The 1-minute load average is printed after each shape: state it next
#	to any number taken from this.
#
#	Two store shapes (SHAPE):
#	  load    the shapes run right after the load, so the load's last
#	          rows (up to the nursery's bound, 65536) are still in the
#	          row log's nursery: the worst case for scans until a flush.
#	  steady  a WARM-second write pass first (the client's "write" shape:
#	          inserts of new keys and updates of the loaded rows, CONNS
#	          connections), so the nursery has filled, flushed and cycled
#	          as it does under a write load, and holds what that load left
#	          (below its bound).  The number an operator sees on a store
#	          that is being written to.
#	Every shape's output carries the server's SHOW STORAGE line before
#	and after it (nursery rows, runs, flushes).  Each phase inserts keys
#	above every earlier phase's (INSBASE 1 warm, 2 insert, 4 mixed), as
#	an append load does, and mixed deletes the rows it inserted.
#
#	usage: run_concurrency.sh SERVER_A SERVER_B OUTDIR
#	  env: ROUNDS (3) SECS (20) LOOPS (8) CONNS (64) FRAMES (65536)
#	       SHAPE (load) WARM (60)
#	       CLIENT (./bench_sx_concurrency, built by
#	       `make bench_sx_concurrency`)
#	Output lines: "rN A|B SHAPE: <bench line>", "rN A|B SHAPE la X".
#	Summarize with: grep -v ' la ' OUT | sort -k3,3 -k2,2
#
set -u

A=${1:?server A}; B=${2:?server B}; OUT=${3:?outdir}
ROUNDS=${ROUNDS:-3}; SECS=${SECS:-20}; LOOPS=${LOOPS:-8}
CONNS=${CONNS:-64}; FRAMES=${FRAMES:-65536}
SHAPE=${SHAPE:-load}; WARM=${WARM:-60}
DIR=$(cd "$(dirname "$0")" && pwd)
CLIENT=${CLIENT:-$DIR/../bench_sx_concurrency}
mkdir -p "$OUT"
[ -x "$CLIENT" ] || { echo "no client: $CLIENT (make bench_sx_concurrency)"; exit 2; }

free_port() {
    python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

# one_build ROUND NAME SERVER: a fresh store, every shape, then a clean stop.
one_build() {
    local r=$1 n=$2 srv=$3 st=$OUT/s-$2-$1 port sp s ni
    port=$(free_port)
    "$srv" -p "$port" -t "$LOOPS" -d "$st" --storage-frames="$FRAMES" \
        > "$OUT/srv-$n-$r.log" 2>&1 &
    sp=$!
    for _ in $(seq 1 100); do
        "$CLIENT" "$port" 1 0 ping > /dev/null 2>&1 && break
        sleep 0.1
    done
    timeout 900 "$CLIENT" "$port" 1 0 load || echo "r$r $n: load failed"
    if [ "$SHAPE" = steady ]; then
        INSBASE=1 timeout $((WARM + 60)) "$CLIENT" "$port" "$CONNS" "$WARM" \
            write "$r" > "$OUT/o-$n-$r-warm.txt" 2>&1
        grep storage "$OUT/o-$n-$r-warm.txt" | sed "s/^/r$r $n warm: /"
    fi
    for s in point range update insert delete mixed; do
        case $s in
        insert) INSBASE=2 timeout $((SECS + 60)) "$CLIENT" "$port" "$CONNS" \
                    "$SECS" insert "$r" > "$OUT/o-$n-$r-$s.txt" 2>&1
                ni=$(awk '/^insert/ {print $3}' "$OUT/o-$n-$r-$s.txt");;
        delete) INSBASE=3 DELBASE=2 DELN=$(( ${ni:-0} / CONNS + 1 )) \
                    timeout $((SECS + 60)) "$CLIENT" "$port" "$CONNS" "$SECS" \
                    delete "$r" > "$OUT/o-$n-$r-$s.txt" 2>&1;;
        mixed)  INSBASE=4 DELBASE=4 timeout $((SECS + 60)) "$CLIENT" "$port" \
                    "$CONNS" "$SECS" mixed "$r" > "$OUT/o-$n-$r-$s.txt" 2>&1;;
        *)      timeout $((SECS + 60)) "$CLIENT" "$port" "$CONNS" "$SECS" "$s" \
                    "$r" > "$OUT/o-$n-$r-$s.txt" 2>&1;;
        esac
        grep -v elapsed "$OUT/o-$n-$r-$s.txt" | sed "s/^/r$r $n $s: /"
        echo "r$r $n $s la $(cut -d' ' -f1 /proc/loadavg)"
    done
    kill -TERM "$sp"
    for _ in $(seq 1 60); do kill -0 "$sp" 2>/dev/null || break; sleep 0.5; done
    if kill -0 "$sp" 2>/dev/null; then
        echo "r$r $n: SIGTERM did not stop the server in 30 s"
        kill -9 "$sp"
    fi
    wait "$sp" 2>/dev/null
}

for r in $(seq 1 "$ROUNDS"); do
    if [ $((r % 2)) -eq 1 ]; then
        one_build "$r" A "$A"; one_build "$r" B "$B"
    else
        one_build "$r" B "$B"; one_build "$r" A "$A"
    fi
done
