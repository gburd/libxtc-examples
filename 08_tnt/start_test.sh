#!/usr/bin/env bash
#-
# Copyright (c) 2026, The XTC Project -- All rights reserved.
# Use of this source code is governed by the ISC License.
#
# examples/08_tnt/start_test.sh -- the echo server's first moments.
#
#   usage: start_test.sh [SERVER]        (default ./tnt_echo)
#
# Then, once, the server at its descriptor limit: with more connections
# than it can accept it must wait for one to close, not spin.
#
# The server's port accepts before its tnt runtime is up.  Two things
# must still work in that window, and each is tried on N fresh starts:
#
#   1. the first connection, made the moment the port accepts, is
#      echoed, and the server then stops on SIGTERM with exit status 0;
#   2. a SIGTERM sent the moment the port accepts stops the server, with
#      exit status 0.
#
# A listener that accepts before the runtime is up fails the first:
# xtc_tnt_spawn_on is valid only while the system runs, so that listener
# can only close what it accepted.  A server whose only stop request is
# its signal handler's can fail the second: if a request made before the
# runtime is up is not kept, that server runs until killed.
#
# Every wait here is bounded.  A server that does not exit within five
# seconds is killed and counted as a failure, and so is one that exits
# with any status but 0; its stderr is then shown.  Uses only bash
# (/dev/tcp).

set -u

SERVER="${1:-./tnt_echo}"
PORT="${TNT_ECHO_PORT:-17777}"
N="${TNT_START_RUNS:-20}"
pid=0

# The stderr of the server now running, shown if it does not stop cleanly.
log=$(mktemp "${TMPDIR:-/tmp}/tnt-start.XXXXXX") || exit 1
trap 'rm -f "$log"' EXIT

# Wait up to five seconds for the server to exit; kill it if it does not.
stopped() {
	for _ in $(seq 100); do
		kill -0 "$pid" 2>/dev/null || return 0
		sleep 0.05
	done
	kill -KILL "$pid" 2>/dev/null
	wait "$pid" 2>/dev/null
	return 1
}

# The server, sent a SIGTERM, exits within five seconds with status 0.
# If it does not, show what it wrote to stderr.
stopped_cleanly() {
	if stopped && wait "$pid"; then
		return 0
	fi
	cat "$log" >&2
	return 1
}

# Wait up to five seconds until nothing answers on the port.  The kernel
# takes an io_uring apart after its process is gone, and may hold the
# listening socket for a moment: the next server then cannot bind, or
# its first client reaches the last one's socket.
port_free() {
	for _ in $(seq 500); do
		{ exec 8<>"/dev/tcp/127.0.0.1/$PORT"; } 2>/dev/null || return 0
		exec 8<&- 8>&-
		sleep 0.01
	done
	return 1
}

# Start a server and connect fd 9 to it the moment its port accepts.
start() {
	local end=$((SECONDS + 5))
	port_free || return 1
	"$SERVER" "$PORT" 2 2>"$log" &
	pid=$!
	while [ "$SECONDS" -le "$end" ]; do
		{ exec 9<>"/dev/tcp/127.0.0.1/$PORT"; } 2>/dev/null && return 0
		kill -0 "$pid" 2>/dev/null || return 1
	done
	return 1
}

if [ ! -x "$SERVER" ]; then
	echo "FAIL: $SERVER not built" >&2
	exit 1
fi

lost=0
hung=0
for _ in $(seq "$N"); do
	reply=""
	if ! start || ! printf 'hello' >&9 ||
	    ! IFS= read -r -t 5 -N 5 -u 9 reply 2>/dev/null ||
	    [ "$reply" != hello ]; then
		lost=$((lost + 1))
	fi
	exec 9<&- 9>&-
	kill -TERM "$pid" 2>/dev/null
	stopped_cleanly || hung=$((hung + 1))
done
echo "first connection: $((N - lost)) of $N echoed"

unstopped=0
for _ in $(seq "$N"); do
	ok=1
	start || ok=0
	kill -TERM "$pid" 2>/dev/null
	exec 9<&- 9>&-
	stopped_cleanly || ok=0
	[ "$ok" -eq 1 ] || unstopped=$((unstopped + 1))
done
echo "SIGTERM during start-up: $((N - unstopped)) of $N stopped cleanly"

# Set cpu to the CPU seconds used by this shell's finished children.
# (times counts for the shell it runs in, so it cannot be in a pipe.)
child_cpu() {
	times >"$log"
	cpu=$(awk 'NR == 2 { gsub(/[ms]/, " "); print $1*60 + $2 + $3*60 + $4 }' \
	    "$log")
}

# 60 connections to a server that may have 40 descriptors, held for 2 s.
# One that retries accept without a pause uses all of a CPU meanwhile.
limit=$(ulimit -Sn)
ulimit -Sn 40
start || echo "the server did not start with 40 descriptors" >&2
ulimit -Sn "$limit"
held=()
for _ in $(seq 60); do
	{ exec {fd}<>"/dev/tcp/127.0.0.1/$PORT"; } 2>/dev/null && held+=("$fd")
done
sleep 2
for fd in "${held[@]}"; do
	exec {fd}>&-
done
reply=""
exec 9<&- 9>&-
{ exec 9<>"/dev/tcp/127.0.0.1/$PORT"; } 2>/dev/null && printf 'hello' >&9 &&
    IFS= read -r -t 5 -N 5 -u 9 reply 2>/dev/null
exec 9<&- 9>&-
child_cpu
before=$cpu
kill -TERM "$pid" 2>/dev/null
stopped_cleanly || hung=$((hung + 1))
child_cpu
cpu=$(awk -v a="$cpu" -v b="$before" 'BEGIN { print a - b }')
echo "60 connections, 40 descriptors: ${#held[@]} held, $cpu s of CPU," \
    "then a connection was echoed '$reply'"
full=0
if [ "$reply" != hello ] || awk -v c="$cpu" 'BEGIN { exit !(c > 1) }'; then
	full=1
fi

if [ "$lost" -eq 0 ] && [ "$hung" -eq 0 ] && [ "$unstopped" -eq 0 ] &&
    [ "$full" -eq 0 ]; then
	echo "PASS: tnt echo start-up"
	exit 0
fi
echo "FAIL: tnt echo start-up ($lost lost, $hung did not stop cleanly" \
    "after serving, $unstopped did not stop cleanly during start-up," \
    "$full failed at the descriptor limit)"
exit 1
