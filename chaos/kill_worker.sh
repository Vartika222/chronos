#!/usr/bin/env bash
# Phase 4 proof: two servers, three workers, SIGKILL one worker mid-run, then check invariants.
# Passes only if every workflow completes, every step succeeded exactly once, history has no
# gaps, and the kill really interrupted work (at least one LEASE_EXPIRED attempt).
#
#   DATABASE_URL=postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable chaos/kill_worker.sh
set -euo pipefail

: "${DATABASE_URL:?set DATABASE_URL}"
N=${WORKFLOWS:-20}
cd "$(dirname "$0")/.."
BIN=$(mktemp -d)
PIDS=()
# ${PIDS[@]+...}: an empty array is "unbound" under set -u in bash 3.2 (macOS /bin/bash)
cleanup() { kill ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true; rm -rf "$BIN"; }
trap cleanup EXIT

go build -o "$BIN/chronos-server" ./cmd/chronos-server
go build -o "$BIN/order" ./examples/order
q() { psql "$DATABASE_URL" -XAtq "$@"; }

ADDR=:18181 "$BIN/chronos-server" >"$BIN/s1.log" 2>&1 & PIDS+=($!)
ADDR=:18182 "$BIN/chronos-server" >"$BIN/s2.log" 2>&1 & PIDS+=($!)
for port in 18181 18182; do
  for _ in $(seq 50); do curl -sf "localhost:$port/healthz" && break; sleep 0.2; done
done

SINCE=$(q -c "SELECT now()")
"$BIN/order" -url http://localhost:18181 -worker victim 2>/dev/null & VICTIM=$!; PIDS+=($VICTIM)
"$BIN/order" -url http://localhost:18181 -worker w2 2>/dev/null & PIDS+=($!)
"$BIN/order" -url http://localhost:18182 -worker w3 2>/dev/null & PIDS+=($!)
"$BIN/order" -url http://localhost:18182 -start "$N" >/dev/null

sleep 3
kill -9 "$VICTIM"
echo "killed worker 'victim' mid-run; waiting for its leases to expire and work to finish..."

for _ in $(seq 120); do
  [ "$(q -c "SELECT count(*) FROM workflow_execution WHERE created_at >= '$SINCE' AND status = 'RUNNING'")" = 0 ] && break
  sleep 1
done

psql "$DATABASE_URL" -X -v since="$SINCE" -v expected="$N" -f chaos/invariants.sql
IFS="|" read -r stuck short multi gaps twice _ _ _ _ expiries _ < <(q -v since="$SINCE" -v expected="$N" -f chaos/invariants.sql)
if [ "$stuck$short$multi$gaps$twice" = "00000" ] && [ "$expiries" -gt 0 ]; then
  echo "PASS: $N workflows completed despite the kill; $expiries interrupted attempts recovered"
else
  echo "FAIL"; tail -20 "$BIN/s1.log" "$BIN/s2.log"; exit 1
fi
