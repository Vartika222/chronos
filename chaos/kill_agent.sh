#!/usr/bin/env bash
# Phase 7 proof: research agents on a fake LLM; SIGKILL their worker mid-run, then check that every
# run completed, that runs resumed from their saved calls, that no finished LLM call was paid for
# twice (only a call cut off by the kill may repeat), that 429s were retried, and that every saved
# call's token spend is recorded.
#
#   DATABASE_URL=postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable chaos/kill_agent.sh
set -euo pipefail

: "${DATABASE_URL:?set DATABASE_URL}"
N=${RUNS:-6}
CALLS=8
cd "$(dirname "$0")/.."
BIN=$(mktemp -d)
PIDS=()
# ${PIDS[@]+...}: an empty array is "unbound" under set -u in bash 3.2 (macOS /bin/bash)
cleanup() { kill ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true; rm -rf "$BIN"; }
trap cleanup EXIT

go build -o "$BIN/chronos-server" ./cmd/chronos-server
go build -o "$BIN/agent" ./examples/agent
q() { psql "$DATABASE_URL" -XAtq "$@"; }

"$BIN/agent" -fake-llm :18282 -fake-429 3 -fake-latency 300ms 2>"$BIN/llm.log" & PIDS+=($!)
ADDR=:18181 CHRONOS_PROVIDER_LIMITS=llm=3 "$BIN/chronos-server" >"$BIN/s1.log" 2>&1 & PIDS+=($!)
for _ in $(seq 50); do curl -sf localhost:18181/healthz && curl -s localhost:18282/stats >/dev/null && break; sleep 0.2; done

SINCE=$(q -c "SELECT now()")
"$BIN/agent" -url http://localhost:18181 -worker victim -llm http://localhost:18282 2>/dev/null & VICTIM=$!; PIDS+=($VICTIM)
"$BIN/agent" -url http://localhost:18181 -start "$N" -calls "$CALLS" -approve >/dev/null

sleep 3 # past the 429 retries, a few calls into each research step (at most 3 at once: the provider limit)
kill -9 "$VICTIM"
echo "killed worker 'victim' mid-run; a new worker resumes once its leases expire..."
"$BIN/agent" -url http://localhost:18181 -worker w2 -llm http://localhost:18282 2>/dev/null & PIDS+=($!)

RUNS="FROM workflow_execution x WHERE x.def_name = 'research' AND x.created_at >= '$SINCE'"
for _ in $(seq 120); do
  [ "$(q -c "SELECT count(*) $RUNS AND x.status IN ('RUNNING', 'COMPENSATING')")" = 0 ] && break
  sleep 1
done

not_completed=$(q -c "SELECT count(*) $RUNS AND x.status <> 'COMPLETED'")
resumed=$(q -c "SELECT count(DISTINCT m.execution_id) FROM step_memo m
  JOIN step_execution s ON s.execution_id = m.execution_id AND s.step_id = m.step_id
  WHERE m.execution_id IN (SELECT x.id $RUNS) AND m.attempt < s.attempt")
expiries=$(q -c "SELECT count(*) FROM attempt a JOIN task t ON t.id = a.task_id
  WHERE t.execution_id IN (SELECT x.id $RUNS) AND a.result = 'LEASE_EXPIRED'")
saved=$(q -c "SELECT count(*) FROM step_memo m WHERE m.execution_id IN (SELECT x.id $RUNS)")
unpriced=$(q -c "SELECT count(*) FROM step_memo m WHERE m.execution_id IN (SELECT x.id $RUNS) AND (m.output_tokens = 0 OR m.cost_usd = 0)")
stats=$(curl -s localhost:18282/stats)
repeats=$(echo "$stats" | sed -E 's/.*repeats=([0-9]+).*/\1/')
limited=$(echo "$stats" | sed -E 's/.*rate_limited=([0-9]+).*/\1/')
want_saved=$((N * (CALLS + 1))) # research calls + one recheck call per run

echo "not_completed=$not_completed resumed_runs=$resumed lease_expiries=$expiries saved_calls=$saved/$want_saved unpriced=$unpriced fake_llm: $stats"
if [ "$not_completed" = 0 ] && [ "$resumed" -gt 0 ] && [ "$saved" = "$want_saved" ] && [ "$unpriced" = 0 ] \
   && [ "$repeats" -le "$expiries" ] && [ "$limited" = 3 ]; then
  echo "PASS: $N agent runs completed despite the kill; $resumed resumed from saved calls; $repeats call(s) cut off by the kill were repeated, no finished call was"
else
  echo "FAIL"; tail -20 "$BIN/s1.log"; exit 1
fi
