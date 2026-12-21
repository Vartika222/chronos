#!/usr/bin/env bash
# Phase 11 experiments on the cluster from up.sh. Each ends with the invariants of chaos/invariants.sql.
#   deploy/kind/run.sh surge [workflows]      all runs at once under Chaos Mesh faults; KEDA scales the workers
#   deploy/kind/run.sh failover [workflows]   the Postgres primary is killed twice mid-run
# Writes <name>.log (the driver's output) and <name>-scaling.csv (seconds, worker pods, primary) to $OUT (default .).
set -euo pipefail
cd "$(dirname "$0")/../.."
kind=${1:?surge or failover}
out=${OUT:-.}/$kind
k() { kubectl --context kind-chronos -n chronos "$@"; }
primary() { k get cluster chronos-db -o jsonpath='{.status.currentPrimary}'; }
case $kind in surge) n=${2:-50000} ;; failover) n=${2:-20000} ;; *) echo "unknown experiment $kind" >&2; exit 2 ;; esac

healthy() { k wait cluster/chronos-db --for=jsonpath='{.status.readyInstances}'=3 --timeout=180s >/dev/null; }
healthy || { echo "the database needs all 3 instances first" >&2; exit 1; }
cleanup() { k delete -f deploy/kind/faults.yaml --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
k delete job chaos-driver --ignore-not-found >/dev/null
sed "s/WORKFLOWS/$n/" deploy/kind/driver.yaml | k apply -f - >/dev/null
k wait pod -l app=chaos-driver --for=condition=Ready --timeout=60s >/dev/null
[ "$kind" = surge ] && k apply -f deploy/kind/faults.yaml >/dev/null

began=$SECONDS kills=0
echo "seconds,worker_pods,primary" >"$out-scaling.csv"
drained=0
while :; do
  t=$((SECONDS - began))
  pods=$(k get pods -l app.kubernetes.io/instance=chronos-chaos --field-selector=status.phase=Running --no-headers 2>/dev/null | grep -vc Terminating || true)
  echo "$t,$pods,$(primary || true)" >>"$out-scaling.csv"
  if [ "$kind" = failover ] && [ $kills -lt 2 ] && [ $t -ge $((kills * 90 + 45)) ]; then
    old=$(primary)
    echo "${t}s: killing the primary, $old"
    k delete pod "$old" --grace-period=0 --force >/dev/null 2>&1
    kills=$((kills + 1))
  fi
  state=$(k get job chaos-driver -o jsonpath='{.status.succeeded}/{.status.failed}')
  if [ "$state" != / ]; then
    [ $drained = 0 ] && { drained=$t; cleanup; echo "driver finished after ${t}s; waiting for scale-down"; }
    { [ "$pods" -le 1 ] || [ $((t - drained)) -gt 300 ]; } && break
  fi
  sleep 5
done
k logs job/chaos-driver >"$out.log"
echo "worker pods: at most $(cut -d, -f2 "$out-scaling.csv" | tail -n +2 | sort -n | tail -1), now $pods"
sed '/^--- report/,$d' "$out.log" | grep -vE '^[0-9msh]+: '
healthy && echo "all 3 database instances are back" || { echo "FAIL: a killed database instance did not rejoin"; exit 1; }
[ "$state" = 1/ ]
