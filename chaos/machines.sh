#!/usr/bin/env bash
# Chronos across real machines. This one runs Postgres's clients: two servers, the driver and one worker.
# Any other laptop on the same Wi-Fi joins as a worker with one printed command and needs nothing installed.
# Then break things by hand (close the lid, turn off its Wi-Fi) and see if the invariants still hold.
#
#   docker compose -f deploy/docker-compose.yml up -d postgres
#   chaos/machines.sh            # waits for one machine to join, then starts 30,000 runs (about 4 min on an M-series Mac)
#   SIM=2 chaos/machines.sh      # no second laptop: 2 Linux containers join instead, and one loses its network for 45 s
#
# Use it on a network you trust: the join command, with a key made for this run, is served to that network.
set -euo pipefail
export PSQL_PAGER=cat # print the results, do not open them in less
cd "$(dirname "$0")/.."
RUNS=${RUNS:-30000}
SIM=${SIM:-0}
JOIN=${JOIN:-1} # machines to wait for
[ "$SIM" -gt 0 ] && JOIN=$SIM
IP=${IP:-$(ipconfig getifaddr en0 2>/dev/null || hostname -I 2>/dev/null | awk '{print $1}')}
: "${IP:?could not find this machine\'s address on the network: set IP}"
ADMIN_URL=${DATABASE_URL:-postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable}
psql "$ADMIN_URL" -XAtqc "SELECT 1 FROM pg_database WHERE datname = 'chronos_machines'" | grep -q 1 ||
  psql "$ADMIN_URL" -Xqc "CREATE DATABASE chronos_machines"
DATABASE_URL=$(sed -E 's|^(postgres(ql)?://[^/]+)/[^?]*|\1/chronos_machines|' <<<"$ADMIN_URL")
CHRONOS_API_KEY=$(openssl rand -hex 16)
export DATABASE_URL CHRONOS_API_KEY
q() { psql "$DATABASE_URL" -XAtq "$@"; }

TMP=$(mktemp -d)
PIDS=()
BOXES=()
cleanup() {
  kill ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true
  wait 2>/dev/null || true # so bash does not report each one as "Terminated"
  [ ${#BOXES[@]} -eq 0 ] || docker rm -f "${BOXES[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "building..."
mkdir "$TMP/www"
go build -o "$TMP/chronos-server" ./cmd/chronos-server
go build -o "$TMP/chaos" ./cmd/chaos
for t in darwin-arm64 darwin-amd64 linux-arm64 linux-amd64 windows-amd64; do
  GOOS=${t%-*} GOARCH=${t#*-} CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$TMP/www/$t" ./cmd/chaos
done
FLAGS="-role worker -server http://$IP:18080 -payment http://$IP:8383 -concurrency 40"
cat >"$TMP/www/join" <<SH
set -e
os=\$(uname -s | tr A-Z a-z); arch=\$(uname -m)
case \$arch in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; esac
f=\$(mktemp)
if command -v curl >/dev/null; then curl -fsSo "\$f" "http://$IP:18099/\$os-\$arch"; else wget -qO "\$f" "http://$IP:18099/\$os-\$arch"; fi
chmod +x "\$f"
echo "joined as \$(hostname). Ctrl-C to leave."
CHRONOS_API_KEY=$CHRONOS_API_KEY exec "\$f" $FLAGS -id "\$(hostname)"
SH
cat >"$TMP/www/join.ps1" <<PS
\$f = "\$env:TEMP\\chronos-worker.exe"
Invoke-WebRequest "http://$IP:18099/windows-amd64" -OutFile \$f
\$env:CHRONOS_API_KEY = "$CHRONOS_API_KEY"
Write-Host "joined as \$env:COMPUTERNAME. Ctrl-C to leave."
& \$f $FLAGS -id \$env:COMPUTERNAME
PS

# Runs stay in the busy tables, which the invariants read.
for port in 18080 18081; do
  ADDR=:$port CHRONOS_ARCHIVE_AFTER=0 "$TMP/chronos-server" >"$TMP/$port.log" 2>&1 & PIDS+=($!)
done
python3 -m http.server 18099 --directory "$TMP/www" >/dev/null 2>&1 & PIDS+=($!)
for port in 18080 18081; do
  curl -sfo /dev/null --retry 50 --retry-delay 1 --retry-connrefused "localhost:$port/healthz" ||
    { echo "server on :$port did not start; see $TMP/$port.log"; exit 1; }
done

SINCE=$(q -c "SELECT now()")
"$TMP/chaos" -role worker -id this-machine -server http://localhost:18081 -payment http://localhost:8383 -concurrency 40 2>"$TMP/worker.log" & PIDS+=($!)

cat <<TXT

On the other laptop (same Wi-Fi), in a terminal:
  Mac or Linux:        curl $IP:18099/join | sh
  Windows PowerShell:  irm http://$IP:18099/join.ps1 | iex

Console: http://localhost:18080/ui/   key: $CHRONOS_API_KEY
Logs:    $TMP

TXT
for ((i = 1; i <= SIM; i++)); do # not seq: on a Mac, seq 0 prints 1 and 0
  # The Postgres image, because it is already here: any Linux image can run the worker.
  # shellcheck disable=SC2086 # FLAGS is a list
  docker run -d --name "chronos-machine-$i" -e CHRONOS_API_KEY -v "$TMP/www:/worker:ro" --entrypoint \
    "/worker/linux-$(docker version -f '{{.Server.Arch}}')" postgres:17 $FLAGS -id "machine-$i" >/dev/null
  BOXES+=("chronos-machine-$i")
done
echo "waiting for $JOIN other machine(s) to join..."
until [ "$(q -c "SELECT count(*) FROM worker WHERE last_heartbeat >= '$SINCE' AND id <> 'this-machine'")" -ge "$JOIN" ]; do sleep 1; done

if [ "$SIM" -gt 0 ]; then
  (sleep 10; docker network disconnect bridge chronos-machine-1 && echo "  fault: machine-1 lost its network"
   sleep 45; docker network connect bridge chronos-machine-1 && echo "  machine-1 is back") & PIDS+=($!)
else
  echo "joined: $(q -c "SELECT string_agg(id, ', ') FROM worker WHERE last_heartbeat >= '$SINCE' AND id <> 'this-machine'"). 30 seconds in, turn off the other laptop's Wi-Fi for a minute, or close its lid."
fi
status=0
"$TMP/chaos" -role cluster -server http://localhost:18080 -workflows "$RUNS" || status=$?

echo
echo "who did the work:"
psql "$DATABASE_URL" -Xq -c "SELECT worker_id AS machine, count(*) FILTER (WHERE result = 'COMPLETED') AS tasks_done,
  count(*) FILTER (WHERE result = 'LEASE_EXPIRED') AS taken_over_by_others
  FROM attempt WHERE started_at >= '$SINCE' GROUP BY 1 ORDER BY 2 DESC"
exit $status
