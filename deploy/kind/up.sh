#!/usr/bin/env bash
# Builds a local Kubernetes cluster running Chronos: kind, CloudNativePG, KEDA, Chaos Mesh and the
# Helm chart. Safe to rerun. Remove it all with: kind delete cluster --name chronos
set -euo pipefail
cd "$(dirname "$0")/../.."
TIMEOUT=${TIMEOUT:-10m} # per component; raise it on a slow connection, since images are pulled within it
k() { kubectl --context kind-chronos "$@"; }
h() { helm --kube-context kind-chronos "$@"; }

kind get clusters | grep -qx chronos || kind create cluster --config deploy/kind/cluster.yaml --wait 120s
docker build -q --target server -t chronos-server:dev .
docker build -q --target chaos -t chronos-chaos:dev .
# Pulled once here instead of once per node.
shared=(ghcr.io/cloudnative-pg/postgresql:17 cr.chaos-mesh.dev/chaos-mesh/chaos-daemon:v2.8.10)
for image in "${shared[@]}"; do docker image inspect "$image" >/dev/null 2>&1 || docker pull -q "$image"; done
# An archive of one platform: "kind load docker-image" fails on multi-platform images in Docker's containerd store.
archive=$(mktemp)
docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" -o "$archive" chronos-server:dev chronos-chaos:dev "${shared[@]}"
kind load image-archive --name chronos "$archive"
rm -f "$archive"

h upgrade --install cnpg cloudnative-pg --repo https://cloudnative-pg.github.io/charts --version 0.30.0 -n cnpg-system --create-namespace --wait --timeout "$TIMEOUT" &
h upgrade --install keda keda --repo https://kedacore.github.io/charts --version 2.21.2 -n keda --create-namespace --wait --timeout "$TIMEOUT" &
h upgrade --install chaos-mesh chaos-mesh --repo https://charts.chaos-mesh.org --version 2.8.10 -n chaos-mesh --create-namespace --wait --timeout "$TIMEOUT" \
  --set chaosDaemon.runtime=containerd --set chaosDaemon.socketPath=/run/containerd/containerd.sock \
  --set dashboard.create=false --set dnsServer.create=false --set controllerManager.replicaCount=1 &
for job in $(jobs -p); do wait "$job"; done

k create namespace chronos --dry-run=client -o yaml | k apply -f -
k -n chronos get secret chronos-api-key >/dev/null 2>&1 ||
  k -n chronos create secret generic chronos-api-key --from-literal=key="$(openssl rand -hex 24)"
k -n chronos apply -f deploy/kind/postgres.yaml
k -n chronos wait cluster/chronos-db --for=condition=Ready --timeout="$TIMEOUT"
rerun=$(h status chronos -n chronos >/dev/null 2>&1 && echo yes || true)
h upgrade --install chronos deploy/helm/chronos -n chronos -f deploy/kind/chaos-values.yaml --wait --timeout 5m
if [ "$rerun" ]; then # the image tag never changes, so running pods must be told to take the new build
  k -n chronos rollout restart deployment/chronos-server deployment/chronos-chaos
  for d in chronos-server chronos-chaos; do k -n chronos rollout status "deployment/$d" --timeout=5m; done
fi
k -n chronos get pods
