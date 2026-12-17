#!/usr/bin/env bash
# Builds store-api, outbox-relay, and ledger-service images, deploys the store-platform
# Helm chart to a local kind cluster (with MongoDB rs0, Redis, Postgres, Kafka, ConfigMap,
# Secret, probes, and HPAs), and verifies checkout -> outbox -> Kafka -> ledger end to end.
#
# Needs: docker, kind, helm, kubectl, node.
#   bash deploy/helm/scripts/k8s-store-demo.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1

KIND="${KIND:-kind}"
HELM="${HELM:-helm}"
CLUSTER="${CLUSTER:-store}"
NS="${NS:-store}"
API_URL="${API_URL:-http://127.0.0.1:15000}"
LEDGER_URL="${LEDGER_URL:-http://127.0.0.1:18090}"
K="kubectl --context kind-$CLUSTER -n $NS"

echo "== build images"
docker build -q -f backend/Dockerfile.api -t store-api:local .
docker build -q -f backend/Dockerfile.relay -t outbox-relay:local .
docker build -q -f ledger-service/Dockerfile -t ledger-service:local .

echo "== cluster"
if ! "$KIND" get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  "$KIND" create cluster --name "$CLUSTER" --config deploy/helm/kind-store-config.yaml --wait 120s
fi
"$KIND" load docker-image store-api:local outbox-relay:local ledger-service:local --name "$CLUSTER"

echo "== metrics-server (required by HPA)"
if ! kubectl --context "kind-$CLUSTER" -n kube-system get deploy metrics-server >/dev/null 2>&1; then
  kubectl --context "kind-$CLUSTER" apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
  kubectl --context "kind-$CLUSTER" -n kube-system patch deploy metrics-server --type=json \
    -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
fi
kubectl --context "kind-$CLUSTER" -n kube-system rollout status deploy/metrics-server --timeout=180s

echo "== deploy chart"
"$HELM" upgrade --install store-platform deploy/helm/store-platform \
  --kube-context "kind-$CLUSTER" -n "$NS" --create-namespace --wait --timeout 10m

$K get pods,configmap,secret,hpa

echo "== verify probes"
until curl -sf "$API_URL/readyz" >/dev/null; do sleep 2; done
echo "store-api /readyz OK"

echo "== verify end-to-end checkout -> outbox -> Kafka -> ledger"
API_URL="$API_URL" LEDGER_URL="$LEDGER_URL" KUBE_CONTEXT="kind-$CLUSTER" KUBE_NS="$NS" \
  node deploy/helm/scripts/k8s-store-verify.mjs
