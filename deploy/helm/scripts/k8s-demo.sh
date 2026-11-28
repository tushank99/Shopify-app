#!/usr/bin/env bash
# Runs the chart on a local kind cluster and measures two things under load:
#   1. scale-out : pod count before and after the HorizontalPodAutoscaler reacts
#   2. rollout   : failed requests during a rolling update (helm upgrade while orders are being placed)
#
# Needs: docker, kind, helm, kubectl, k6. Override KIND / HELM if they are not on PATH.
#   bash deploy/helm/scripts/k8s-demo.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1

KIND="${KIND:-kind}"; HELM="${HELM:-helm}"
CLUSTER=erp; NS=erp; BASE_URL=http://127.0.0.1:18095
OUT="${OUT:-deploy/helm/scripts/out}"; mkdir -p "$OUT"
K="kubectl --context kind-$CLUSTER -n $NS"

replicas() { $K get deploy "$1" -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true; }

echo "== images"
docker build -q -f erp-app/Dockerfile -t erp-service:local .
docker build -q -f ledger-service/Dockerfile -t ledger-service:local .

echo "== cluster"
if ! "$KIND" get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  "$KIND" create cluster --name "$CLUSTER" --config deploy/helm/kind-config.yaml --wait 120s
fi
"$KIND" load docker-image erp-service:local ledger-service:local --name "$CLUSTER"

echo "== metrics-server (the HPA reads CPU from it)"
if ! kubectl --context kind-$CLUSTER -n kube-system get deploy metrics-server >/dev/null 2>&1; then
  kubectl --context kind-$CLUSTER apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
  # kind kubelets use self-signed certificates
  kubectl --context kind-$CLUSTER -n kube-system patch deploy metrics-server --type=json \
    -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
fi
kubectl --context kind-$CLUSTER -n kube-system rollout status deploy/metrics-server --timeout=180s

echo "== deploy chart"
deploy_chart() {
  "$HELM" upgrade --install erp-platform deploy/helm/erp-platform --kube-context kind-$CLUSTER -n $NS --create-namespace \
    --set services.erp.service.type=NodePort --set services.erp.service.nodePort=30095 \
    --set services.erp.hpa.maxReplicas="${ERP_MAX:-3}" --set services.ledger.hpa.maxReplicas="${LEDGER_MAX:-2}" \
    "$@" --wait --timeout 10m
}
deploy_chart
$K get pods

until curl -sf "$BASE_URL/actuator/health/readiness" >/dev/null; do sleep 2; done

echo "== experiment 1: scale-out under load"
ERP_BEFORE=$(replicas erp-service); LEDGER_BEFORE=$(replicas ledger-service)
echo "pods before load: erp-service=$ERP_BEFORE ledger-service=$LEDGER_BEFORE"
k6 run -q -e BASE_URL=$BASE_URL -e SCENARIO=scale --summary-export "$OUT/scale.json" deploy/helm/load/erp-orders.js > "$OUT/scale.log" 2>&1 &
K6_PID=$!
ERP_PEAK=$ERP_BEFORE; LEDGER_PEAK=$LEDGER_BEFORE
while kill -0 $K6_PID 2>/dev/null; do
  e=$(replicas erp-service); l=$(replicas ledger-service)
  [[ "${e:-0}" -gt "${ERP_PEAK:-0}" ]] && ERP_PEAK=$e
  [[ "${l:-0}" -gt "${LEDGER_PEAK:-0}" ]] && LEDGER_PEAK=$l
  echo "  $(date +%T) erp=${e:-?} ledger=${l:-?}  $($K get hpa erp-service --no-headers 2>/dev/null | awk '{print $3}')"
  sleep 10
done
wait $K6_PID || true
echo "pods after load (peak): erp-service=$ERP_PEAK ledger-service=$LEDGER_PEAK"

echo "== experiment 2: rolling update under load"
$K get hpa
k6 run -q -e BASE_URL=$BASE_URL -e SCENARIO=steady -e VUS=20 -e DURATION=150s --summary-export "$OUT/rollout.json" \
  deploy/helm/load/erp-orders.js > "$OUT/rollout.log" 2>&1 &
K6_PID=$!
sleep 25
echo "helm upgrade (new rolloutId) while load is running"
deploy_chart --set rolloutId="$(date +%s)"
wait $K6_PID && K6_RC=0 || K6_RC=$?

summ() { node -e "const m=require('./$1').metrics;console.log(JSON.stringify({requests:m.http_reqs.count,failed:m.http_req_failed.passes,orders:m.orders_placed?m.orders_placed.count:0,p95ms:Math.round(m.http_req_duration['p(95)'])}))"; }
echo
echo "================ RESULTS ================"
echo "scale-out : erp-service $ERP_BEFORE -> $ERP_PEAK pods, ledger-service $LEDGER_BEFORE -> $LEDGER_PEAK pods"
echo "scale run : $(summ "$OUT/scale.json")"
echo "rollout   : $(summ "$OUT/rollout.json")  (k6 exit code $K6_RC; 0 = no failed request, thresholds held)"
