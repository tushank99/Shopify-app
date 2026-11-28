# Helm chart: erp-platform

Deploys the ERP order-to-cash service, the Spring ledger and (optionally) the smart-meter metering service, each with
a Deployment, a Service and a HorizontalPodAutoscaler. For local clusters it can also run MySQL, Postgres and a
single-node Kafka (`infra.enabled=true`, the default). The probes, resource requests, rolling-update settings and
security context are the ones already used in `deploy/openshift/`.

```bash
helm lint deploy/helm/erp-platform
helm upgrade --install erp-platform deploy/helm/erp-platform -n erp --create-namespace --wait
```

| Setting | Meaning |
|---|---|
| `services.<name>.hpa.*` | min/max replicas and CPU target (percent of the pod's CPU request) |
| `services.<name>.image.tag` | image to run; changing it triggers a rolling update |
| `rolloutId` | change it to roll the pods without changing the image |
| `common.preStopSleepSeconds` | keep serving briefly after SIGTERM so the pod leaves the Service endpoints first |
| `infra.enabled` | `false` for a real cluster: point the services at managed databases and Kafka |

Zero-downtime rollouts rely on four things working together: `maxUnavailable: 0` (a new pod must be Ready first),
the readiness probe, the `preStop` sleep, and Spring's graceful shutdown (`SERVER_SHUTDOWN=graceful`).

## Run it on kind

```bash
bash deploy/helm/scripts/k8s-demo.sh
```

The script builds the images, creates a kind cluster that exposes the ERP Service on `localhost:18095`, installs
metrics-server, deploys the chart, then runs two experiments with k6 (`deploy/helm/load/erp-orders.js`):

1. **Scale-out under load:** the pod count before and after the HorizontalPodAutoscaler reacts.
2. **Rolling update under load:** `helm upgrade` while orders are being placed; every request must return 201.
