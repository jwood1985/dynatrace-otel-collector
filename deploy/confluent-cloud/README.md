# Confluent Cloud Kafka metrics → Dynatrace (Kubernetes)

Deploys the **Dynatrace distribution of the OpenTelemetry Collector** as a single
Deployment that scrapes broker/topic/consumer metrics from a Confluent Cloud
Kafka cluster (`kafka_metrics` receiver, native protocol over SASL_SSL) and
ships them to Dynatrace over OTLP/HTTP.

Validated against `dynatrace/dynatrace-otel-collector:0.60.0` — the config passes
the collector's own `validate` and boots cleanly (`Everything is ready`).

## Files
| File | Purpose |
|------|---------|
| `namespace.yaml` | `otel-confluent` namespace |
| `configmap.yaml` | the collector config (mounted at `/etc/otelcol/config.yaml`) |
| `secret.example.yaml` | template for the credentials Secret — **do not apply as-is** |
| `deployment.yaml` | the collector Deployment (`replicas: 1`, hardened securityContext, health probes) |
| `kustomization.yaml` | applies namespace + configmap + deployment (not the Secret) |

## Prerequisites
1. A **cluster-scoped** Confluent API key + secret (an org/Cloud key will NOT
   authenticate the data plane).
2. A **Dynatrace platform token** with scope **`openpipeline:metrics:ingest`**.
   (Without it the OTLP endpoint returns `403 ... missing required scope`.)
3. The pod's node needs outbound **TCP 9092** to Confluent and **443** to Dynatrace.

## Deploy
```bash
# 1) credentials Secret (imperative — keeps secrets out of git)
kubectl create namespace otel-confluent
kubectl -n otel-confluent create secret generic confluent-dt-credentials \
  --from-literal=KAFKA_API_KEY='5PTNTYRD2OZ5BKTG' \
  --from-literal=KAFKA_API_SECRET='<cluster-key-secret>' \
  --from-literal=DT_PLATFORM_TOKEN='<dt-token-with-openpipeline:metrics:ingest>'

# 2) the rest
kubectl apply -k .
# (or: kubectl apply -f namespace.yaml -f configmap.yaml -f deployment.yaml)
```

Edit `BROKER_ADDRESS` / `DT_ENDPOINT` in `deployment.yaml` if your cluster or
tenant differs (defaults are pre-filled for cluster `lkc-0x68j52` and tenant
`qof78400`).

## Why `replicas: 1` (do not scale up)
`kafka_metrics` is a **pull scraper**. Two active replicas would scrape the same
cluster and **double-count every series** in Dynatrace. HA here is "single active
+ auto-reschedule": if the pod or node dies, Kubernetes restarts it; Dynatrace's
delta ingest tolerates the gap. `strategy: Recreate` guarantees the old pod stops
before a new one starts, so two scrapers never overlap during a rollout. For
hot-standby you'd need external orchestration, not a second replica. (The
`k8s_leader_elector` extension does not gate `kafka_metrics`.)

## Verify
```bash
kubectl -n otel-confluent rollout status deploy/confluent-kafka-metrics
kubectl -n otel-confluent logs deploy/confluent-kafka-metrics | grep -i 'ready\|kafka\|error'
# Health endpoint:
kubectl -n otel-confluent port-forward deploy/confluent-kafka-metrics 13133:13133 &
curl -s localhost:13133   # 200 when healthy
```
Then in Dynatrace (`qof78400.apps.dynatrace.com`) → Metrics, search `kafka.` —
`kafka.brokers`, `kafka.topic.partitions`, `kafka.consumer_group.lag`, etc.

After editing the ConfigMap:
```bash
kubectl -n otel-confluent rollout restart deploy/confluent-kafka-metrics
```

## Notes
- Image is pinned to `0.60.0`; bump the tag to upgrade. Mirrors:
  `ghcr.io/dynatrace/dynatrace-otel-collector/dynatrace-otel-collector`,
  `public.ecr.aws/dynatrace/dynatrace-otel-collector`.
- Container runs as non-root (UID 10001), read-only root FS, all caps dropped.
- This collects Kafka *metrics only*, not message payloads.
