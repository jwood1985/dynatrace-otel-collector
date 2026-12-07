# Deploying the OpenTelemetry Collector for Confluent Kafka → Dynatrace (AKS)

A full how-to for scraping Confluent Cloud Kafka **infrastructure metrics**
(brokers, topics, and **consumer-group lag**) with the Dynatrace distribution of
the OpenTelemetry Collector on AKS, and shipping them straight to Dynatrace SaaS
over OTLP/HTTP. Ends with an optional **PROD / NON-PROD split to two tenants**.

Every config in this runbook was validated against
`dynatrace/dynatrace-otel-collector:0.60.0` (`validate` exits 0 and the collector
boots cleanly).

---

## 1. Architecture

```
                      Confluent Cloud (lkc-xxxx)
                 pkc-xxxxx.region.azure.confluent.cloud:9092
                                │  SASL_SSL / PLAIN (TCP 9092)
                                │  pull scrape every 60s
                                ▼
   AKS ─────────────────────────────────────────────────────────┐
   │  Deployment (replicas: 1, Recreate)                         │
   │  ┌───────────────────────────────────────────────────────┐ │
   │  │ dynatrace-otel-collector                               │ │
   │  │   kafka_metrics (brokers, topics, consumers)           │ │
   │  │        → cumulative_to_delta → batch → otlp_http       │ │
   │  └───────────────────────────────────────────────────────┘ │
   └───────────────────────────────┼─────────────────────────────┘
                                    │  OTLP/HTTP (HTTPS 443)
                                    │  Authorization: Bearer <token>
                                    ▼
                    Dynatrace SaaS  https://<tenant>.live.dynatrace.com/api/v2/otlp
```

Why a **pull scraper** and **one replica**: `kafka_metrics` polls the broker for
current state (consumer lag = log-end-offset − committed-offset, read from Kafka
on each tick). It is stateless — the truth lives in Kafka, not the collector.
Running more than one replica would **double-count** every series. See §7.

---

## 2. Prerequisites

| Need | Detail |
|------|--------|
| Confluent **cluster-scoped** API key | NOT an org/Cloud key (that only works on the management plane). Key id + secret. |
| Confluent ACLs | The key's principal needs **DESCRIBE on consumer groups and topics** — otherwise `kafka.consumer_group.lag` comes back empty. Use a dedicated **service account** for prod. |
| Dynatrace tenant(s) | SaaS URL, e.g. `https://<tenant>.live.dynatrace.com`. |
| Dynatrace token | **Platform token** with scope **`openpipeline:metrics:ingest`** (Bearer auth). Without it the endpoint returns `403 ... missing required scope`. |
| AKS egress | Outbound **TCP 9092** to the Confluent broker host and **TCP 443** to the Dynatrace tenant host (allow in NSG / Azure Firewall / egress policy). |
| Tools | `kubectl` pointed at the AKS cluster. |

The OTLP endpoint is always `<tenant base URL>/api/v2/otlp` (the `otlp_http`
exporter appends `/v1/metrics`).

---

## 3. Single-tenant deployment

Files are in this directory: `namespace.yaml`, `configmap.yaml`,
`secret.example.yaml`, `deployment.yaml`, `kustomization.yaml`.

```bash
# 1) namespace
kubectl apply -f namespace.yaml

# 2) credentials Secret — create imperatively so secrets never touch git
kubectl -n otel-confluent create secret generic confluent-dt-credentials \
  --from-literal=KAFKA_API_KEY='<cluster-key-id>' \
  --from-literal=KAFKA_API_SECRET='<cluster-key-secret>' \
  --from-literal=DT_PLATFORM_TOKEN='<platform-token-with-openpipeline:metrics:ingest>'

# 3) edit BROKER_ADDRESS and DT_ENDPOINT in deployment.yaml for your cluster/tenant,
#    then apply configmap + deployment:
kubectl apply -k .
```

On AKS consider sourcing the Secret from **Azure Key Vault** via the Secrets
Store CSI driver instead of a plain Secret, and/or **Workload Identity** — the
Deployment consumes the same env var names either way.

---

## 4. Receivers & "scheduling delays" (scrape cadence)

The scrape cadence is `collection_interval` on the receiver. Guidance:

```yaml
receivers:
  kafka_metrics:
    collection_interval: 60s   # default here; consumer-lag at 60s is plenty
    scrapers: [brokers, topics, consumers]
```

- **`consumers`** (lag) is the heaviest scraper — it describes every consumer
  group. On clusters with many groups, keep it at **60s** (or higher). Going to
  10–15s multiplies admin-API load on the broker for little value on lag trends.
- Want brokers/topics fast but lag slow? Run **two receiver instances** with
  different intervals and different `scrapers`, feeding the same pipeline:

  ```yaml
  receivers:
    kafka_metrics/fast:
      collection_interval: 15s
      scrapers: [brokers, topics]
      # (brokers/auth/tls same as below)
    kafka_metrics/lag:
      collection_interval: 60s
      scrapers: [consumers]
  ```
  Then `receivers: [kafka_metrics/fast, kafka_metrics/lag]` in the pipeline. This
  is how you "stagger" — there is no separate start-delay/jitter knob; the
  interval is the lever.
- `cumulative_to_delta` + `batch` stay as-is; they don't change cadence.

---

## 5. Confluent hookup (the receiver block)

```yaml
kafka_metrics:
  brokers: ["pkc-xxxxx.region.azure.confluent.cloud:9092"]
  tls:
    insecure: false        # TLS ON (system CAs). Confluent Cloud = SASL_SSL.
  auth:
    sasl:
      username: ${env:KAFKA_API_KEY}     # cluster API key id
      password: ${env:KAFKA_API_SECRET}  # cluster API key secret
      mechanism: PLAIN
  scrapers: [brokers, topics, consumers]
  collection_interval: 60s
```

Gotchas verified the hard way:
- SASL goes under **`auth.sasl`** (NOT a top-level `sasl:` — the receiver rejects
  that). `tls` is top-level.
- `mechanism: PLAIN` for Confluent Cloud; `tls.insecure: false` keeps TLS on.
- The native Kafka protocol is TCP 9092 and does **not** traverse an HTTP proxy —
  the node needs direct 9092 egress.

---

## 6. Dynatrace wiring (the exporter block)

```yaml
exporters:
  otlp_http:
    endpoint: https://<tenant>.live.dynatrace.com/api/v2/otlp
    headers:
      Authorization: "Bearer ${env:DT_PLATFORM_TOKEN}"
```

- Dynatrace ingests **delta** temporality — the `cumulative_to_delta` processor
  handles any counters (lag/offsets are gauges, so this is mostly a safety net).
- `Bearer` + platform token is the distro's convention and matches the
  OpenPipeline ingest your tenant uses.

---

## 7. Verify

```bash
kubectl -n otel-confluent rollout status deploy/confluent-kafka-metrics
kubectl -n otel-confluent logs deploy/confluent-kafka-metrics | grep -iE 'ready|kafka|error'
# health endpoint:
kubectl -n otel-confluent port-forward deploy/confluent-kafka-metrics 13133:13133 &
curl -s localhost:13133     # HTTP 200 when healthy
```

In Dynatrace → **Metrics / Data Explorer**, search `kafka.` — expect
`kafka.brokers`, `kafka.topic.partitions`, `kafka.partition.current_offset`,
`kafka.consumer_group.lag`, `kafka.consumer_group.offset`.
If `kafka.consumer_group.lag` is **empty**, it's almost always missing DESCRIBE
ACLs on the groups/topics (see §2).

### HA & failover for consumer lag
- `replicas: 1` + `strategy: Recreate` is deliberate. Two active pods =
  double-counted lag.
- On pod death AKS reschedules in seconds; on **node** loss it's a few minutes
  (node-monitor-grace-period + eviction + reschedule).
- A collector outage **cannot corrupt or lose lag** — Kafka holds the offsets; you
  only lose *visibility* (a gap in the chart) during the outage, and the next
  scrape reports true current lag. Tune Dynatrace lag alerts to tolerate gaps so a
  reschedule doesn't fire a false alarm or reset a "lag > X for N min" window.

---

## 8. Optional — route PROD → PROD tenant, NON-PROD → NON-PROD tenant

Goal: one collector, metrics annotated **at the edge** and fanned out so PROD
data goes to the PROD Dynatrace tenant and NON-PROD to another. The stock distro
does **not** bundle the `routing` connector, so the supported approach is
**annotate (`transform`) + per-env `filter` into two pipelines** — both
processors are in the distro, and the full config is validated in
[`multi-tenant/`](./multi-tenant/).

### Pattern B — one cluster, logical split (files provided, validated)
`multi-tenant/configmap-routing.yaml` does:

1. **Annotate** each datapoint with `deployment.environment` derived from the
   **topic/consumer-group name** via regex (tailor to your convention):
   ```yaml
   transform/env:
     error_mode: ignore
     metric_statements:
       - context: datapoint
         statements:
           - set(datapoint.attributes["deployment.environment"], "prod")    where datapoint.attributes["topic"] != nil and IsMatch(datapoint.attributes["topic"], "(?i)^(prod|prd)[._-]")
           - set(datapoint.attributes["deployment.environment"], "nonprod") where datapoint.attributes["topic"] != nil and IsMatch(datapoint.attributes["topic"], "(?i)^(nonprod|non-prod|dev|test|stg|staging|qa)[._-]")
           # ...same for datapoint.attributes["group"]
   ```
2. **Fan out** into two pipelines, each `filter`ing to its env and exporting to
   its tenant:
   ```yaml
   filter/prod:     # keep prod + UNLABELED, drop explicit nonprod
     metrics: { datapoint: ['datapoint.attributes["deployment.environment"] == "nonprod"'] }
   filter/nonprod:  # keep nonprod + UNLABELED, drop explicit prod
     metrics: { datapoint: ['datapoint.attributes["deployment.environment"] == "prod"'] }
   ```
   ```yaml
   pipelines:
     metrics/prod:    { receivers: [kafka_metrics], processors: [transform/env, filter/prod,    cumulative_to_delta, batch], exporters: [otlp_http/prod] }
     metrics/nonprod: { receivers: [kafka_metrics], processors: [transform/env, filter/nonprod, cumulative_to_delta, batch], exporters: [otlp_http/nonprod] }
   ```

**Design decision — cluster-level metrics.** `kafka.brokers` and other
cluster-wide metrics carry no topic/group, so they stay **UNLABELED** and the
filters above send them to **both** tenants (each tenant sees cluster health).
Change the filter conditions to `!= "prod"` / `!= "nonprod"` if you instead want
unlabeled metrics dropped, or add a default `set(... "nonprod") where
deployment.environment == nil` to pin them to one tenant.

Deploy it:
```bash
kubectl apply -f namespace.yaml
kubectl -n otel-confluent create secret generic confluent-dt-credentials-multitenant \
  --from-literal=KAFKA_API_KEY='<key-id>' \
  --from-literal=KAFKA_API_SECRET='<key-secret>' \
  --from-literal=DT_PROD_TOKEN='<prod-tenant-token>' \
  --from-literal=DT_NONPROD_TOKEN='<nonprod-tenant-token>'
# edit DT_PROD_ENDPOINT / DT_NONPROD_ENDPOINT / BROKER_ADDRESS in multi-tenant/deployment.yaml
kubectl apply -f multi-tenant/configmap-routing.yaml -f multi-tenant/deployment.yaml
```

### Pattern A — PROD and NON-PROD are **separate Confluent clusters** (simpler, recommended if true)
If prod/nonprod are different Confluent environments/clusters (the common case),
skip the regex entirely: run **two receiver instances**, one per cluster, each
with its own `cluster_alias`, bootstrap, and credentials, each in its own
pipeline to its own tenant. No annotation/filter needed, no ambiguity about
cluster-level metrics:
```yaml
receivers:
  kafka_metrics/prod:    { cluster_alias: prod,    brokers: ["<prod-bootstrap>:9092"],    ... }
  kafka_metrics/nonprod: { cluster_alias: nonprod, brokers: ["<nonprod-bootstrap>:9092"], ... }
pipelines:
  metrics/prod:    { receivers: [kafka_metrics/prod],    processors: [cumulative_to_delta, batch], exporters: [otlp_http/prod] }
  metrics/nonprod: { receivers: [kafka_metrics/nonprod], processors: [cumulative_to_delta, batch], exporters: [otlp_http/nonprod] }
```

### If you'd rather use the `routing` connector
It's cleaner than filter-fan-out but **not in the stock image**. Because you have
the distro source forked, add
`github.com/open-telemetry/opentelemetry-collector-contrib/connector/routingconnector`
to `manifest.yaml`, rebuild the image (`make build`), and route by
`deployment.environment`. Only worth it at larger scale.

---

## 9. Troubleshooting

| Symptom | Cause / fix |
|---------|-------------|
| Exporter `403 ... missing required scope: openpipeline:metrics:ingest` | Token lacks the ingest scope. Recreate/edit the platform token. |
| Exporter `401` | Wrong token value. |
| `kafka.consumer_group.lag` empty, brokers/topics fine | Missing DESCRIBE ACLs on groups/topics for the key's principal. |
| `unable to dial ... :9092` / DNS `no such host` | No 9092 egress from the node (NSG/firewall), or native Kafka traffic being sent through a proxy. |
| `has invalid keys: sasl` on startup | SASL must be under `auth.sasl`, not top-level. |
| Lag double/triple in Dynatrace | More than one active replica. Set `replicas: 1`. |

## 10. Upgrades
Image is pinned (`:0.60.0`). Bump the tag to upgrade; mirrors:
`ghcr.io/dynatrace/dynatrace-otel-collector/dynatrace-otel-collector`,
`public.ecr.aws/dynatrace/dynatrace-otel-collector`,
`dynatrace/dynatrace-otel-collector`.
