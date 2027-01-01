# Architecture

End-to-end topology and data flow for the nhl-lakehouse. Pairs with [data-model.md](./data-model.md) for table shapes.

## System overview

```
   ┌───────────────────┐          ┌───────────────────┐
   │  NHL Stats API    │          │  NHL CDN (wsr)    │
   │  api-web.nhle.com │          │  wsr.nhle.com     │
   └─────────┬─────────┘          └─────────┬─────────┘
             │ Go CLI batch                 │ PySpark driver-side
             │ (rate-limited)               │ (rate-limited)
             ▼                              ▼
   ┌─────────────────────────────────────────────────┐
   │ SeaweedFS S3 · nhl-bronze bucket · raw JSON     │
   └───────────────────────┬─────────────────────────┘
                           │
                           ▼  Spark medallion jobs (Iceberg tables)
   ┌─────────────────────────────────────────────────┐
   │ Lakekeeper (Iceberg REST catalog)               │
   │   Postgres backing store                        │
   │   OAuth2 (Keycloak client-credentials)          │
   │                                                 │
   │   Data files in SeaweedFS S3 · nhl-warehouse    │
   │                                                 │
   │   Namespaces:                                   │
   │     nhl.silver.*  (normalized dim/fact)         │
   │     nhl.gold.*    (denormalized serving)        │
   └───────────────────────┬─────────────────────────┘
                           │
                           ▼
   ┌─────────────────────────────────────────────────┐
   │ Streamlit viz (Goal Map + Pipeline Health)      │
   │   PyIceberg → DuckDB in-memory joins            │
   │   Traefik IngressRoute → Cloudflare Tunnel      │
   │   nhl.cluster.cgood.dev                         │
   └─────────────────────────────────────────────────┘

   Orchestration: Argo Workflows submits SparkApplication CRDs;
                  Spark Operator runs drivers + executors.
```

## Ingest paths

Two independent ingest paths, both landing raw JSON in the `nhl-bronze` bucket.

**`ingest/` (Go CLI)** — batch pull from `api-web.nhle.com`. Rate-limited to 2 req/s + burst 5, exponential backoff, Retry-After honored. Runs as a Kubernetes Job on demand (see `infra/ingest-backfill.tf` for the backfill variant). Writes:

- `schedule/date=<YYYY-MM-DD>/schedule.json` — daily schedule envelopes
- `play-by-play/season=<YYYYYYYY>/date=<YYYY-MM-DD>/game_<id>.json` — one file per game
- `shift-charts/season=<YYYYYYYY>/date=<YYYY-MM-DD>/game_<id>.json` — completed-game shift charts
- `_runs/run=<runID>/impact.json` — bounded per-run summary of written objects and affected game/source statuses
- `_runs/run=<runID>/failures.json` — per-run failure manifest for observability

**`spark/jobs/bronze/tracking_ingest.py`** — driver-side fetch of per-goal tracking payloads from `wsr.nhle.com`. Same rate-limited pattern, but runs inside a SparkApplication so it can maintain a `tracking_attempts` Iceberg table alongside the raw fetches. Writes:

- `tracking/season=<YYYYYYYY>/game_id=<id>/event_id=<id>/tracking.json`

## Medallion transforms

All Spark jobs live in one container image (`ghcr.io/cgoodfred/nhl-lakehouse/spark`). Different `mainApplicationFile` per SparkApplication manifest selects which job runs.

- **Silver** (8 tables) reads bronze JSON, produces normalized Iceberg tables. Includes 2 SCD-1 dimensions (players, teams), 5 fact/bridge tables (games, plays, game_rosters, shifts, tracking_frames), and 1 current-state audit table (tracking_attempts).
- **Gold** (3 tables) joins silver into denormalized serving shapes. `player_shots` for the map view; `goal_tracking_sequences` for animation playback; `goal_tracking_status` as a per-goal state machine the viz switches on.

Silver → gold has one silver-from-silver dependency: `silver.teams` is derived from `silver.games`.

## Storage layout

**SeaweedFS S3 buckets** (provisioned in `infra/seaweedfs.tf`):

- `nhl-bronze` — raw JSON, ingest sink. Path-partitioned by date/season/game. Scheduled runs write both PBP and completed-game shift charts; deterministic keys are overwritten on later rolling-window runs.
- `nhl-warehouse` — Iceberg data + metadata files under `nhl.silver.*` and `nhl.gold.*` prefixes.
- `monitoring-mimir` — metrics blocks (30-day retention).
- `monitoring-loki` — log chunks and index data (14-day retention).
- `monitoring-tempo` — trace blocks (7-day retention).

SeaweedFS itself: master (`pi-master`, 5Gi), filer (`pi-node-one`, 20Gi), volume server (`pi-node-two`, 100Gi). Node selectors are hardcoded by hostname — see AGENTS.md landmines.

**Postgres × 2** (both Bitnami Helm, separate lifecycles):

- Lakekeeper catalog store (`infra/postgres.tf`, 2Gi PVC)
- Argo Workflows history store (`infra/argo-workflows.tf`, 2Gi PVC)

## Orchestration

Argo Workflows (`workflows/`) submits SparkApplication CRDs via the `resource:` action with `successCondition: status.applicationState.state == COMPLETED`. Argo polls the CRD to a terminal state; Spark Operator handles the driver/executor lifecycle. SparkApplications inlined by `workflows/templates/silver-single-table.yaml` set `timeToLiveSeconds: 60` for auto-GC of driver pods; the standalone `spark/k8s/**/*.yaml` manifests don't set a TTL and require manual cleanup.

Templates:

- `silver-single-table` — parameterized wrapper (tier, job_name, file_stem, executor sizing) used for Silver, Gold, and operational Spark jobs.
- `silver-full-rebuild` — 5-node DAG rebuilding the PBP silver tier (games → plays/players/game_rosters/teams). Serialized (`parallelism: 1`) due to a real quota-starvation failure.
- `scheduled-pipeline` — rolling ingest → incremental Silver → tracking and Gold branches → bounded pipeline validation.

The OpenTofu-managed `nhl-scheduled-pipeline` CronWorkflow runs at 07:00 and
19:00 `America/New_York` with `concurrencyPolicy: Forbid`. The final validator
checks only the ingest manifest's rolling scope for row-level correctness and
uses Iceberg snapshot metadata for history-wide row-count and freshness guards.
Validation failure marks the complete Workflow failed after transformed data
remains available for diagnosis.

## Auth flow

Single Keycloak realm (`Lakehouse`) hosted at `keycloak.cluster.cgood.dev`. One shared OAuth2 client-credentials client:

- **Lakekeeper** validates the token on every REST request.
- **Spark jobs** authenticate to Lakekeeper via `spark.sql.catalog.nhl.credential=<client-id>:<client-secret>`, materialized into `spark.properties` by `entrypoint.sh` (see AGENTS.md for why env-var interpolation doesn't work here).
- **Viz** authenticates identically via PyIceberg.

Client credentials live in the K8s Secret `lakekeeper-client-secret` (managed by Terraform).

The viz remains public behind Cloudflare Tunnel. Grafana uses the existing
Keycloak generic-OAuth client with PKCE; machine-to-machine Lakekeeper access
continues to use the separate client-credentials flow above.

## Observability

An OpenTelemetry Collector DaemonSet collects container logs and selected
kubelet pod metrics on all four nodes. The shared gateway preserves the
source node labels, collects Kubernetes events, and scrapes annotated workloads,
CoreDNS, SeaweedFS, and Lakekeeper. Node exporter is the sole host-metric source
and kube-state-metrics is the sole Kubernetes object-state source. The gateway
applies an explicit operational metric allowlist before routing metrics to
Mimir; logs go to Loki and traces to Tempo. Grafana provisions all three data
sources plus the external Alertmanager, and Keycloak protects the public UI.

The backends run as single replicas on the Pis. SeaweedFS holds durable
telemetry blocks. Small local-path PVCs hold WAL, cache, and UI state.
Kube-state-metrics, node exporter, and one
exporter for each platform Postgres database cover the infrastructure signals
that are not emitted as OTLP.

During migration the managed resources use the `monitoring-*` prefix and run
beside the legacy Prometheus/Grafana stack. The adopted Grafana IngressRoute
continues targeting the legacy service until `monitoring_grafana_cutover` is
explicitly enabled after a 48-hour soak. See `infra/README.md` for validation
and retirement steps.

## Kubernetes topology

The live K3s cluster has three ARM64 Raspberry Pi 5 nodes and one AMD64
Ubuntu worker running `v1.37.4+k3s1` as of 2026-12-31.
`pi-master` runs the single control plane
with a local SQLite datastore and also hosts workloads. `pi-node-one` and
`pi-node-two` are workers. The SeaweedFS components stay on their assigned
Pi hosts. See the [upgrade record and backup locations](cgdesk1-compute-worker.md#pi-cluster-upgrade).

### Dedicated compute worker

`cgdesk1` joined as a K3s agent at `192.168.1.93`. Its compute label selects
the worker and its `NoSchedule` taint keeps ordinary pods on the Pis. The
NVIDIA device plugin advertises one RTX 5070 as `nvidia.com/gpu`. A test
pod successfully requested that GPU using the `nvidia` RuntimeClass.
See the [compute worker rollout](cgdesk1-compute-worker.md) for placement
rules, storage allocation and verification steps.

Spark drivers and executors run on the Ryzen CPU. Both roles mount
`/srv/spark/nhl` from the dedicated NVMe filesystem for shuffle and spill.
Argo's polling pods stay on the Pis. Reads and writes to bronze and the
warehouse cross the LAN to SeaweedFS. The [local Ollama deployment](../infra/k8s/inference/README.md)
reserves the RTX 5070 and reads Qwen3.5 9B from `/srv/models/ollama`.
Operators use the Kubernetes API to reach the loopback-only endpoint.
The model has no lakehouse credentials or access to Spark scratch storage.
For [NHL questions](../infra/k8s/inference/README.md#ask-questions-about-the-nhl-data),
the operator's CLI reads selected games and goals through the dashboard
reader. Model-generated queries execute against a read-only in-memory
copy on the operator's computer. Only bounded results go back to Ollama.

### Lakehouse namespaces

Four namespaces support this repo's workloads:

- **`lakehouse`** — data platform. SeaweedFS, Lakekeeper (+Postgres), Argo Workflows (+Postgres), Spark Operator + SparkApplication CRs, viz Deployment + Traefik IngressRoute, ingest backfill Jobs.
- **`ci`** — self-hosted GitHub runner. Broad RBAC into `lakehouse` so it can `tofu apply` there.
- **`monitoring`** — LGTM backends, OpenTelemetry collectors, Grafana, Alertmanager, and infrastructure exporters.
- **`inference`** — operator-managed Ollama, its model download Job and network policies.

Resource quota on `lakehouse`: 10 CPU / 32Gi memory / 10 PVCs / 400Gi storage. This is the constraint that forces `parallelism: 1` on `silver-full-rebuild`.

Ingress: viz is exposed at `nhl.cluster.cgood.dev` and Grafana at
`grafana.cluster.cgood.dev`, both via Traefik IngressRoutes (plain HTTP
internally; TLS terminates at the Cloudflare Tunnel edge). Argo UI + Lakekeeper
are port-forward only.

## Deploy topology

Terraform state lives as a K8s Secret (`tfstate-default-lakehouse-state` in `lakehouse`), so both local operators and the in-cluster runner share it. Never `tofu apply` locally while `deploy.yml` is running.

Push flow:

1. Push to `main` → path-filtered image builds (`build-image.yml`, `build-spark-image.yml`, `build-viz-image.yml`) push to `ghcr.io/cgoodfred/nhl-lakehouse/{ingest,spark,viz}` with `:latest` and `:${sha}` tags. Nothing is restarted or resubmitted; the images just sit in the registry.
2. **Every** push to `main` (no paths filter) → `deploy.yml` runs `tofu plan` / `tofu apply` on the self-hosted `pi-cluster` runner. Even docs-only pushes trigger it, so shared Terraform state is touched on every merge.
3. Every build additionally opens a `chore/pin-<component>-image` PR that rewrites the component's image references to the new SHA — viz → `infra/viz.tf`; ingest → `infra/ingest-backfill.tf`; spark → every `spark/k8s/**/*.yaml` plus the `silver-single-table` and `tracking-ingest` WorkflowTemplates.

Deploy semantics of merging a pin PR differ by component:

- **Viz** — real deploy. Pin PR modifies `infra/viz.tf`, which step 2 applies; K8s Deployment rolls to the new SHA.
- **Ingest** — intent only. Pin PR modifies `infra/ingest-backfill.tf`; step 2 applies it, but Kubernetes Jobs are immutable, so the new SHA only takes effect the next time the Job is recreated (e.g. a new `var.backfill_season`).
- **Spark** — [OpenTofu](../infra/workflows.tf) updates the reusable Argo templates on Deploy. Subsequent submissions use the new image. Standalone manifests under `spark/k8s/` still require manual submission.

`spark/k8s/**` is excluded from `build-spark-image.yml`'s path trigger so pin-PR merges don't retrigger the build.

## Stack rationale

Short version of "why this stack for a one-person Pi cluster":

- **SeaweedFS over MinIO** — lighter footprint, S3-compatible enough for both raw JSON ingest and Iceberg data files.
- **Lakekeeper over Nessie / Hive Metastore** — first-class Iceberg REST catalog with modern OAuth2; single Postgres backing store.
- **Spark Operator over spark-submit** — CRD lifecycle is inspectable via kubectl, integrates cleanly with Argo's `resource:` action.
- **Argo Workflows over Airflow / Prefect** — no additional Python runtime to maintain, CRD-native, low idle footprint.
- **Streamlit + PyIceberg + DuckDB** — no separate query engine needed; DuckDB handles the joins in-memory in the same pod as the UI. Fast enough for the goal-map scale (~10⁴ goals/season).
- **OpenTofu with K8s Secret backend** — no external state store, no cloud dependency; self-hosted runner shares state cleanly.
- **LGTM + OpenTelemetry over Prometheus-only monitoring** — one telemetry path for metrics, logs, and traces, with monolithic backends sized for the Pi cluster rather than a production-scale distributed deployment.

The lakehouse namespace retains its 10 CPU / 32 GiB quota after the compute
worker joined. The [worker rollout](cgdesk1-compute-worker.md) tracks Spark
placement and benchmarking.
