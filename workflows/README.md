# Argo Workflows

[OpenTofu](../infra/workflows.tf) manages reusable WorkflowTemplates and the
scheduled CronWorkflow through Deploy. Submit one-shot Workflows manually.

The `silver-single-table` and `tracking-ingest` templates place Spark drivers
and executors on `cgdesk1`. The Argo polling pods stay on the Pis. See
[Phase 7](../docs/cgdesk1-compute-worker.md#phase-7--spark-placement) for
scratch setup, placement checks and rollback.

## Layout

```
workflows/
  templates/      # WorkflowTemplate definitions — parameterized, reusable
  workflows/      # One-shot Workflow definitions that submit templates
  cron/           # Scheduled CronWorkflow definitions
```

## Day-to-day

```bash
# Verify the reusable templates after Deploy
kubectl get workflowtemplate -n lakehouse silver-single-table tracking-ingest

# Submit a one-shot Workflow and follow its progress
argo submit -n lakehouse workflows/workflows/silver-games-example.yaml --watch

# Just create without watching — useful for the UI flow
kubectl create -n lakehouse -f workflows/workflows/silver-games-example.yaml

# Watch all Workflows
argo list -n lakehouse
argo get -n lakehouse <workflow-name>

# Submit the complete pipeline manually
argo submit -n lakehouse --from workflowtemplate/scheduled-pipeline --watch

# Inspect or suspend/resume the scheduled trigger
kubectl get cronworkflow -n lakehouse nhl-scheduled-pipeline -o yaml
kubectl patch cronworkflow -n lakehouse nhl-scheduled-pipeline \
  --type merge -p '{"spec":{"suspend":false}}'
kubectl patch cronworkflow -n lakehouse nhl-scheduled-pipeline \
  --type merge -p '{"spec":{"suspend":true}}'

# UI (port-forward; see infra/README.md for the namespace + URL)
kubectl port-forward -n lakehouse svc/argo-workflows-server 2746:2746
```

## What's here

### `templates/silver-single-table.yaml`

Reusable WorkflowTemplate. Takes `{tier, job_name, file_stem, executor_cores, executor_core_limit, executor_instances, executor_memory, processing_mode, impact_manifest_key}` parameters and inlines a full SparkApplication spec that mirrors the existing `spark/k8s/silver/silver-games.yaml`. Incremental processing is the default; full rebuild callers pass `processing_mode=full`. Uses `metadata.generateName` so each run creates a uniquely-named SparkApplication that can coexist with the imperatively-applied ones during the migration.

Two name params instead of one because K8s resource names use RFC 1123 (hyphens, no underscores) but Python module filenames use snake_case. For most jobs the two are trivially related — `game_rosters` (file) ↔ `game-rosters` (K8s name).

Executor sizing is required (no defaults) so every DAG node reads its own shape explicitly rather than inheriting a hidden default that might mask a mis-sized job. Driver sizing is fixed at 2c / 2g — all current silver + gold jobs use the same driver shape.

The step waits for the SparkApplication via `successCondition: status.applicationState.state == COMPLETED`. Without this, the step would return as soon as the resource was created — completely bypassing the Spark Operator's actual work.

Each generated SparkApplication is stamped with labels for cleanup + debugging: `app.kubernetes.io/managed-by=argo-workflows`, `workflows.argoproj.io/template=silver-single-table`, `workflows.argoproj.io/workflow=<parent workflow name>`, `nhl-lakehouse/tier=<tier>`, `nhl-lakehouse/job=<job_name>`.

### `templates/silver-full-rebuild.yaml`

DAG WorkflowTemplate that processes the core PBP silver tier — `silver-games`
runs first, then `silver-plays`, `silver-players`, `silver-game-rosters`, and
`silver-teams` fan out in parallel (each depending only on `silver-games`).
Scheduled callers pass the impact manifest and run these jobs incrementally;
manual full rebuild callers pass `processing_mode=full`. `silver-teams` was
verified against `spark/jobs/silver/teams.py` to read only from `silver.games`,
so it belongs in the fan-out, not as a terminal sequential step.

`silver-tracking-frames` remains a separate dependency branch
(`bronze-tracking-ingest` → `silver-tracking-frames` → gold tracking tables),
but the scheduled pipeline invokes it after tracking ingest with the same
impact manifest. It now reads only the affected game partitions and performs
an incremental game-scoped replacement; explicit full callers can still pass
`processing_mode=full`.

Per-node executor sizing mirrors the existing `spark/k8s/silver/*.yaml` manifests exactly (games/plays at 2g, players/game_rosters/teams at 1g). `parallelism: 1` serializes the DAG because the naive CPU math missed two costs — each Argo `resource:` step costs ~500m CPU on its own polling pod, and Spark Operator leaves completed driver pods around hoarding quota. First real run of the DAG (silver-full-rebuild-8dzkl) hit `SubmissionFailed` on players AND teams because their drivers requested 2c against a 9300m-used quota. The template header comment shows the corrected CPU accounting. Keep parallelism at one under the current namespace quota, which applies across all four nodes.

`silver-single-table.yaml` sets `timeToLiveSeconds: 60` on the inlined SparkApplication so completed / failed drivers get GC'd 60 seconds after any terminal state. Without this, drivers linger indefinitely, and even parallelism: 1 would eventually starve on lingering completions across runs.

### `workflows/silver-games-example.yaml`

One-shot Workflow that invokes `silver-single-table` with the games job. Smoke test for the install — proves the Workflow → SparkApplication CRD → COMPLETED loop works end-to-end.

### `workflows/silver-full-rebuild-example.yaml`

One-shot Workflow that invokes `silver-full-rebuild`. This is the DAG smoke test — rebuilds the core PBP silver tables (games/plays/players/game_rosters/teams) in one Argo submission. Wall-clock ~15-25 min on the Pi cluster at current data volumes.

### Scheduled ingestion templates

`templates/ingest-window.yaml` creates a pinned rolling ingest Job.
`templates/tracking-ingest.yaml` submits the driver-side tracking fetch as a
managed SparkApplication. `templates/scheduled-pipeline.yaml` composes those
steps with the core silver rebuild, shifts, gold tables, and a final bounded
pipeline-validation stage. The `cron/nhl-scheduled-pipeline.yaml` trigger runs
twice daily in `America/New_York` with overlap forbidden. Updating a
CronWorkflow does not mutate already-created Workflow runs.

The final `ops/validate_pipeline.py` Spark job uses the ingest impact manifest
as its scope. It verifies that every schedule and refreshed source object
exists, impacted Silver logical keys remain unique, completed supported games
have shift coverage, table row counts have not collapsed relative to their
pre-write Iceberg baseline, Gold snapshots are newer than their dependencies,
and tracking status rows match the state machine. A failed check fails the
Workflow after logging the exact affected keys.

## Cleanup

Under normal operation you don't need to clean up — `silver-single-table.yaml` sets `timeToLiveSeconds: 60` on the inlined SparkApplication, so completed AND failed CRDs (with their driver pods) get GC'd automatically 60 seconds after any terminal state.

Manual cleanup is only for the edge cases: aborted workflows that never reached a terminal state, stuck SparkApplications the operator can't move forward, or archaeological cleanup after operator/quota misconfiguration. Filter by the Workflow-managed label so the query only targets Workflow output — a blanket "delete every COMPLETED SparkApplication in lakehouse" would also catch the imperatively-applied `silver-games`, `silver-plays`, etc.:

```bash
# Drop every Argo-managed SparkApplication regardless of state
kubectl delete sparkapplication -n lakehouse \
  -l app.kubernetes.io/managed-by=argo-workflows

# Or scope tighter to just the terminal ones (rarely needed with TTL=60s)
kubectl get sparkapplication -n lakehouse \
  -l app.kubernetes.io/managed-by=argo-workflows -o json \
  | jq -r '.items[] | select(.status.applicationState.state == "COMPLETED" or .status.applicationState.state == "FAILED") | .metadata.name' \
  | xargs -r kubectl delete sparkapplication -n lakehouse
```

To drop a specific workflow (both the Workflow object AND any lingering SparkApplications it created):

```bash
argo delete -n lakehouse <workflow-name>
kubectl delete sparkapplication -n lakehouse \
  -l workflows.argoproj.io/workflow=<workflow-name>
```

## Out of scope (V1)

- Argo Events / push triggers (V2)
- Exit hooks that write `silver.pipeline_runs` rows (deferred to the pipeline-health-dashboard Phase 2)
