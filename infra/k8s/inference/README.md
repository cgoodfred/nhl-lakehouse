# Private inference on cgdesk1

One Ollama replica serves [Qwen3.5 9B](https://ollama.com/library/qwen3.5:9b)
in Q4_K_M precision on the RTX 5070. The default context is 8,192 tokens.
The server handles one generation at a time and unloads idle weights after
ten minutes. Kubernetes keeps the GPU assigned to the pod until it stops.
Spark continues to use the CPU and its own scratch volume.

## Ask questions about the NHL data

From the repo root on the operator's computer, use Python 3.12+ and the
cluster's `kubectl` context. This opens a private connection automatically.

```sh
python3 scripts/ask_nhl.py "Which three players had the most recorded regular-season goals in 2025-26?"
python3 scripts/ask_nhl.py
```

The second command opens a session. Ask independent questions against
the same snapshot. Enter `/bye` and start another session to refresh.
Try comparing home and away scores in completed games or breaking down
power-play goals by team. The tool prints snapshot IDs and timestamps,
generated SQL, result rows and a summary. Review the SQL and filters before
relying on an answer. The model can misunderstand a question.

| Local table | Iceberg source | Coverage |
| --- | --- | --- |
| `games` | `nhl.silver.games` | Game date, season, teams, status, scores and team shots on goal |
| `goals` | `nhl.gold.player_shots` | Recorded goals with coordinates, scorer, team, period, strength and shot type |

Goal coverage excludes events without coordinates. Official scoring totals
can differ. The export does not contain player shot attempts, assists,
salaries or tracking frames. Each table is pinned to its own current
Iceberg snapshot at session start. Their refresh times can differ during
a pipeline run.

### Read boundary

1. The operator launches a [fixed reader](../../../scripts/nhl_snapshot.py)
   with `kubectl exec` in the existing dashboard container. It uses the
   dashboard's catalog client to scan only the listed fields, up to 100,000
   rows per table. Larger snapshots fail instead of returning partial data.
   This requires trusted operator access. Do not grant pod exec permissions
   to a public client or to the model.
2. [The CLI](../../../scripts/ask_nhl.py) creates an in-memory SQLite
   database on the operator's computer and makes it query-only. No generated
   SQL, prompt or model output is sent to the dashboard, Lakekeeper or S3.
   The reader reuses the dashboard's existing permissions. No new catalog
   identity or secret is issued.
3. The model proposes a query from the schema and question. SQLite allows
   reads of the two local tables and a small set of functions, with a
   three-second execution budget. At most 25 result rows are returned to
   the model for summarization. The CLI closes its temporary port forward
   and discards the database on exit.

The plain Ollama chat below has no data tools. Use the CLI above for
data-backed answers. Run the offline boundary tests with
`python3 -m unittest discover -s scripts -p test_ask_nhl.py`.

## Chat from the operator's computer

Use the cluster context for `pi-master`. This uses the CLI inside the pod.

```sh
kubectl -n inference exec -it deploy/ollama -- ollama run qwen3.5:9b
```

To use the HTTP API, keep this command running in one terminal.

```sh
kubectl -n inference port-forward --address 127.0.0.1 deployment/ollama 11434:11434
```

In another terminal, send a test prompt and check GPU residency.

```sh
curl -fsS --noproxy '*' http://127.0.0.1:11434/api/chat \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen3.5:9b","messages":[{"role":"user","content":"Explain icing in hockey in one sentence."}],"stream":false,"think":false}' | jq -r .message.content
kubectl -n inference exec deploy/ollama -- ollama ps
```

Stop the forward with Ctrl-C. The API has no application authentication.
Keep it on loopback and restrict Kubernetes exec and port-forward permissions.
There is no Service, Ingress, NodePort or tunnel route. The serving pod
has no service account token, network egress, lakehouse credentials or
access to the Spark and warehouse filesystems. Cloud features are disabled.
Do not put production credentials into prompts.

## Fresh installation

Run from the repo root. Confirm the separate NVMe mount and the single
allocatable GPU before creating the download Job. Stop if either check
fails. The host path is local to this machine.

```sh
ssh cgood@192.168.1.93 'test "$(findmnt -n -o SOURCE -M /srv/models)" = /dev/mapper/ubuntu--vg-modeldata'
kubectl wait --for=jsonpath='{.status.allocatable.nvidia\.com/gpu}'=1 node/cgdesk1 --timeout=60s
kubectl apply -f infra/k8s/inference/namespace.yaml
kubectl create -f infra/k8s/inference/pull.yaml
kubectl -n inference wait --for=condition=complete job/ollama-pull --timeout=60m
kubectl -n inference logs job/ollama-pull -c download --tail=6
kubectl apply -f infra/k8s/inference/ollama.yaml
kubectl -n inference rollout status deployment/ollama --timeout=5m
```

The Job initializes the empty `/srv/models/ollama` directory for UID 10001.
Only the download pod can contact DNS and public HTTPS destinations.
It uses the official Ollama client and checks both the registry manifest
and the local manifest SHA-256. The local copy includes additional layers
for the upstream index and manifest.
The serving pod runs as UID 10001 and mounts the model directory read-only.
Its startup probe checks the same digest. Chat state and temporary files
live on disposable pod storage. Restarting the pod requires no model pull.

## Operations

- Check `kubectl -n inference get pods -o wide` and
  `kubectl -n inference exec deploy/ollama -- ollama list` after a rollout.
- Release the GPU with `kubectl -n inference scale deploy/ollama --replicas=0`.
  Restore service with `--replicas=1`. Recreate rollouts briefly interrupt
  requests because only one GPU is available.
- For upgrades, review the image and model digests in both manifests.
  Keep the previous model files available before replacing a tag. Scale
  down the server, run the download Job, check its result, then apply the
  serving manifest. A completed Job expires after one day. If it still
  exists, remove only the completed Job before reusing its name.
- For rollback, apply the previous serving manifest with its matching
  model files. Scaling to zero preserves the model directory.
