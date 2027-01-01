# Adding cgdesk1 to K3s

As of 2026-12-31, the [live cluster](architecture.md#kubernetes-topology)
has three Pi nodes and one AMD64 worker. All four nodes were Ready on
`v1.37.4+k3s1` after the join. Both test pods succeeded and were removed.

## Placement

| Host | LAN address | Role | Storage or compute |
| --- | --- | --- | --- |
| `pi-master` | `192.168.1.90` | ARM64 control plane | SeaweedFS master |
| `pi-node-one` | `192.168.1.91` | ARM64 worker | SeaweedFS filer |
| `pi-node-two` | `192.168.1.92` | ARM64 worker | SeaweedFS volume server |
| `cgdesk1` | `192.168.1.93` | AMD64 compute worker | Spark drivers and executors, private Ollama inference |

The Ubuntu 26.04 server has a Ryzen 7 9800X3D (8 cores, 16 threads),
about 29 GiB of usable RAM, an RTX 5070, a 1 TB Lexar NM790 NVMe drive
and gigabit Ethernet. The cluster API responded over verified TLS from
this host. The Spark image currently in use supports both architectures.

## Installed storage layout

The `ubuntu-vg` volume group uses `/dev/nvme0n1p3`. The boot partitions
and root volume are unchanged. All three new ext4 filesystems are mounted
and their UUIDs match the entries in `/etc/fstab`.

| Logical volume | Mount point | Size | Use |
| --- | --- | ---: | --- |
| `ubuntu-lv` | `/` | 100 GiB | Existing Ubuntu installation |
| `k3sdata` | `/var/lib/rancher/k3s` | 128 GiB | K3s state, container images and default local storage |
| `sparkscratch` | `/srv/spark` | 128 GiB | Disposable Spark shuffle and spill files |
| `modeldata` | `/srv/models` | 256 GiB | Persistent model downloads |

The three new volumes use 512 GiB of the original 850.82 GiB free,
leaving approximately 338.82 GiB for future growth.
All volumes share one physical drive. SeaweedFS remains
the durable store for raw NHL data and Iceberg tables.

## Host preparation

- [x] Verify the wired address, hostname, root device and API connectivity.
- [x] Confirm the current Spark image includes Linux AMD64 and ARM64 builds.
- [x] Verify LVM capacity, allocate all three volumes and mount them by UUID.
- [x] Verify all four hostname mappings on `cgdesk1` and confirm swap is disabled.
- [x] Confirm all three mount UUIDs, disabled swap and hostname mappings after reboot.

The first run stopped before formatting `k3sdata`. The corrected script
verified the interrupted allocation and reused it. The setup script
retained `/swap.img` and disabled its entry in `/etc/fstab`. Backups of
`/etc/hosts`, `/etc/fstab` and LVM metadata are under `/root/cgdesk1-prep-*`.
The metadata backups do not include filesystem data.

### Post-reboot checks

Run these checks on the host. Expect the addresses above, no active swap,
and three distinct ext4 mounts matching the volume names. Check logical
volume sizes with `lvs` because filesystem overhead reduces usable space.

```sh
getent ahostsv4 pi-master pi-node-one pi-node-two cgdesk1
swapon --show
sudo vgs ubuntu-vg
sudo lvs ubuntu-vg
sudo findmnt --verify
for path in /var/lib/rancher/k3s /srv/spark /srv/models; do
  findmnt --mountpoint "$path" --output SOURCE,UUID,TARGET,FSTYPE,SIZE
done
```

## Phases 3 and 4 — NVIDIA driver and container runtime

- [x] Confirm that Ubuntu recommends the 620 open driver for this RTX 5070.
- [x] Simulate both package installs on the host and verify NVIDIA's signed APT index.
- [x] Install the driver and toolkit, then reboot with Secure Boot enabled.
- [x] Verify the signed driver, GPU memory, runtime binary and CDI device list.

The active NVIDIA module is signed by Canonical. Driver 620.85.02 reports
12,227 MiB on the RTX 5070. Toolkit 1.20.3-1 exposes one GPU through CDI.
The index, GPU UUID and `all` entries refer to that same device.

The [host installer](../scripts/cgdesk1-gpu.sh) is staged at
`/home/cgood/cgdesk1-gpu.sh`. It targets this Ubuntu AMD64 host. It uses
[Ubuntu's precompiled kernel modules](https://ubuntu.com/server/docs/how-to/graphics/install-nvidia-drivers/)
and [NVIDIA's stable toolkit repository](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html).
The preflight on 2026-12-30 resolved driver 620.85.02 and toolkit 1.20.3-1.
APT resolves package updates again during installation.

Run on `cgdesk1`. The default check uses temporary files for the NVIDIA
repository. The install step adds the repository with a dedicated keyring,
installs the packages and checks the kernel module signer. The reboot ends
the SSH session.

```sh
bash /home/cgood/cgdesk1-gpu.sh --check
sudo /bin/bash /home/cgood/cgdesk1-gpu.sh --install && sudo reboot
```

After reconnecting, run `bash /home/cgood/cgdesk1-gpu.sh --verify` and the
[storage checks](#post-reboot-checks). Expect `nvidia-smi` to report the RTX
5070 and `nvidia-ctk cdi list` to include an NVIDIA GPU. If the device list
is empty, check `sudo journalctl -b -u nvidia-cdi-refresh.service` and
[NVIDIA's CDI troubleshooting guide](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/cdi-support.html).

The [NVIDIA runtime](https://github.com/NVIDIA/nvidia-container-toolkit/blob/main/cmd/nvidia-container-runtime/README.md)
invokes a low-level runtime even for `--version`. Before the join, neither
`runc` nor `crun` was on the host PATH. A temporary copy of Ubuntu's `runc`
confirmed the version check works. The verifier skips that standalone check
when both binaries are absent and still requires successful CDI discovery.

Leave containerd configuration to the K3s agent. On first startup,
[K3s detects the installed NVIDIA runtime](https://docs.k3s.io/advanced#nvidia-container-runtime).
After joining, confirm that the generated configuration includes the runtime
and run a GPU test pod once the device plugin advertises the resource.

## Pi cluster upgrade

On 2026-12-30, the K3s stable and latest channels both selected
[`v1.37.4+k3s1`](https://docs.k3s.io/release-notes/v1.37.X).
The [manual upgrade](https://docs.k3s.io/upgrades/manual) preserved each
node's systemd settings. Each round replaced the verified ARM64 binary
on `pi-master`, then `pi-node-one`, then `pi-node-two`.

| Round | Verified on all three nodes |
| --- | --- |
| Starting version | `v1.33.6+k3s1` |
| 1 | `v1.33.13+k3s2` |
| 2 | `v1.34.13+k3s1` |
| 3 | `v1.35.12+k3s1` |
| 4 | `v1.36.8+k3s1` |
| 5 | `v1.37.4+k3s1` |

The final checks confirmed three Ready nodes, containerd `2.3.8-k3s1`,
14 bound volume claims, seven Traefik routes and a healthy Kubernetes API.
The dashboard and `/_stcore/health` both returned HTTP 200. The next
scheduled pipeline run will exercise Argo and Spark on the upgraded cluster.

Before each round, each Pi saved its previous binary, service files and
configuration in a root-only directory under
`/var/backups/k3s/upgrade-20261230/before-<version>/`. On `pi-master`,
each directory also contains an integrity-checked SQLite snapshot in
`db/state.db` and the matching server token. Keep the token with the
[datastore backup](https://docs.k3s.io/datastore/backup-restore) and
protect both as secrets. These are local recovery copies on the same
disks as the live installations. Application volume contents are outside
their scope.

## Phase 5 — K3s agent

The [join script](../scripts/cgdesk1-join.sh) installed and enabled
`k3s-agent` on `cgdesk1`. It checks the three mounts, swap, wired address,
CDI, the cluster CA fingerprint and both SHA-256 digests before installation.
The pinned [K3s release](https://github.com/k3s-io/k3s/releases/tag/v1.37.4%2Bk3s1)
must match the control plane. Review the version, hashes and CA before
reusing these instructions on a rebuilt cluster.

For a fresh install, stage the files from the operator's checkout. The
[bootstrap token](https://docs.k3s.io/cli/token) travels directly between
SSH sessions. Keep it out of source control, logs and shell history.

```sh
scp scripts/cgdesk1-join.sh cgood@192.168.1.93:/home/cgood/
ssh cgood@192.168.1.93 'bash ~/cgdesk1-join.sh --stage'
set -o pipefail
ssh pi-master 'sudo -n k3s token create --ttl 1h --description cgdesk1-worker-join' |
  ssh cgood@192.168.1.93 'umask 077 && cd ~/cgdesk1-join && cat > bootstrap-token'
ssh -t cgood@192.168.1.93 'sudo /bin/bash /home/cgood/cgdesk1-join.sh --join'
```

The installer accepts tokens staged within the last 55 minutes. If that
window passes before installation, repeat the token pipeline with a new
token. If an install has already started, inspect `systemctl status k3s-agent`
before retrying. The script refuses to overwrite existing K3s configuration.

The agent registers with label `cluster.cgood.dev/compute=true` and taint
`cluster.cgood.dev/compute=true:NoSchedule`. Workloads targeting this node
use a selector and a matching toleration. After registration, the worker
received pod CIDR `10.42.2.0/24`. The kubelet reported 124.9 GiB of image
storage after a transient zero-capacity warning at startup. The network
test pulled the AMD64 Spark image and reached all three services below.

Mimir reported node exporter up at `192.168.1.93:9100` and one allocatable
GPU via kube-state-metrics. The [OpenTelemetry agent](../infra/monitoring-otel.tf)
tolerates the compute taint. The gateway preserves node names supplied by
agents so pod metrics retain their source node.

From the operator's checkout, verify the node and run the network test.
It pulls a pinned Spark image from GHCR and uses Python to test DNS and
TCP connections to the API, Lakekeeper and SeaweedFS without data credentials.

```sh
kubectl wait --for=condition=Ready node/cgdesk1 --timeout=180s
kubectl get node cgdesk1 -L cluster.cgood.dev/compute -o wide
kubectl get node cgdesk1 -o jsonpath='{.spec.taints}'
kubectl get pods -A --field-selector spec.nodeName=cgdesk1 -o wide
kubectl create -f infra/k8s/cgdesk1-network-check.yaml
kubectl -n default wait --for=jsonpath='{.status.phase}'=Succeeded pod/cgdesk1-network-check --timeout=600s
kubectl -n default logs cgdesk1-network-check
kubectl -n default delete pod cgdesk1-network-check
```

## Phase 6 — GPU scheduling

The operator installed the [NVIDIA device plugin](../infra/k8s/nvidia-device-plugin.yaml)
in `kube-system` with the upstream [v0.20.2 image](https://github.com/NVIDIA/k8s-device-plugin/releases/tag/v0.20.2)
pinned by digest. The DaemonSet selects only the labeled `cgdesk1` host.
Zero desired pods is expected before registration. The plugin uses K3s's
`nvidia` RuntimeClass and the kubelet device-plugin directory. The CI
runner does not need write access to `kube-system`.

The GPU test requested one `nvidia.com/gpu` and ran `nvidia-smi` on
`cgdesk1`. It exited successfully with one NVIDIA GeForce RTX 5070,
driver 620.85.02 and 12,227 MiB of memory. The GPU was free after cleanup.
Once Ollama is deployed, scale it to zero before repeating this GPU
scheduling test. Restore the replica after the test pod exits.

For a fresh cluster, create the plugin with
`kubectl create -f infra/k8s/nvidia-device-plugin.yaml`. After registration,
expect one Ready plugin, one allocatable GPU and one RTX 5070 in the
test output. Check the test pod's events and logs before cleanup on failure.

```sh
kubectl -n kube-system rollout status ds/nvidia-device-plugin --timeout=180s
kubectl wait --for=jsonpath='{.status.allocatable.nvidia\.com/gpu}'=1 node/cgdesk1 --timeout=180s
kubectl create -f infra/k8s/cgdesk1-gpu-check.yaml
kubectl -n default wait --for=jsonpath='{.status.phase}'=Succeeded pod/cgdesk1-gpu-check --timeout=300s
kubectl -n default logs cgdesk1-gpu-check
kubectl -n default delete pod cgdesk1-gpu-check
```

## Phase 6.5 — Verify monitoring after Deploy

Expect four Ready collectors, including one on `cgdesk1`.

```sh
kubectl -n monitoring rollout status ds/monitoring-otel-agent-agent
kubectl -n monitoring get pods -l app.kubernetes.io/instance=monitoring-otel-agent -o wide
```

In Grafana Explore, run `count by (k8s_node_name) (k8s_pod_memory_working_set_bytes)`
against Mimir. Confirm that each node has samples and check pod names against
Kubernetes placement. To test Loki, repeat the network check above and query
`{k8s_namespace_name="default", k8s_pod_name="cgdesk1-network-check"}` for
its new connection messages. The collector tails new lines, so historical
pod output may be absent.

## Phase 7 — Spark placement

Both Spark pod roles select `cluster.cgood.dev/compute=true` and tolerate its
`NoSchedule` taint. Only `cgdesk1` has that label. Prepare the same filesystem
and directory before labeling another worker. The Argo polling pods, Spark
Operator, ingest CLI and durable storage stay on the Pis. The Spark pods
request no GPU. Executor sizes, namespace quotas and DAG concurrency are
unchanged.

The pinned Spark image runs as UID and GID 185. For a fresh worker, verify
the mount and create only the Spark subdirectory. Run on `cgdesk1` before
submitting any jobs.

```sh
test "$(findmnt -n -o SOURCE -M /srv/spark)" = /dev/mapper/ubuntu--vg-sparkscratch &&
  sudo install -d -m 0700 -o 185 -g 185 /srv/spark/nhl
stat -c '%n %a %u:%g' /srv/spark/nhl
```

The `spark-local-dir-1` volume mounts this directory at
`/var/data/spark-local` in both pods. Spark sets `SPARK_LOCAL_DIRS` from
the mount. The pods share the scratch filesystem and Spark creates unique
block manager directories. Monitor free space with `df -h /srv/spark`.
After a crash check for abandoned files before reclaiming space. Never
clear the shared path while jobs are running.

The pre-deploy Argo test used the edited single-table template with a
temporary Python entry point. The driver and executor both ran on `cgdesk1`
as UID 185 on the scratch device. Repartitioning 250,000 synthetic rows
produced eight shuffle files totaling 1,270,232 bytes. A read from
`nhl.silver.games` succeeded. No production tables were modified by the test.

Run the offline check from the repo root. During a pipeline run, confirm
that both Spark roles land on the worker and inspect the driver and
executor logs for block manager paths under `/var/data/spark-local`.

```sh
uv run --script scripts/validate-spark-placement.py
kubectl -n lakehouse get pods -l spark-role -o wide -w
```

If the worker is offline, new Spark pods can remain Pending. To restore
Pi scheduling, revert the compute selector, toleration, volume and mounts
together in both templates and the standalone manifests. Deploy via the
normal PR workflow. Check for partial writes and active jobs before
resubmitting an affected run. Template updates apply to new submissions.

## Phase 9 — Private local inference

Spark benchmarking is deferred. The [inference runbook](../infra/k8s/inference/README.md)
covers the operator-managed installation, chat commands and recovery.
Ollama runs separately from Spark in `inference` and reserves one GPU.
Only the downloader writes to `/srv/models/ollama`. The serving pod mounts
that directory read-only and uses the `nvidia` runtime. The pod's 12 GiB
memory limit applies to system RAM, separate from the GPU's VRAM.

The [NHL question tool](../scripts/ask_nhl.py) keeps the credentials in
the existing dashboard process environment. A fixed reader exports a
bounded snapshot of selected games and goals columns to the operator's
machine. The model receives the schema and filtered results over a
temporary port forward. Model-generated SQL runs on a read-only in-memory
copy. There is no public chat endpoint.

During rollout, the replacement Ollama pod found the same Qwen3.5 9B
manifest on disk. Ollama reported all 33 layers on the RTX 5070 and an
8,192-token context. Cold generation took about a minute after a restart.
With the model warm, the question tool counted 1,312 completed regular-season
games in 2025–26 while a Spark executor was active on the same node.
All 16 checks in the scheduled pipeline's validation step passed.

## Remaining rollout

- [x] Upgrade the existing cluster to the stable K3s release.
- [x] Match the AMD64 agent version to the live control plane. Register
      `cgdesk1` as an agent with a compute label and a `NoSchedule` taint.
      Verify node readiness, pod DNS, registry access and host metrics.
- [x] Verify the NVIDIA runtime in K3s containerd, configure the GPU device
      plugin and confirm a pod requesting one GPU can run `nvidia-smi`.
- [x] Add matching placement rules for Spark drivers and executors in the
      [Argo templates](../workflows/templates/) and [standalone manifests](../spark/k8s/).
      Mount writable scratch storage and verify Spark uses it during a shuffle.
- [ ] Compare equivalent runs on the Pis and the Ryzen. Measure elapsed time,
      memory, spill and network use before changing executor sizes. Keep
      [Silver parallelism at one](../workflows/README.md) under the current
      [namespace quota](../infra/namespace.tf). Adding a node leaves that quota unchanged.
- [x] Deploy a private inference service with the model volume mounted.
      Verify a model persists across pod restarts and test inference while
      Spark runs.
- [x] Provide operator-only read access to selected games and goals through
      a bounded snapshot. Keep model-generated SQL out of the live catalog.
