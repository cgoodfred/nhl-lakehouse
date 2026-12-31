# Adding cgdesk1 to K3s

As of 2026-12-30, the [live cluster](architecture.md#kubernetes-topology)
has three Pi nodes. Storage, swap, hostname and GPU host checks passed on
`cgdesk1` after reboot. It remains a standalone host pending the K3s join.

## Placement

| Host | LAN address | Role | Storage or compute |
| --- | --- | --- | --- |
| `pi-master` | `192.168.1.90` | ARM64 control plane | SeaweedFS master |
| `pi-node-one` | `192.168.1.91` | ARM64 worker | SeaweedFS filer |
| `pi-node-two` | `192.168.1.92` | ARM64 worker | SeaweedFS volume server |
| `cgdesk1` | `192.168.1.93` | Planned AMD64 worker | Spark drivers and executors, local inference |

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

## Remaining rollout

- [x] Upgrade the existing cluster to the stable K3s release.
- [ ] Match the AMD64 agent version to the live control plane. Register
      `cgdesk1` as an agent with a compute label and a `NoSchedule` taint.
      Verify node readiness, pod DNS, registry access and monitoring coverage.
- [ ] Verify the NVIDIA runtime in K3s containerd, configure the GPU device
      plugin and confirm a pod requesting one GPU can run `nvidia-smi`.
- [ ] Add matching placement rules for Spark drivers and executors in the
      [Argo templates](../workflows/templates/) and [standalone manifests](../spark/k8s/).
      Mount writable scratch storage and verify Spark uses it during a shuffle.
- [ ] Compare equivalent runs on the Pis and the Ryzen. Measure elapsed time,
      memory, spill and network use before changing executor sizes. Keep
      [Silver parallelism at one](../workflows/README.md) under the current
      [namespace quota](../infra/namespace.tf). Adding a node leaves that quota unchanged.
- [ ] Deploy a private inference service with the model volume mounted.
      Verify a model persists across pod restarts and test inference while
      Spark runs. Plan read-only access to the lakehouse separately.
