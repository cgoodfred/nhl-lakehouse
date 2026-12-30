# Adding cgdesk1 to K3s

As of 2026-12-30, the [live cluster](architecture.md#kubernetes-topology)
has three Pi nodes. Storage, swap and hostname setup are complete on
`cgdesk1`. It remains a standalone host pending GPU setup and the K3s join.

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
- [ ] Repeat the checks below after the NVIDIA driver reboot to confirm persistence.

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

## Remaining rollout

- [ ] Install Ubuntu's signed NVIDIA driver with Secure Boot enabled.
      Reboot and verify the GPU and available memory with `nvidia-smi`.
- [ ] Install NVIDIA Container Toolkit before starting the K3s agent.
- [ ] Check K3s version compatibility with the control plane. Register
      `cgdesk1` as an agent with a compute label and a `NoSchedule` taint.
      Verify node readiness, pod DNS, registry access and monitoring coverage.
- [ ] Configure the GPU device plugin and confirm a test pod can use one GPU.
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
