#!/usr/bin/env bash
# Prepare the standalone Ubuntu compute host before the K3s agent joins.
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C

stop() { printf 'Stopped. %s\n' "$*" >&2; exit 1; }

mode=${1:---check}
case "$mode" in
    --check|--verify) ;;
    --install) (( EUID == 0 )) || stop "Run --install with sudo." ;;
    *) stop "Use --check, --install or --verify." ;;
esac
[[ $(hostname -s) == cgdesk1 && $(dpkg --print-architecture) == amd64 ]] ||
    stop "Expected cgdesk1 on AMD64."
[[ $(lspci -n -d 10de:2f04) ]] || stop "RTX 5070 missing."
[[ $(mokutil --sb-state) == *"SecureBoot enabled"* ]] || stop "Check Secure Boot."

if [[ $mode == --verify ]]; then
    for path in /var/lib/rancher/k3s /srv/spark /srv/models; do
        findmnt --mountpoint "$path" --output SOURCE,TARGET,FSTYPE,SIZE
    done
    [[ -z $(swapon --show --noheadings) ]] || stop "Swap is active."
    for node in pi-master pi-node-one pi-node-two cgdesk1; do
        getent ahostsv4 "$node" | awk 'NR==1 {print $3, $1}'
    done
    nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv
    command -v nvidia-container-runtime || stop "NVIDIA Container Runtime missing."
    nvidia-ctk --version
    devices=$(nvidia-ctk cdi list)
    printf '%s\n' "$devices"
    grep -q 'nvidia.com/gpu=' <<< "$devices" || stop "Check nvidia-cdi-refresh.service."
    # Even --version delegates to a low-level runtime. K3s supplies its own
    # runtime path to containerd, which can differ from the login shell's PATH.
    if command -v runc >/dev/null || command -v crun >/dev/null; then
        nvidia-container-runtime --version
    else
        printf 'No runc or crun on the host PATH. Skipping the standalone runtime check.\n'
    fi
    printf 'Host GPU and CDI checks passed. Verify container access separately with a K3s GPU pod.\n'
    exit 0
fi

kernel=$(uname -r)
driver=(linux-modules-nvidia-620-open-generic "linux-modules-nvidia-620-open-$kernel"
        nvidia-driver-620-open nvidia-utils-620)
toolkit=(nvidia-container-toolkit nvidia-container-toolkit-base
         libnvidia-container-tools libnvidia-container1)
repo=https://nvidia.github.io/libnvidia-container
fingerprint=C95B321B61E88C1809C4F759DDCAE044F796ECB0
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export GNUPGHOME="$tmp"
curl -fsSL --retry 3 "$repo/gpgkey" -o "$tmp/key.asc"
primary=$(gpg --batch --show-keys --with-colons "$tmp/key.asc" |
    awk -F: '$1=="pub"{want=1} $1=="fpr" && want {print $10; want=0}')
[[ $primary == "$fingerprint" ]] || stop "Unexpected NVIDIA repository signing key."
gpg --batch --dearmor -o "$tmp/nvidia.gpg" "$tmp/key.asc"

source_line() {
    printf 'deb [arch=amd64 signed-by=%s] %s/stable/deb/amd64 /\n' "$1" "$repo"
}

simulate() {
    local plan
    plan=$(apt-get --simulate --no-remove --no-install-recommends install "$@")
    if grep -Eq '^(Remv |Inst nvidia-dkms-)' <<< "$plan"; then
        stop "Review package removals or DKMS fallback before continuing."
    fi
    grep -E '^[0-9]+ upgraded|^Inst (nvidia-driver-|linux-modules-nvidia-|nvidia-container-|libnvidia-container)' <<< "$plan"
}

if [[ $mode == --check ]]; then
    simulate "${driver[@]}"
    # Test the new repository without changing system APT sources or caches.
    source_line "$tmp/nvidia.gpg" > "$tmp/nvidia.list"
    mkdir -p "$tmp/lists/partial"
    opts=(-o "Dir::Etc::sourcelist=$tmp/nvidia.list" -o Dir::Etc::sourceparts=-
          -o "Dir::State::lists=$tmp/lists" -o "Dir::Cache=$tmp" -o Debug::NoLocking=true)
    apt-get "${opts[@]}" --error-on=any update
    apt-get "${opts[@]}" --simulate --no-remove --no-install-recommends install "${toolkit[@]}"
    exit 0
fi

keyring=/usr/share/keyrings/nvidia-container-toolkit-keyring.gpg
source_file=/etc/apt/sources.list.d/nvidia-container-toolkit.list
source_line "$keyring" > "$tmp/nvidia.list"
for dest in "$keyring" "$source_file"; do
    src="$tmp/nvidia.list"
    if [[ $dest == "$keyring" ]]; then src="$tmp/nvidia.gpg"; fi
    if [[ -e $dest || -L $dest ]]; then
        cmp -s "$src" "$dest" || stop "Existing $dest differs. Review it before retrying."
    fi
done
install -m 0644 "$tmp/nvidia.gpg" "$keyring"
install -m 0644 "$tmp/nvidia.list" "$source_file"
apt-get --error-on=any update
simulate "${driver[@]}" "${toolkit[@]}"
apt-get --no-remove --no-install-recommends -y install "${driver[@]}" "${toolkit[@]}"
signer=$(modinfo -k "$kernel" -F signer nvidia)
[[ -n $signer ]] || stop "No NVIDIA module signer found for $kernel."
printf 'NVIDIA kernel module signer: %s\n' "$signer"
for tool in nvidia-smi nvidia-ctk nvidia-container-runtime; do
    command -v "$tool" || stop "Missing executable: $tool"
done
printf 'Packages installed. Reboot cgdesk1, then run this script with --verify.\n'
