#!/usr/bin/env bash
# Stage the matching release as cgood, then use sudo once to join the worker.
set -euo pipefail
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C
umask 077
stop() { printf 'Stopped. %s\n' "$*" >&2; exit 1; }

stage=/home/cgood/cgdesk1-join
version=v1.37.4+k3s1
server=https://192.168.1.90:6443
ca=7b07583b4df2e5894a219920f4d8779a09765606149c6601dc5a53440aa9238e
check_release() {
    sha256sum --check <<'SUMS'
ad6b0a993104a25431e33689048daa021c446e0dbe084da22ab3efe4cea65107  k3s
ed01f89fd977bf20ac1516bbebf8370bf3ddbaa55dac8aba610956a4c78cc00b  install.sh
SUMS
}

[[ $(hostname -s) == cgdesk1 && $(dpkg --print-architecture) == amd64 ]] ||
    stop "Expected cgdesk1 on AMD64."
ip -4 addr show dev enp7s0 | grep -q 'inet 192\.168\.1\.93/' || stop "Check wired address."
[[ -z $(swapon --show --noheadings) ]] || stop "Swap is active."
for pair in k3sdata:/var/lib/rancher/k3s sparkscratch:/srv/spark modeldata:/srv/models; do
    [[ $(findmnt -n -o SOURCE -M "${pair#*:}") == "/dev/mapper/ubuntu--vg-${pair%%:*}" ]] ||
        stop "Check mount ${pair#*:}."
done
command -v nvidia-container-runtime >/dev/null
nvidia-ctk cdi list | grep -q '^nvidia.com/gpu=0$' || stop "GPU missing."
# Pin the CA obtained separately over authenticated SSH to pi-master.
[[ $(curl -kfSs --max-time 10 "$server/cacerts" | sha256sum | cut -d' ' -f1) == "$ca" ]] ||
    stop "Cluster CA mismatch."

case ${1:-} in
    --stage)
        [[ $(id -un) == cgood ]] || stop "Stage as cgood."
        mkdir -p "$stage"
        chmod 700 "$stage"
        cd "$stage"
        curl -fsSL --retry 3 "https://github.com/k3s-io/k3s/releases/download/$version/k3s" -o k3s
        curl -fsSL --retry 3 "https://raw.githubusercontent.com/k3s-io/k3s/$version/install.sh" -o install.sh
        check_release
        exit 0 ;;
    --check) cd "$stage"; check_release; exit 0 ;;
    --join) (( EUID == 0 )) || stop "Use sudo for --join." ;;
    *) stop "Use --stage, --check or --join." ;;
esac

for path in /etc/rancher/k3s /etc/rancher/node /usr/local/bin/k3s /etc/systemd/system/k3s{,-agent}.service; do
    [[ ! -e $path ]] || stop "Inspect existing $path before proceeding."
done
[[ $(ufw status) == "Status: inactive" ]] || stop "Review firewall rules before joining."
[[ -f $stage/bootstrap-token && $(find "$stage/bootstrap-token" -type f -mmin -55) ]] ||
    stop "Stage a fresh one-hour bootstrap token before joining."
tmp=$(mktemp -d /run/cgdesk1-join.XXXXXXXX)
trap 'rm -rf -- "$tmp"' EXIT
cd "$tmp"
cp "$stage"/{k3s,install.sh,bootstrap-token} .
check_release
grep -Eq "^K10${ca}::[a-z0-9]{6}\\.[a-z0-9]{16}$" bootstrap-token || stop "Check bootstrap token."
chmod 755 k3s
./k3s --version | grep -F "k3s version $version "
install -m 0755 k3s /usr/local/bin/k3s
install -d -m 0700 /etc/rancher/k3s
install -m 0600 bootstrap-token /etc/rancher/k3s/agent-token
rm -- "$stage/bootstrap-token"
cat > /etc/rancher/k3s/config.yaml <<EOF
server: $server
token-file: /etc/rancher/k3s/agent-token
node-name: cgdesk1
node-ip: 192.168.1.93
node-label:
  - cluster.cgood.dev/compute=true
node-taint:
  - cluster.cgood.dev/compute=true:NoSchedule
EOF
INSTALL_K3S_SKIP_DOWNLOAD=true /bin/sh ./install.sh agent
systemctl is-active k3s-agent
grep -F 'runtimes."nvidia"' /var/lib/rancher/k3s/agent/etc/containerd/config.toml ||
    grep -F nvidia-container-runtime /var/lib/rancher/k3s/agent/etc/containerd/config.toml
printf 'Agent started. Verify node readiness and GPU scheduling from kubectl.\n'
