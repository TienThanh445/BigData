#!/usr/bin/env bash
# Install pinned CLI tools into WSL Ubuntu (run as root):
#   wsl -d Ubuntu-24.04 -u root -- bash infra/wsl/install-tools.sh
# Each binary is checked against its published sha256 before install.
set -euo pipefail

K3D_VERSION=v5.8.3
HELM_VERSION=v3.18.4
KUBECTL_VERSION=v1.31.5   # matches the k3s image used by infra/k3d/cluster.yaml

tmp=$(mktemp -d); cd "$tmp"
apt-get update -qq && apt-get install -y -qq curl ca-certificates jq >/dev/null

# k3d
curl -fsSLo k3d https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}/k3d-linux-amd64
curl -fsSL https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}/checksums.txt \
  | grep ' _dist/k3d-linux-amd64$' | awk '{print $1"  k3d"}' | sha256sum -c -
install -m 0755 k3d /usr/local/bin/k3d

# helm
curl -fsSLO https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz
echo "$(curl -fsSL https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz.sha256sum | awk '{print $1}')  helm-${HELM_VERSION}-linux-amd64.tar.gz" | sha256sum -c -
tar xzf helm-${HELM_VERSION}-linux-amd64.tar.gz
install -m 0755 linux-amd64/helm /usr/local/bin/helm

# kubectl
curl -fsSLO https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl
echo "$(curl -fsSL https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl.sha256)  kubectl" | sha256sum -c -
install -m 0755 kubectl /usr/local/bin/kubectl

# MinIO client: dl.min.io no longer serves binaries (HTTP 410, checked 2026-11-30),
# so `mc` runs from a container image inside the cluster instead (see infra/minio/).

cd / && rm -rf "$tmp"
k3d version; helm version --short; kubectl version --client
