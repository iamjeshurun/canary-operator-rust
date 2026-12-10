#!/usr/bin/env sh
# Local k3s (with bundled Traefik) in Docker. Writes .kube/config for host kubectl and the operator.
# Ingress: http://127.0.0.1:8088. Usage: scripts/cluster.sh up|down
set -eu
NAME=${CLUSTER_NAME:-canary-k3s}
IMAGE=${K3S_IMAGE:-rancher/k3s:v1.31.5-k3s1}
DIR=$(cd "$(dirname "$0")/.." && pwd)
case "${1:-up}" in
up)
  if ! docker inspect "$NAME" >/dev/null 2>&1; then
    mkdir -p "$DIR/.kube"
    docker run -d --name "$NAME" --privileged -p 127.0.0.1:6443:6443 -p 127.0.0.1:8088:80 \
      -e K3S_KUBECONFIG_OUTPUT=/output/kubeconfig.yaml -e K3S_KUBECONFIG_MODE=666 \
      -v "$DIR/.kube:/output" "$IMAGE" server --disable=metrics-server >/dev/null
  fi
  for i in $(seq 120); do
    [ -f "$DIR/.kube/kubeconfig.yaml" ] && KUBECONFIG="$DIR/.kube/kubeconfig.yaml" kubectl get crd traefikservices.traefik.io >/dev/null 2>&1 && break
    sleep 2
  done
  cp "$DIR/.kube/kubeconfig.yaml" "$DIR/.kube/config"
  KUBECONFIG="$DIR/.kube/config" kubectl wait --for=condition=Available -n kube-system deploy/traefik --timeout=180s
  ;;
down)
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$DIR/.kube"
  ;;
esac
