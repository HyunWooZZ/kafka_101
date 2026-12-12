#!/usr/bin/env bash
# Creates or removes the lab cluster: k3s (via k3d) + Strimzi + Kafka.
#
#   scripts/cluster.sh up      create everything and wait until Kafka is ready
#   scripts/cluster.sh down    delete the cluster
#   scripts/cluster.sh status  show pods
set -euo pipefail

CLUSTER=kafka-quest
NS=kafka
STRIMZI_VERSION=1.3.1
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

up() {
  if ! k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
    # Host networking: NodePorts open directly on this machine's localhost with
    # no Docker port proxy in between. A proxy accepts connections even while a
    # broker is down and then drops them, which clients cannot tell apart from
    # a TLS/SASL misconfiguration. Linux only (Codespaces, GitHub Actions).
    k3d cluster create "$CLUSTER" \
      --network host \
      --no-lb \
      --k3s-arg "--disable=traefik@server:0" \
      --k3s-arg "--disable=metrics-server@server:0" \
      --wait
  else
    # The cluster survives a stopped Codespace but its containers do not
    # restart on their own. Starting a running cluster is a no-op.
    k3d cluster start "$CLUSTER" --wait
  fi

  kubectl get namespace "$NS" >/dev/null 2>&1 || kubectl create namespace "$NS"
  curl -sSfL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml" \
    | sed "s/namespace: .*/namespace: ${NS}/" \
    | kubectl apply -n "$NS" -f - >/dev/null
  kubectl -n "$NS" rollout status deployment/strimzi-cluster-operator --timeout=300s

  kubectl -n "$NS" apply -f "$ROOT/k8s/kafka.yaml" -f "$ROOT/k8s/postgres.yaml"
  echo "Waiting for Kafka to become ready (first start takes a few minutes)..."
  kubectl -n "$NS" wait kafka/studio --for=condition=Ready --timeout=900s
  kubectl -n "$NS" rollout status deployment/postgres --timeout=300s
  echo "Kafka is ready. Bootstrap: localhost:30092"
  echo "PostgreSQL is ready: postgres://studio:studio@localhost:30432/studio"
}

down() {
  k3d cluster delete "$CLUSTER"
}

status() {
  kubectl -n "$NS" get kafka,kafkanodepool,deployment,pods -o wide
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  status) status ;;
  *) echo "usage: $0 up|down|status" >&2; exit 2 ;;
esac
