#!/usr/bin/env bash
# Creates or removes the lab cluster: k3s (via k3d) + Strimzi + Kafka.
#
#   scripts/cluster.sh up      create everything and wait until Kafka is ready
#   scripts/cluster.sh down    delete the cluster
#   scripts/cluster.sh status  show pods
#   scripts/cluster.sh start <component>
#                              start a component that only some levels need
#                              (they list it under `needs:` in level.yaml)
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

  # k3d reports the cluster ready before its API server has settled; on a
  # busy machine (CI) watches then fail with "apiserver not ready".
  wait_for_api
  kubectl get namespace "$NS" >/dev/null 2>&1 || kubectl create namespace "$NS"
  curl -sSfL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml" \
    | sed "s/namespace: .*/namespace: ${NS}/" \
    | kubectl apply -n "$NS" -f - >/dev/null
  # A rollout watch can die with the API server's hiccups; check once more.
  kubectl -n "$NS" rollout status deployment/strimzi-cluster-operator --timeout=300s \
    || { wait_for_api && kubectl -n "$NS" rollout status deployment/strimzi-cluster-operator --timeout=300s; }

  kubectl -n "$NS" apply -f "$ROOT/k8s/kafka.yaml" -f "$ROOT/k8s/postgres.yaml"
  echo "Waiting for Kafka to become ready (first start takes a few minutes)..."
  kubectl -n "$NS" wait kafka/studio --for=condition=Ready --timeout=900s
  kubectl -n "$NS" rollout status deployment/postgres --timeout=300s
  echo "Kafka is ready. Bootstrap: localhost:30092"
  echo "PostgreSQL is ready: postgres://studio:studio@localhost:30432/studio"
}

# wait_for_api waits up to 2 minutes for the API server and the node to be ready.
wait_for_api() {
  local deadline=$((SECONDS + 120))
  until kubectl get --raw=/readyz >/dev/null 2>&1; do
    if (( SECONDS > deadline )); then
      echo "The Kubernetes API server is not ready after 2 minutes. Try: make down && make up" >&2
      return 1
    fi
    sleep 2
  done
  kubectl wait node --all --for=condition=Ready --timeout=120s >/dev/null
}

# start brings up one optional component and waits until it answers.
start() {
  case "${1:-}" in
    schema-registry)
      kubectl -n "$NS" apply -f "$ROOT/k8s/schema-registry.yaml" >/dev/null
      kubectl -n "$NS" rollout status deployment/schema-registry --timeout=300s
      wait_for_url http://localhost:30081/subjects
      echo "Schema Registry is ready: http://localhost:30081"
      ;;
    *) echo "unknown component '${1:-}' (known: schema-registry)" >&2; return 2 ;;
  esac
}

# wait_for_url waits up to two minutes until url has answered through its
# NodePort three seconds in a row. A freshly restarted pod can answer once
# and then drop connections for a moment while it settles.
wait_for_url() {
  local deadline=$((SECONDS + 120)) ok=0
  while (( ok < 3 )); do
    if curl -sSf -o /dev/null "$1" 2>/dev/null; then
      ok=$((ok + 1))
    else
      ok=0
    fi
    if (( SECONDS > deadline )); then
      echo "$1 does not answer steadily after two minutes. Try: make status" >&2
      return 1
    fi
    sleep 1
  done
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
  start) start "${2:-}" ;;
  *) echo "usage: $0 up|down|status|start <component>" >&2; exit 2 ;;
esac
