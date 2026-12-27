#!/usr/bin/env bash
# Creates or removes the lab cluster: k3s (via k3d) + Strimzi + Kafka.
#
#   scripts/cluster.sh up      create everything and wait until Kafka is ready
#   scripts/cluster.sh down    delete the cluster
#   scripts/cluster.sh status  show pods
#   scripts/cluster.sh start <component>
#                              start a component that only some levels need
#                              (they list it under `needs:` in level.yaml)
#   scripts/cluster.sh stop <component>
#                              stop one again and free its memory; what it
#                              stored stays, except in dr and zones, which
#                              keep their data in memory
#   scripts/cluster.sh idle [component...]
#                              print the started components that can be stopped
#                              and that the named ones do not need
set -euo pipefail

CLUSTER=kafka-quest
NS=kafka
STRIMZI_VERSION=1.4.0
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# Temporary files go here, so that a failed command leaves none behind.
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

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
  # A file, not a pipe: kubectl_apply may have to apply it more than once.
  local strimzi="$TMP/strimzi.yaml"
  curl --retry 6 --retry-all-errors -sSfL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml" \
    | sed "s/namespace: .*/namespace: ${NS}/" >"$strimzi"
  kubectl_apply -f "$strimzi" >/dev/null
  # A rollout watch can die with the API server's hiccups; check once more.
  kubectl -n "$NS" rollout status deployment/strimzi-cluster-operator --timeout=300s \
    || { wait_for_api && kubectl -n "$NS" rollout status deployment/strimzi-cluster-operator --timeout=300s; }

  kubectl_apply -f "$ROOT/k8s/kafka.yaml" -f "$ROOT/k8s/postgres.yaml"
  echo "Waiting for Kafka to become ready (first start takes a few minutes)..."
  kubectl -n "$NS" wait kafka/studio --for=condition=Ready --timeout=900s
  kubectl -n "$NS" rollout status deployment/postgres --timeout=300s
  echo "Kafka is ready. Bootstrap: localhost:30092"
  echo "PostgreSQL is ready: postgres://studio:studio@localhost:30432/studio"
}

# kubectl_apply applies manifests, retrying while the API server settles: in
# CI, right after k3d starts, it can still refuse the OpenAPI download that
# apply validates against.
kubectl_apply() {
  local attempt
  for attempt in 1 2 3; do
    kubectl -n "$NS" apply "$@" && return 0
    echo "kubectl apply failed (attempt $attempt); waiting for the API server" >&2
    wait_for_api
    sleep 5
  done
  return 1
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
    lakehouse) start_lakehouse ;;
    connect) start_connect ;;
    flink) start_flink ;;
    monitoring) start_monitoring ;;
    security) start_security ;;
    cruise-control) start_cruise_control ;;
    tiered-storage) start_tiered_storage ;;
    dr) start_dr ;;
    zones) start_zones ;;
    *) echo "unknown component '${1:-}' (known: schema-registry, lakehouse, connect, flink, monitoring, security, cruise-control, tiered-storage, dr, zones)" >&2; return 2 ;;
  esac
}

# read_lab reads what runs into LAB and TIERED, once for all the questions
# below. If the API server does not answer, the script ends here: no answer
# must not look like a lab where nothing runs.
read_lab() {
  LAB=$(kubectl -n "$NS" get deployment,statefulset,kafkaconnect,kafka -o name)
  TIERED=$(kubectl -n "$NS" get kafka studio --ignore-not-found -o jsonpath='{.spec.kafka.tieredStorage}')
}

# exists says whether read_lab found the resource, e.g. deployment/rustfs.
# kubectl adds the API group to the kind: deployment.apps/rustfs.
exists() {
  grep -qE "^${1%%/*}(\.[a-z0-9.]+)?/${1#*/}\$" <<<"$LAB"
}

# started says whether an optional component that stop knows is there.
started() {
  case "$1" in
    schema-registry) exists deployment/schema-registry ;;
    lakehouse) exists deployment/rustfs || exists deployment/lakekeeper ;;
    connect) exists kafkaconnect/lake ;;
    flink) exists deployment/flink-jobmanager || exists deployment/flink-taskmanager ;;
    monitoring) exists deployment/prometheus || exists deployment/grafana ;;
    dr) exists kafka/dr ;;
    zones) exists statefulset/zones ;;
    *) return 1 ;;
  esac
}

# lakehouse_users prints the started components that keep files in the lakehouse.
lakehouse_users() {
  local c
  for c in connect flink; do
    if started "$c"; then echo "$c"; fi
  done
  if [[ -n "$TIERED" ]]; then echo tiered-storage; fi
}

# stop removes a component's pods and waits until they are gone. Services,
# ConfigMaps, and volumes stay: they use no memory, and start finds them again.
stop() {
  local component="${1:-}"
  case "$component" in
    security | cruise-control | tiered-storage)
      echo "$component is part of the brokers' configuration and cannot be stopped by itself. For a clean cluster: make down && make up" >&2
      return 2 ;;
    schema-registry | lakehouse | connect | flink | monitoring | dr | zones) ;;
    *) echo "unknown component '$component' (known: schema-registry, lakehouse, connect, flink, monitoring, dr, zones)" >&2; return 2 ;;
  esac
  read_lab
  if ! started "$component"; then
    echo "$component is not running"
    return 0
  fi
  case "$component" in
    schema-registry) stop_pods app=schema-registry deployment/schema-registry ;;
    lakehouse)
      local users
      users=$(lakehouse_users | paste -sd ' ' -)
      if [[ -n "$users" ]]; then
        echo "the lakehouse is in use by: $users. Stop that first (tiered-storage only goes with make down)." >&2
        return 1
      fi
      stop_pods app=lakekeeper deployment/lakekeeper
      stop_pods app=rustfs deployment/rustfs
      ;;
    # The KafkaConnector resources stay: they run again after the next start.
    connect) stop_pods strimzi.io/cluster=lake,strimzi.io/kind=KafkaConnect kafkaconnect/lake ;;
    flink) stop_pods app=flink deployment/flink-jobmanager deployment/flink-taskmanager ;;
    monitoring)
      kubectl -n "$NS" patch kafka studio --type=merge -p '{"spec":{"extraMetrics":null}}' >/dev/null
      stop_pods 'app in (prometheus, grafana)' deployment/prometheus deployment/grafana
      # Strimzi removes Extra Metrics itself.
      wait_gone deployment/studio-extra-metrics
      ;;
    dr)
      # Every MirrorMaker 2 of the lab copies to or from this cluster.
      kubectl -n "$NS" delete kafkamirrormaker2 --all --wait --timeout=180s >/dev/null
      stop_pods strimzi.io/cluster=dr kafka/dr kafkanodepool/node
      ;;
    zones) stop_pods app=zones statefulset/zones ;;
  esac
  echo "$component is stopped"
}

# stop_pods deletes the named resources, then waits until no pod with the
# label selector is left.
stop_pods() {
  local selector="$1"
  shift
  kubectl -n "$NS" delete "$@" --ignore-not-found --wait --timeout=180s >/dev/null
  wait_gone pods -l "$selector"
}

# wait_gone waits up to three minutes until `kubectl get` with the given
# arguments finds nothing.
wait_gone() {
  local deadline=$((SECONDS + 180)) left
  # A lookup that fails is no answer: ask again.
  until left=$(kubectl -n "$NS" get "$@" --ignore-not-found -o name) && [[ -z "$left" ]]; do
    if (( SECONDS > deadline )); then
      echo "still there after three minutes: $*. Try: make status" >&2
      return 1
    fi
    sleep 2
  done
}

# idle prints the started components that neither the named ones nor another
# started component needs, one per line, in an order stop accepts.
idle() {
  local needed=" $* " c
  read_lab
  for c in connect flink monitoring dr zones schema-registry; do
    if [[ "$needed" != *" $c "* ]] && started "$c"; then echo "$c"; fi
  done
  # Connect, Flink, and tiered storage keep their files in the lakehouse.
  if [[ "$needed" != *" lakehouse "* && "$needed" != *" flink "* && "$needed" != *" connect "* \
    && "$needed" != *" tiered-storage "* && -z "$TIERED" ]] && started lakehouse; then
    echo lakehouse
  fi
}

# Lab-only keys of RustFS (k8s/rustfs.yaml).
S3_KEY=quest
S3_SECRET=questquest

# start_lakehouse starts RustFS and Lakekeeper, then makes sure the bucket
# "lake", Lakekeeper's bootstrap, and the warehouse "lake" exist.
start_lakehouse() {
  kubectl -n "$NS" apply -f "$ROOT/k8s/rustfs.yaml" >/dev/null
  kubectl -n "$NS" rollout status deployment/rustfs --timeout=300s
  wait_for_url http://localhost:30900/health
  # PUT creates the bucket; RustFS answers 409 if it is already there.
  local code
  code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT \
    --aws-sigv4 "aws:amz:us-east-1:s3" --user "$S3_KEY:$S3_SECRET" http://localhost:30900/lake)
  [[ "$code" == 200 || "$code" == 409 ]] || { echo "creating bucket lake: HTTP $code" >&2; return 1; }
  echo "RustFS is ready: http://localhost:30900 (console http://localhost:30901, $S3_KEY / $S3_SECRET)"

  kubectl -n "$NS" apply -f "$ROOT/k8s/lakekeeper.yaml" >/dev/null
  kubectl -n "$NS" rollout status deployment/lakekeeper --timeout=300s
  wait_for_url http://localhost:30181/health
  local api=http://localhost:30181/management/v1
  local info
  info=$(curl -sSf "$api/info")
  if [[ "$info" != *'"bootstrapped":true'* ]]; then
    curl -sSf -X POST "$api/bootstrap" -H 'content-type: application/json' \
      -d '{"accept-terms-of-use": true}' >/dev/null
  fi
  # Lakekeeper hands this endpoint to every client with each table, so it
  # must work in pods and on this machine alike: the node's IP (k3d shares
  # this machine's network) and RustFS's NodePort. The IP can change when a
  # Codespace restarts, so it is set again on every start.
  local node_ip profile
  node_ip=$(kubectl get node -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
  profile='{
      "storage-profile": {"type": "s3", "bucket": "lake", "region": "us-east-1",
        "endpoint": "http://'"$node_ip"':30900", "path-style-access": true,
        "flavor": "s3-compat", "sts-enabled": false},
      "storage-credential": {"type": "s3", "credential-type": "access-key",
        "aws-access-key-id": "'"$S3_KEY"'", "aws-secret-access-key": "'"$S3_SECRET"'"}}'
  local id
  # Each warehouse is listed as {"id":"...","warehouse-id":"...","name":"..."}.
  id=$(curl -sSf "$api/warehouse" | grep -o '"id":"[^"]*","warehouse-id":"[^"]*","name":"lake"' | cut -d'"' -f4 || true)
  if [[ -z "$id" ]]; then
    curl -sSf -X POST "$api/warehouse" -H 'content-type: application/json' \
      -d "{\"warehouse-name\": \"lake\", ${profile#\{}" >/dev/null
  else
    curl -sSf -X POST "$api/warehouse/$id/storage" -H 'content-type: application/json' -d "$profile" >/dev/null
  fi
  echo "Lakekeeper is ready: http://localhost:30181/catalog (warehouse lake, UI http://localhost:30181/ui)"
}

# start_connect builds the Connect image (k8s/connect), loads it into k3d,
# and starts the KafkaConnect cluster "lake".
start_connect() {
  local image
  image=$(lab_image connect 300)
  sed "s|IMAGE|$image|" "$ROOT/k8s/connect.yaml" | kubectl -n "$NS" apply -f - >/dev/null
  echo "Waiting for Kafka Connect..."
  kubectl -n "$NS" wait kafkaconnect/lake --for=condition=Ready --timeout=600s
  wait_for_url http://localhost:30083/connector-plugins
  echo "Kafka Connect is ready: http://localhost:30083"
}

# lab_image builds the image k8s/<name>/ describes, loads it into k3d, and
# prints its name. The tag is a hash of the build files, so an edited
# Dockerfile gets a new image and an unchanged one is neither rebuilt nor
# loaded again. mb is the first build's download, for the message.
lab_image() {
  local tag image
  tag=$(image_tag "$1")
  image="kafka-quest/$1:$tag"
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    echo "Building $image (the first build downloads about $2 MB)..." >&2
    docker build -q -t "$image" "$ROOT/k8s/$1" >/dev/null
  fi
  prune_images "$1" "$tag"
  if ! docker exec "k3d-$CLUSTER-server-0" crictl inspecti "docker.io/$image" >/dev/null 2>&1; then
    k3d image import "$image" -c "$CLUSTER" >&2
  fi
  echo "$image"
}

# image_tag prints the tag of the image that k8s/<name>/ describes now.
image_tag() {
  cat "$ROOT/k8s/$1"/* | sha256sum | cut -c1-12
}

# prune_images removes the images of k8s/<name>/ that an older version of its
# files built. k3d has a copy of its own, so running pods do not need them.
prune_images() {
  local old
  docker image ls --format '{{.Repository}}:{{.Tag}}' --filter "reference=kafka-quest/$1" | while read -r old; do
    [[ "$old" == "kafka-quest/$1:$2" ]] || docker image rm "$old" >/dev/null || true
  done
}

# start_flink builds the Flink image (k8s/flink), loads it into k3d, and
# starts the session cluster with its SQL Gateway. Checkpoints go to
# RustFS, so the lakehouse starts first.
start_flink() {
  local image
  start_lakehouse
  image=$(lab_image flink 900)
  sed "s|IMAGE|$image|" "$ROOT/k8s/flink.yaml" | kubectl -n "$NS" apply -f - >/dev/null
  kubectl -n "$NS" rollout status deployment/flink-jobmanager --timeout=300s
  kubectl -n "$NS" rollout status deployment/flink-taskmanager --timeout=300s
  wait_for_url http://localhost:30881/config
  wait_for_url http://localhost:30883/v3/info
  echo "Flink is ready: http://localhost:30881 (SQL Gateway http://localhost:30883, SQL client: make flink-sql)"
}

# start_monitoring adds Strimzi's Extra Metrics to the cluster (its own
# Deployment; the brokers do not restart) and starts Prometheus and Grafana.
start_monitoring() {
  # Extra Metrics replaced the Kafka Exporter in Strimzi 1.4, with the same
  # metric names (a lab from before has the exporter: null removes it). It
  # collects every 30 s by default, too slow to page within a minute, and
  # waits up to 60 s for a broker that does not answer. Meanwhile it serves
  # the last numbers: with 5 s for both, a frozen broker made the offsets
  # stand still long enough to look like stopped producers (L20-4).
  kubectl -n "$NS" patch kafka studio --type=merge -p '{"spec":{"kafkaExporter":null,"extraMetrics":{
    "topicRegex":".*","groupRegex":".*","collectionIntervalMs":2000,"prometheusEndpoint":{},
    "config":{"request.timeout.ms":2000,"default.api.timeout.ms":2000},
    "jvmOptions":{"-Xms":"64m","-Xmx":"128m"},
    "resources":{"requests":{"memory":"128Mi","cpu":"50m"},"limits":{"memory":"320Mi"}}}}}' >/dev/null
  kubectl -n "$NS" apply -f "$ROOT/k8s/monitoring.yaml" >/dev/null
  local deadline=$((SECONDS + 300))
  until kubectl -n "$NS" get deployment studio-extra-metrics >/dev/null 2>&1; do
    (( SECONDS < deadline )) || { echo "Strimzi did not create Extra Metrics" >&2; return 1; }
    sleep 2
  done
  kubectl -n "$NS" rollout status deployment/studio-extra-metrics --timeout=300s
  kubectl -n "$NS" rollout status deployment/prometheus --timeout=300s
  kubectl -n "$NS" rollout status deployment/grafana --timeout=300s
  wait_for_url http://localhost:30990/-/ready
  wait_for_url http://localhost:30300/api/health
  echo "Monitoring is ready: Prometheus http://localhost:30990, Grafana http://localhost:30300"
}

# start_security turns on SASL/SCRAM and ACLs (Act 5): SCRAM listeners on
# NodePorts 30096-30099 and inside the cluster on port 9095, the simple
# authorizer, and Strimzi's User Operator
# for KafkaUser resources. The plain listeners stay open to ANONYMOUS as a
# super user, so the rest of the lab keeps working. The brokers restart
# once, the first time.
start_security() {
  if [[ "$(kubectl -n "$NS" get kafka studio -o jsonpath='{.spec.kafka.authorization.type}')" != simple ]]; then
    kubectl -n "$NS" patch kafka studio --type=json -p "$(cat "$ROOT/k8s/security-patch.json")" >/dev/null
    echo "Restarting the brokers with SCRAM and ACLs (a few minutes)..."
  fi
  local gen
  gen=$(kubectl -n "$NS" get kafka studio -o jsonpath='{.metadata.generation}')
  kubectl -n "$NS" wait kafka/studio --for=jsonpath='{.status.observedGeneration}'="$gen" --timeout=900s
  kubectl -n "$NS" wait kafka/studio --for=condition=Ready --timeout=900s
  local deadline=$((SECONDS + 300))
  until kubectl -n "$NS" get deployment studio-entity-operator >/dev/null 2>&1; do
    (( SECONDS < deadline )) || { echo "Strimzi did not create the User Operator" >&2; return 1; }
    sleep 2
  done
  kubectl -n "$NS" rollout status deployment/studio-entity-operator --timeout=300s
  echo "Security is ready: SCRAM bootstrap localhost:30096 (KafkaUser resources, label strimzi.io/cluster: studio)"
}

# start_cruise_control adds Cruise Control to the cluster (Act 5), sampling
# load every 15 s into 30 s windows so that proposals come within a minute or
# so. A window must be longer than the 20 s that can pass between two samples'
# timestamps (15 s sampling of 10 s reports): with 15 s windows, a third of all
# start times left every other window empty, and no proposal ever came.
# Cruise Control rejects a sampling interval shorter than its own metadata
# refresh or the brokers' metrics reporter interval, so the patch lowers
# both (10 s). It also gets broker 4
# ready to join: a node ID for the broker pool and an external NodePort
# (30089). Brokers restart once, the first time, for its metrics reporter.
start_cruise_control() {
  if [[ -z "$(kubectl -n "$NS" get kafka studio -o jsonpath='{.spec.cruiseControl}')" ]]; then
    kubectl -n "$NS" annotate kafkanodepool broker strimzi.io/next-node-ids="[0-2,4]" --overwrite >/dev/null
    kubectl -n "$NS" patch kafka studio --type=json -p "$(cat "$ROOT/k8s/cruise-control-patch.json")" >/dev/null
    echo "Restarting the brokers for Cruise Control's metrics reporter (a few minutes)..."
  fi
  local gen
  gen=$(kubectl -n "$NS" get kafka studio -o jsonpath='{.metadata.generation}')
  kubectl -n "$NS" wait kafka/studio --for=jsonpath='{.status.observedGeneration}'="$gen" --timeout=900s
  kubectl -n "$NS" wait kafka/studio --for=condition=Ready --timeout=900s
  local deadline=$((SECONDS + 300))
  until kubectl -n "$NS" get deployment studio-cruise-control >/dev/null 2>&1; do
    (( SECONDS < deadline )) || { echo "Strimzi did not create Cruise Control" >&2; return 1; }
    sleep 2
  done
  kubectl -n "$NS" rollout status deployment/studio-cruise-control --timeout=300s
  echo "Cruise Control is ready (KafkaRebalance resources; broker 4 joins on localhost:30089)"
}

# start_tiered_storage gives the brokers tiered storage (KIP-405, Act 5):
# an image with Aiven's S3 remote storage manager (k8s/kafka-tiered), the
# bucket "tiered" in RustFS, and log cleanup checks every 10 s so that the
# lab sees segments leave within a minute. Brokers restart once.
start_tiered_storage() {
  start_lakehouse
  local code
  code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT \
    --aws-sigv4 "aws:amz:us-east-1:s3" --user "$S3_KEY:$S3_SECRET" http://localhost:30900/tiered)
  [[ "$code" == 200 || "$code" == 409 ]] || { echo "creating bucket tiered: HTTP $code" >&2; return 1; }
  local image
  image=$(lab_image kafka-tiered 150)
  # JSON Patch "add" replaces a member that exists, so this is safe to repeat.
  kubectl -n "$NS" patch kafka studio --type=json -p '[
    {"op": "add", "path": "/spec/kafka/image", "value": "'"$image"'"},
    {"op": "add", "path": "/spec/kafka/tieredStorage", "value": {
      "type": "custom",
      "remoteStorageManager": {
        "className": "io.aiven.kafka.tieredstorage.RemoteStorageManager",
        "classPath": "/opt/kafka/plugins/tiered-storage/*",
        "config": {
          "storage.backend.class": "io.aiven.kafka.tieredstorage.storage.s3.S3Storage",
          "storage.s3.endpoint.url": "http://rustfs:9000",
          "storage.s3.bucket.name": "tiered",
          "storage.s3.region": "us-east-1",
          "storage.s3.path.style.access.enabled": "true",
          "storage.aws.access.key.id": "'"$S3_KEY"'",
          "storage.aws.secret.access.key": "'"$S3_SECRET"'",
          "chunk.size": "4194304"
        }
      }
    }},
    {"op": "add", "path": "/spec/kafka/config/log.retention.check.interval.ms", "value": 10000},
    {"op": "add", "path": "/spec/kafka/config/remote.log.manager.task.interval.ms", "value": 5000}
  ]' >/dev/null
  local gen
  gen=$(kubectl -n "$NS" get kafka studio -o jsonpath='{.metadata.generation}')
  echo "Waiting for the brokers to run with tiered storage (a few minutes the first time)..."
  kubectl -n "$NS" wait kafka/studio --for=jsonpath='{.status.observedGeneration}'="$gen" --timeout=900s
  kubectl -n "$NS" wait kafka/studio --for=condition=Ready --timeout=900s
  echo "Tiered storage is ready: closed segments of topics with remote.storage.enable=true go to RustFS bucket tiered"
}

# start_dr starts the disaster recovery cluster "dr" (Act 5, L19), reached
# on localhost:30192. MirrorMaker 2 is the learner's to deploy.
start_dr() {
  kubectl_apply -f "$ROOT/k8s/dr.yaml" >/dev/null
  local deadline=$((SECONDS + 300))
  until [[ -n "$(kubectl -n "$NS" get kafka dr -o jsonpath='{.status.conditions}' 2>/dev/null)" ]]; do
    (( SECONDS < deadline )) || { echo "Strimzi did not pick up the dr cluster" >&2; return 1; }
    sleep 2
  done
  kubectl -n "$NS" wait kafka/dr --for=condition=Ready --timeout=600s
  echo "The DR cluster is ready: localhost:30192 (in the cluster, dr-kafka-bootstrap:9092)"
}

# start_zones starts the three-zone cluster (Act 1, L4), reached on
# localhost:30292, with the learner's zones/broker.properties added to every
# node. The nodes keep their data in memory, so a changed file restarts all
# three at once with an empty cluster.
start_zones() {
  local conf="$ROOT/levels/L4-the-payment-topic/zones/broker.properties" hash running
  kubectl -n "$NS" create configmap zones-config --from-file=broker.properties="$conf" \
    --dry-run=client -o yaml | kubectl_apply -f - >/dev/null
  hash=$(sha256sum "$conf" | cut -c1-16)
  local manifest="$TMP/zones.yaml"
  sed "s/@CONFIG_HASH@/$hash/" "$ROOT/k8s/zones.yaml" >"$manifest"
  kubectl_apply -f "$manifest" >/dev/null
  running=$(kubectl -n "$NS" get pods -l app=zones -o jsonpath='{range .items[*]}{.metadata.annotations.config-hash}{"\n"}{end}' 2>/dev/null)
  if [ -n "$running" ] && grep -qv "^$hash\$" <<<"$running"; then
    echo "zones/broker.properties changed: restarting the three zone nodes"
    kubectl -n "$NS" delete pods -l app=zones --wait >/dev/null
  fi
  local deadline=$((SECONDS + 60))
  until [[ -n "$(kubectl -n "$NS" get pods -l app=zones -o name 2>/dev/null)" ]]; do
    (( SECONDS < deadline )) || { echo "the zones pods did not appear" >&2; return 1; }
    sleep 2
  done
  if ! kubectl -n "$NS" wait pods -l app=zones --for=condition=Ready --timeout=300s; then
    echo "A zone node is not ready. Its log (a bad line in zones/broker.properties stops the broker):" >&2
    kubectl -n "$NS" logs zones-0 --tail=30 >&2 || true
    return 1
  fi
  echo "The three-zone cluster is ready: localhost:30292 (nodes 0, 1, 2 in zone-a, zone-b, zone-c)"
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
  # Keep the current images, which would be downloaded and built again.
  local name
  for name in connect flink kafka-tiered; do
    prune_images "$name" "$(image_tag "$name")"
  done
}

status() {
  kubectl -n "$NS" get kafka,kafkanodepool,kafkaconnect,kafkaconnector,deployment,pods -o wide
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  status) status ;;
  start) start "${2:-}" ;;
  stop) stop "${2:-}" ;;
  idle) shift; idle "$@" ;;
  *) echo "usage: $0 up|down|status|start <component>|stop <component>|idle [component...]" >&2; exit 2 ;;
esac
