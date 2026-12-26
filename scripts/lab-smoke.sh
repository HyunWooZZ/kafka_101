#!/usr/bin/env bash
# Smoke-tests Act 3's lab end to end on a running cluster (`make up`):
# 1000 JSON events go through Kafka Connect's Iceberg sink into a table in
# Lakekeeper and RustFS, and DuckDB must count all of them; then quest's
# connector chaos (pause, resume) must reach the worker.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NS=kafka
N=1000
cd "$ROOT"

catalog=http://localhost:30181/catalog/v1
prefix=

# cleanup removes what this test creates, also when it fails.
cleanup() {
  local status=$?
  if (( status != 0 )); then
    kubectl -n "$NS" get kafkaconnector smoke-sink -o yaml >&2 || true
  fi
  echo "Removing the smoke test's connector, topic, and table"
  kubectl -n "$NS" delete kafkaconnector smoke-sink --ignore-not-found --wait --timeout=120s || true
  kubectl -n "$NS" exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --delete --if-exists --topic smoke.events || true
  if [[ -n "$prefix" ]]; then
    curl -sS -o /dev/null -X DELETE "$catalog/$prefix/namespaces/smoke/tables/events?purgeRequested=true" || true
    curl -sS -o /dev/null -X DELETE "$catalog/$prefix/namespaces/smoke" || true
  fi
}
trap cleanup EXIT

scripts/cluster.sh start lakehouse
scripts/cluster.sh start connect

prefix=$(curl -sSf "$catalog/config?warehouse=lake" | jq -r .defaults.prefix)
curl -sS -o /dev/null -X POST "$catalog/$prefix/namespaces" \
  -H 'content-type: application/json' -d '{"namespace": ["smoke"]}'

kubectl -n "$NS" exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic smoke.events --partitions 3 --replication-factor 3
for i in $(seq 1 "$N"); do
  echo "p$((i % 50))|{\"event_id\":\"e$i\",\"player_id\":\"p$((i % 50))\",\"amount\":$i}"
done | kubectl -n "$NS" exec -i studio-broker-0 -- bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic smoke.events \
  --reader-property parse.key=true --reader-property key.separator='|'

kubectl -n "$NS" apply -f - <<'YAML'
apiVersion: kafka.strimzi.io/v1
kind: KafkaConnector
metadata:
  name: smoke-sink
  labels:
    strimzi.io/cluster: lake
spec:
  class: org.apache.iceberg.connect.IcebergSinkConnector
  tasksMax: 1
  config:
    topics: smoke.events
    key.converter: org.apache.kafka.connect.storage.StringConverter
    value.converter: org.apache.kafka.connect.json.JsonConverter
    value.converter.schemas.enable: false
    iceberg.tables: smoke.events
    iceberg.tables.auto-create-enabled: true
    iceberg.catalog.type: rest
    iceberg.catalog.uri: http://lakekeeper:8181/catalog
    iceberg.catalog.warehouse: lake
    iceberg.control.commit.interval-ms: 10000
    # The sink polls its control topic with poll(0); a classic-protocol
    # consumer never finishes joining its group that way, and every commit
    # comes out empty. KIP-848 consumers rebalance in the background.
    iceberg.kafka.group.protocol: consumer
YAML

echo "Waiting for $N rows in lake.smoke.events..."
deadline=$((SECONDS + 300))
while :; do
  out=$(bin/duckdb -init scripts/lake.sql -noheader -csv -c "SELECT count(*) FROM lake.smoke.events" 2>&1 || true)
  rows=$(tail -1 <<<"$out")
  [[ "$rows" == "$N" ]] && break
  if (( SECONDS > deadline )); then
    echo "lake.smoke.events does not have $N rows after 5 minutes; DuckDB said:" >&2
    tail -5 <<<"$out" >&2
    kubectl -n "$NS" get kafkaconnector smoke-sink -o jsonpath='{.status.conditions}' >&2 || true
    exit 1
  fi
  sleep 5
done
echo "✅ DuckDB counts $N rows in lake.smoke.events"

# connector_state prints what the worker reports for smoke-sink.
connector_state() {
  curl -sS http://localhost:30083/connectors/smoke-sink/status | jq -r .connector.state
}
for want in paused:PAUSED running:RUNNING; do
  kubectl -n "$NS" patch kafkaconnector smoke-sink --type=merge -p "{\"spec\":{\"state\":\"${want%%:*}\"}}"
  deadline=$((SECONDS + 120))
  until [[ "$(connector_state)" == "${want##*:}" ]]; do
    (( SECONDS < deadline )) || { echo "smoke-sink is $(connector_state), want ${want##*:}" >&2; exit 1; }
    sleep 2
  done
  echo "✅ smoke-sink is ${want##*:}"
done
