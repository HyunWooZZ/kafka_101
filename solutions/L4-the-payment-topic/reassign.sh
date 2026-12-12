# Raises payments to replication factor 3 and waits until the reassignment completes.
P="kubectl -n kafka exec -i studio-dual-role-0 --"
$P bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic payments
$P bash -c 'cat > /tmp/plan.json' <<'JSON'
{"version": 1, "partitions": [
  {"topic": "payments", "partition": 0, "replicas": [0, 1, 2]},
  {"topic": "payments", "partition": 1, "replicas": [1, 2, 0]},
  {"topic": "payments", "partition": 2, "replicas": [2, 0, 1]}
]}
JSON
$P bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --reassignment-json-file /tmp/plan.json --execute
for _ in $(seq 1 60); do
  out=$($P bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
    --reassignment-json-file /tmp/plan.json --verify)
  echo "$out"
  grep -q "in progress" <<<"$out" || break
  sleep 2
done
