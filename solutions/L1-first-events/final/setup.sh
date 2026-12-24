# Runs the commands from docs/levels/L1-first-events.md exactly as a learner would.
P="kubectl -n kafka exec -i studio-broker-0 --"
$P bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic lobby.chat --partitions 3 --replication-factor 3
$P bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic lobby.chat
for i in $(seq 1 12); do echo "room-$((i % 3)):message $i"; done \
  | $P bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
      --topic lobby.chat --reader-property parse.key=true --reader-property key.separator=:
$P bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic lobby.chat --from-beginning --timeout-ms 5000 \
  --formatter-property print.partition=true --formatter-property print.key=true
