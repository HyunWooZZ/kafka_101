source "$(dirname "$0")/../reassign.sh"
P="kubectl -n kafka exec -i studio-dual-role-0 --"
$P bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics \
  --entity-name payments --add-config min.insync.replicas=2,unclean.leader.election.enable=false
$P bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name payments

# The L4-1 tutorial commands, against payments, to keep the guide working.
$P bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
$P bash -c 'ls -l /var/lib/kafka/data-0/kafka-log*/payments-0/'
$P bash -c 'bin/kafka-dump-log.sh --print-data-log --files /var/lib/kafka/data-0/kafka-log*/payments-0/00000000000000000000.log | head -5'
