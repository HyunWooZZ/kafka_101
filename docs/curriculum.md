# Level map

> How the game is built: [Design](design.md). How quests are graded: [SLA, SLO, SLI](slo.md).
> 한국어: [레벨 맵 (한국어)](ko/curriculum.md)

Each level pairs a chapter of *Kafka: The Definitive Guide* (2nd ed.) with what production teams do today, and checks both with quests.

Quest types: 🟢 tutorial · 🔵 mission · 💀 boss fight · 🧠 quiz · 🗺️ exploration

## Act 1 · On-call rookie: Kafka fundamentals ✅ playable

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L1 First Events](levels/L1-first-events.md) | Ch. 1-2 | Topics, partitions, offsets, keys, KRaft | (none: find a player's events from the command line) |
| [L2 Event Night](levels/L2-event-night.md) | Ch. 3 | Producer buffering, acks, idempotence, delivery timeouts, batching | The partition leader crashes mid-traffic |
| [L3 The Dashboard Lies](levels/L3-the-dashboard-lies.md) | Ch. 4 | Consumer groups, per-partition parallelism, idempotent writes, commit timing, static membership, adding partitions to a keyed topic, the KIP-848 group protocol | Consumer pods crash and restart at peak |
| [L4 The Payment Topic](levels/L4-the-payment-topic.md) | Ch. 6-7 | Replication, ISR, high watermark, `min.insync.replicas`, unclean election, reassignment | Two brokers freeze, then the last in-sync one crashes, while payments flow |
| [L5 Exactly Once](levels/L5-exactly-once.md) | Ch. 8 | Transactions, consume-transform-produce, `read_committed`, zombie fencing | A processor freezes and wakes up as a zombie |

### L3-4 and L3-5: past one consumer group

Two things a developer runs into as soon as one consumer group is not enough:

- **More partitions, please** 🔵: traffic doubles and six partitions cap the group at six consumers. Adding partitions to `game.events` moves players to new partitions while older events still wait in the old ones, so a player's last-known state (online, offline, current match) is applied out of order. Scale out without breaking per-player order: make the write order-safe (apply an event only if it is newer than the stored one), or drain and cut over to a new topic. Graded on wrong player states and lag.
- **The new group protocol** 🗺️: replay the L3 crash fight with the classic protocol and with KIP-848 (`group.protocol=consumer`) and compare how long partitions stay unowned. Write down when the difference matters.

## Act 2 · Data contracts: schema evolution ✅ playable

The book covers Avro and Schema Registry briefly; this Act is where production teams most often get hurt.

Story: finance and analytics now depend on `game.events`, and JSON with no contract keeps breaking them. You become the owner of the studio's data contracts. The Act's SLA: *schema changes never stop a downstream team, and broken records never reach results.*

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L6 Signing the Contract](levels/L6-signing-the-contract.md) | Ch. 3 (serializers) | Avro, the Confluent wire format, subjects, reader and writer schemas, caching schemas by ID | The schema changes and Schema Registry goes down, mid-stream |
| [L7 Contract Breach](levels/L7-contract-breach.md) | Ch. 3 + 2026 practice | Compatibility modes and their deploy order, transitive checks, checks in CI, migrating to an incompatible schema | Another team ships seven schema changes; block exactly the harmful ones |
| [L8 Poison Pill](levels/L8-poison-pill.md) | Ch. 4 + KIP-932 | Retry topics and dead-letter topics, transient versus permanent errors, share groups | Poison records and transient failures at peak |

Levels use **Avro** (it maps to Iceberg most cleanly in Act 3); Protobuf and JSON Schema appear in L6's tutorial for comparison. Act 1 stays on JSON.

### L6 Signing the contract

- 🟢 **Read the bytes**: register a schema with `curl`, produce one event, and read its bytes: magic byte `0`, a 4-byte schema ID, then the Avro body. Encode the same event with Protobuf and JSON Schema and compare size and evolution rules.
- 🔵 **Ship Avro**: switch the game server to Avro with franz-go's `pkg/sr` serde under the TopicNameStrategy subject `game.events-value`. Graded like L2, plus `undecodable_records = 0`.
- 💀 **The contract changes mid-match**: the generator moves from schema v1 to v2 (a `platform` field with a default) while `quest` kills the Schema Registry pod. The consumer must keep up and store `platform` when present. Passes only if schemas are cached by ID and v1 records resolve against the v2 reader schema.
- 🧠 Under BACKWARD, FORWARD, and FULL, who deploys first: consumers or producers? Why do the TRANSITIVE modes exist?

### L7 Contract breach

- 💀 **The other team's release**: `quest` plays another team trying to register seven schema changes in order. The trap: the default, BACKWARD, accepts deleting `amount`, which breaks finance's consumers that have not been redeployed yet. And one chain is compatible step by step but not with v1, whose records the topic still retains. Choose the compatibility mode that accepts exactly the safe changes; graded on which registrations succeeded.
- 🔵 **Catch it before merge**: write a check that tests `schemas/*.avsc` against the registry (`/compatibility`) and exits non-zero on a breaking change. `quest` feeds it proposed schemas and grades the exit codes; a GitHub Actions example runs it in your fork.
- 🔵 **We need v3 anyway**: `amount` becomes `price { amount_micros, currency }`. Build an upcaster that moves `game.events` (v2) into `game.events.v3` exactly once, reusing L5's transactions, and write the decision (new topic or in-place, cut-over plan) as an ADR in NOTES. Graded on lost, duplicated, and wrongly converted records.

### L8 Poison pill

The generator's `poison_ratio` dial emits three kinds of poison, all recorded in the ledger: a broken magic byte, an unknown schema ID, and a valid record with an impossible value (a negative amount).

- 🟢 **One record stops a partition**: run the starter consumer and watch one partition's lag climb while the others are fine (`max_partition_stall_seconds`).
- 💀 **Keep the line moving**: `FraudCheck` now fails transiently every so often. Retry transient errors through a retry topic, and send permanent ones to a dead-letter topic with the error in headers. SLOs: no poison in results, the DLQ holds exactly the ledger's poison records (none missing, none extra), every transient failure eventually applied, and no partition stalled.
- 🗺️ **A queue instead of a log**: run the same work as a share group (KIP-932, `kgo.ShareGroup` in franz-go): twelve consumers on six partitions, per-record acknowledgement (accept, release, reject), and a delivery-count limit instead of your own retry code. Compare throughput, ordering, and poison handling side by side with your consumer group, like L3's protocol comparison. *Added later*: dead-letter topics for share groups (KIP-1191) arrive with Kafka 4.4, which needs Strimzi 1.4.
- 🧠 When must you not use a share group? (Hint: L3's player status.)

### What Act 2 adds to the lab

- **Confluent Schema Registry**, storing schemas in the `_schemas` topic, so a broker failure can also become a registry failure. Learners use only the Confluent REST API and wire format, which Apicurio and Karapace also implement.
- **Components per level**: `level.yaml` gets `needs: [schema-registry]`, and `quest` starts only what a level needs. This keeps the 16 GB Codespace within budget as Acts 3 and 4 add Connect, MinIO, and Flink.
- **Generator v1**: Avro encoding, schema versions 1 to 3, and the three kinds of poison.
- **Referee**: decodes through the registry, compares a DLQ with the ledger's poison records, and grades which schema registrations succeeded.
- **Chaos**: `kill_registry`.

## Act 3 · Into the lakehouse: Kafka to Iceberg (planned)

The book's chapter 9 (data pipelines, Kafka Connect), updated: today streaming data mostly lands in lakehouse tables.

- **L9 Topics into tables**: Iceberg's structure (metadata, manifests, snapshots), a REST catalog (Lakekeeper), the Kafka Connect Iceberg sink, hidden partitioning. Ledger and table must match, through Connect worker restarts; schema v2 becomes a new column.
- **L10 Small-file hell** (table operations): commit intervals and small files, compaction, snapshot expiry, late data in old partitions, Iceberg v3 `variant`. 🗺️ Compare Confluent Tableflow, Redpanda Iceberg Topics, and Flink.
- **L11 Follow the operational database** (CDC): Debezium, PostgreSQL logical replication, snapshots, tombstones, the outbox event router, upserts into Iceberg. 💀 A paused connector fills the source database's disk through its replication slot.

## Act 4 · Real-time dashboard: stream processing (planned)

- **L12 Time is not one thing** (book ch. 14 + Flink SQL): event time, watermarks, windows, changelog modes. Kafka Streams appears only as a comparison.
- **L13 Guard the state** (Flink operations): checkpoints and savepoints, exactly-once sinks, backpressure, parallelism versus partitions, Flink to Iceberg, temporal joins with CDC tables.
- **L14 Strange players** (real-time detection): bots and payment abuse from generator v4, detected with Flink SQL, graded by precision and recall. 🗺️ What streaming storage such as Apache Fluss tries to solve.

## Act 5 · Platform owner: operations (planned)

Book chapters 10-13.

- **L15 Make it visible** (monitoring): KIP-714 client metrics, lag in time, Prometheus and Grafana; alerts must catch five injected failures.
- **L16 Protect the neighbors** (security): SASL/SCRAM, ACLs, quotas; one team's backfill slows another until quotas isolate it.
- **L17 Scaling out** (book ch. 12, Strimzi + Cruise Control): traffic triples and the studio adds a fourth broker, which joins empty. Move load onto it with Strimzi's `KafkaRebalance` (Cruise Control) under a replication throttle, then fix leader imbalance with preferred leader election, and change broker settings dynamically without restarts. 💀 The rebalance must finish while producers keep their p99 SLO: no throttle saturates the network, too low a throttle never finishes.
- **L18 Out of disk** (administration and object storage): retention, tiered storage (KIP-405); 🗺️ local disks versus tiered versus diskless (KIP-1150) for our traffic.
- **L19 The region is gone** (mirroring): MirrorMaker 2, offset translation, failing consumers over to a DR cluster.

## Final raid: Partition Studio's real-time platform (planned)

Everything together for 30 minutes while `quest` mixes failures at random: brokers crash, schemas change, poison messages arrive, connectors and Flink task managers die. Pass with zero loss, zero duplicates, dashboard latency within the SLO, and every failure caught by an alert.
