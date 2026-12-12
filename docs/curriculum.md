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
| [L3 The Dashboard Lies](levels/L3-the-dashboard-lies.md) | Ch. 4 | Consumer groups, per-partition parallelism, idempotent writes, commit timing, static membership; *planned:* adding partitions to a keyed topic, the KIP-848 group protocol | Consumer pods crash and restart at peak |
| [L4 The Payment Topic](levels/L4-the-payment-topic.md) | Ch. 6-7 | Replication, ISR, high watermark, `min.insync.replicas`, unclean election, reassignment | Two brokers freeze, then the last in-sync one crashes, while payments flow |
| [L5 Exactly Once](levels/L5-exactly-once.md) | Ch. 8 | Transactions, consume-transform-produce, `read_committed`, zombie fencing | A processor freezes and wakes up as a zombie |

### Planned additions to L3

Two things a developer runs into as soon as one consumer group is not enough:

- **More partitions, please** 🔵: traffic doubles and six partitions cap the group at six consumers. Adding partitions to `game.events` moves players to new partitions while older events still wait in the old ones, so a player's last-known state (online, offline, current match) is applied out of order. Scale out without breaking per-player order: make the write order-safe (apply an event only if it is newer than the stored one), or drain and cut over to a new topic. Graded on wrong player states and lag.
- **The new group protocol** 🗺️: replay the L3 crash fight with the classic protocol and with KIP-848 (`group.protocol=consumer`) and compare how long partitions stay unowned. Write down when the difference matters.

## Act 2 · Data contracts: schema evolution (planned)

The book covers Avro and Schema Registry briefly; this Act is where production teams most often get hurt.

- **L6 Signing the contract** (Schema Registry): Avro, Protobuf, and JSON Schema; the Confluent wire format; subject naming; compatibility modes (BACKWARD, FORWARD, FULL, TRANSITIVE). The generator switches from schema v1 to v2 (a field added) mid-stream, and consumers must not stop.
- **L7 Contract breach** (incompatible changes and CI): the generator tries schema v3 (`amount` becomes `price { amount_micros, currency }`). Block it with compatibility rules and in CI, then migrate without downtime (new topic with dual writes, or an upcaster) and record the decision as an ADR.
- **L8 Poison pill** (errors and DLQs): retry topics and dead-letter topics; share groups (KIP-932) and their DLQs (KIP-1191) for task-style work; when not to use share groups.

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
