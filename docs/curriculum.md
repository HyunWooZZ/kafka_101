# Level map

> How the game is built: [Design](design.md). How quests are graded: [SLA, SLO, SLI](slo.md).
> 한국어: [레벨 맵 (한국어)](ko/curriculum.md)

Each level pairs a chapter of *Kafka: The Definitive Guide* (2nd ed.) with what production teams do today, and checks both with quests.

Quest types: 🟢 tutorial · 🔵 mission · 💀 boss fight · 🧠 quiz · 🗺️ exploration

## Act 1 · On-call rookie: Kafka fundamentals ✅ playable

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L1 First Events](levels/L1-first-events.md) | Ch. 1-2 | Topics, partitions, offsets, keys, KRaft | (none: find a player's events from the command line) |
| [L2 Event Night](levels/L2-event-night.md) | Ch. 3 | Producer buffering, acks, idempotence, delivery timeouts, batching, choosing a key | The partition leader crashes mid-traffic |
| [L3 The Dashboard Lies](levels/L3-the-dashboard-lies.md) | Ch. 4 | Consumer groups, per-partition parallelism, idempotent writes, commit timing, static membership, adding partitions to a keyed topic, the KIP-848 group protocol, poll intervals and rebalance storms | Consumer pods crash and restart at peak |
| [L4 The Payment Topic](levels/L4-the-payment-topic.md) | Ch. 6-7 | Replication, ISR, high watermark, `min.insync.replicas`, unclean election, reassignment, zones and follower fetching | Two brokers freeze, then the last in-sync one crashes, while payments flow |
| [L5 Exactly Once](levels/L5-exactly-once.md) | Ch. 8 | Transactions, consume-transform-produce, `read_committed`, zombie fencing | A processor freezes and wakes up as a zombie |

### L2-5: one busy key

- **The busiest partition** 🔵: three players make 80% of the events, so with the player ID as the key one partition stays hot whatever operations adds. Choose the smallest key that keeps a match together. Graded on the busiest partition's share and on matches whose events are split or out of order.

### L3-4 and L3-5: past one consumer group

Two things a developer runs into as soon as one consumer group is not enough:

- **More partitions, please** 🔵: traffic doubles and six partitions cap the group at six consumers. Adding partitions to `game.events` moves players to new partitions while older events still wait in the old ones, so a player's last-known state (online, offline, current match) is applied out of order. Scale out without breaking per-player order: make the write order-safe (apply an event only if it is newer than the stored one), or drain and cut over to a new topic. Graded on wrong player states and lag.
- **The new group protocol** 🗺️: replay the L3 crash fight with the classic protocol and with KIP-848 (`group.protocol=consumer`) and compare how long partitions stay unowned. Write down when the difference matters.

### L3-7: a service gets slow

- **The report that never finishes** 🔵: each record now costs 20 ms, a poll returns 500, and `max.poll.interval.ms` is 6 s, so every member is thrown out before it commits. One instance's call never returns, so raising the interval is not enough. Graded on exact counts and on finishing in time.

### L4-5 and L4-6: three zones

A second, small cluster runs one Kafka node in each of three availability zones (`k8s/zones.yaml`, Apache Kafka's image, because Strimzi takes racks from Kubernetes nodes and the lab has one).

- **Read in your own zone** 🔵: the live-ops dashboard in zone-a reads from leaders, two thirds of them in other zones, and cross-zone traffic is billed. Set `broker.rack` and the rack-aware replica selector on the brokers and `client.rack` on the consumer (follower fetching, KIP-392). `quest` runs the consumer and counts which broker served each byte. Graded on the cross-zone share of reads (≤ 10%) and lost events.
- **Zones, racks, and the bill** 🗺️: rack-aware replica placement when brokers outnumber zones, a KRaft quorum across three zones versus two, and the cross-zone traffic follower fetching does not remove.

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
- 🔵 **Ship Avro**: switch the shipper to Avro with Confluent's `KafkaAvroSerializer` under the TopicNameStrategy subject `game.events-value`. Graded like L2, plus `undecodable_records = 0`.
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
- 🗺️ **A queue instead of a log**: run the same work as a share group (KIP-932, `KafkaShareConsumer`): twelve consumers on six partitions, per-record acknowledgement (accept, release, reject), and a delivery-count limit instead of your own retry code. Compare throughput, ordering, and poison handling side by side with your consumer group, like L3's protocol comparison.
- 🧠 When must you not use a share group? (Hint: L3's player status.)
- 🔵 **Let the broker keep the dead letters** (L8-5): the broker writes a share group's dead letters itself (KIP-1191). Set up the group, the topic, and the name so that every poison record arrives as it was.

### What Act 2 adds to the lab

- **Confluent Schema Registry**, storing schemas in the `_schemas` topic, so a broker failure can also become a registry failure. Learners use only the Confluent REST API and wire format, which Apicurio and Karapace also implement.
- **Components per level**: `level.yaml` gets `needs: [schema-registry]`, and `quest` starts only what a level needs. This keeps the 16 GB Codespace within budget as Acts 3 and 4 add Connect, RustFS, and Flink.
- **Generator v1**: Avro encoding, schema versions 1 to 3, and the three kinds of poison.
- **Referee**: decodes through the registry, compares a DLQ with the ledger's poison records, and grades which schema registrations succeeded.
- **Chaos**: `kill_registry`.

## Act 3 · Into the lakehouse: Kafka to Iceberg ✅ playable

The book's chapter 9 (data pipelines, Kafka Connect), updated: today streaming data mostly lands in lakehouse tables.

Story: analytics no longer wants to read topics; they want tables. You own the studio's ingestion into Iceberg. The Act's SLA: *every event in the topic shows up in the table exactly once within 5 minutes, and no change in the operational database is missed.*

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| L9 Topics into tables | Ch. 9 | Iceberg's structure (metadata, manifests, snapshots), a REST catalog, the Kafka Connect Iceberg sink and its exactly-once commits, hidden partitioning, schema evolution into a new column | The Connect worker crashes mid-commit while the schema changes |
| L10 Small-file hell | 2026 practice | Commit interval versus file count, compaction (your own Java job and Spark), snapshot expiry, late data in old partitions | Thousands of small files and late events break the query SLO; fix it without losing a row |
| L11 Follow the database | Ch. 9 + Debezium | Logical replication, snapshots, tombstones, the outbox pattern, a changelog table versus upserts into Iceberg | A paused connector's replication slot fills the database's disk |

Act 3's levels are mostly configuration (connectors, tables, catalogs) plus two Java programs: a table-maintenance job (L10) and an outbox writer (L11). `quest` grades tables by reading them through the catalog and comparing them with the ledger.

### L9 Topics into tables

- 🟢 **Read the metadata**: create a table with DuckDB through the REST catalog, insert a few rows twice, and follow the chain in RustFS's console: `metadata.json` → manifest list → manifests → Parquet files. Predict what a third insert adds.
- 🔵 **Topics into tables**: write the `KafkaConnector` for the Iceberg sink: `game.events` (Avro, schema v2) into `studio.game_events`, partitioned by `day(event_time)` (hidden partitioning). Graded on lost and duplicated rows against the ledger, and on freshness (newest row age) under the 5-minute SLA.
- 💀 **The worker dies mid-commit**: `quest` kills the Connect pod while the sink is committing, and the game servers move to schema v3 (`price` replaces `amount`, from L7). The table must keep every event exactly once and grow a new column instead of failing. Passes only with the sink's exactly-once commit protocol (offsets stored with the Iceberg commit) and schema evolution turned on.
- 🧠 Why can a sink commit offsets and data atomically when the destination is not Kafka? What does Iceberg's optimistic concurrency do when two writers commit at once?

### L10 Small-file hell

- 🟢 **Count the files**: run the sink with a 10-second and a 5-minute commit interval, then count data files, manifests, and snapshots with DuckDB's metadata functions. Plot freshness against files per hour.
- 🔵 **Write the maintenance job (Java)**: with Iceberg's Java core API, expire old snapshots, rewrite manifests, and compact one partition's small files (read them, write one file, commit with `newRewrite`) while the sink keeps committing. Conflicts with the sink's commits must be retried, never lost. Graded on files per partition, row count against the ledger, and snapshots kept.
- 🗺️ **The same with Spark**: run `CALL system.rewrite_data_files` from a one-off Spark job and compare it with your job: time, memory, how it splits work, how it handles conflicts. Write down when a team needs Spark (or a managed service) for this.
- 💀 **Late data at peak**: late events land in old partitions (the generator's late dial), the commit interval is short, and analysts' fixed query must answer within its SLO. Keep freshness and the query SLO together, with no lost rows.
- 🧠 Copy-on-write versus merge-on-read deletes; what does Iceberg v3's deletion vector change?

### L11 Follow the database

- 🟢 **Snapshot, then stream**: start Debezium on the lab's `studio` database, watch the initial snapshot and then live changes, including deletes and their tombstones.
- 🔵 **The changelog table**: land every change in an append-only Iceberg table and query "latest row per key" with a DuckDB view. Graded on the view matching the source table.
- ➡️ **Upserts** moved to Act 4 (L13): the Apache Iceberg sink has no upsert mode yet (checked with 1.12), and Flink writes Iceberg upserts natively.
- 🔵 **The outbox (Java)**: write the purchase service that saves an order and its event in one database transaction, and route the event with Debezium's outbox event router. Graded like L5: every purchase exactly once in `game.purchases`, nothing for rolled-back orders.
- 💀 **The slot that ate the disk**: the connector is paused during a write burst, the replication slot keeps WAL, and the database's small volume fills. Detect it (slot lag), recover without losing changes, and decide on `max_slot_wal_keep_size` versus heartbeats.
- 🧠 Why not just poll the table with `updated_at`? What do you lose?
- 🔵 **Nobody needs the phone number** (L11-6): the accounts table holds email addresses and phone numbers, and the inherited pipeline hides them only in the sink. Mask at the source: drop what nobody needs, pseudonymize the email with a salted hash so that people can still be counted. Graded by searching every record and row for the real values, and on pseudonyms that are consistent and not guessable.
- 💀 **The column nobody announced** (L11-7): the backend adds a column with real names mid-run. A list of columns to hide leaks it; a list of columns to publish does not.

### What Act 3 adds to the lab

- **Kafka Connect**: one Strimzi `KafkaConnect` worker. Its image adds the Iceberg sink (`iceberg-kafka-connect` from Maven Central) and Debezium; it is built with a Dockerfile and loaded with `k3d image import`, so the lab needs no registry.
- **RustFS** as S3-compatible object storage (MinIO's community edition is no longer maintained), **Lakekeeper** as the Iceberg REST catalog (its database lives in the lab's PostgreSQL), **DuckDB** for learners' queries, and a **Spark** image that runs only for L10's comparison.
- **Referee**: reads Iceberg tables through the catalog (iceberg-go) and compares them with the ledger or the source database.
- **Chaos**: `kill_connect`, `pause_connector`, and a database volume that can fill.

## Act 4 · Real-time dashboard: stream processing ✅ playable

- **L12 Time is not one thing** (book ch. 14 + Flink SQL): event time, watermarks, windows, changelog modes. 🔵 Event-time windows with late events; 🗺️ the same in Kafka Streams; 💀 events 30 s late, solved with an updating aggregate into `upsert-kafka`. The lab adds a Flink session cluster with the SQL Gateway.
- **L13 Guard the state** (Flink operations): checkpoints and savepoints, exactly-once sinks, backpressure, parallelism versus partitions, Flink to Iceberg upserts. 🔵 Nothing commits without checkpoints and a primary key; 🗺️ parallelism and backpressure; 💀 two TaskManager crashes with budgets for freshness and snapshots.
- **L14 Strange players** (real-time detection): bots and payment abuse from generator v4, detected with Flink SQL, graded by precision and recall. 🔵 Bots by a threshold in the gap; 🗺️ what streaming storage such as Apache Fluss tries to solve; 💀 card testers mid-run, one alert per cheater within 20 s (hopping windows and deduplication).

## Act 5 · Platform owner: operations ✅ playable

Book chapters 10-13.

- **L15 Make it visible** (monitoring): KIP-714 client metrics, lag in time, Prometheus and Grafana. Alert rules must catch the incidents quest causes (three in 🔵, five in 💀), with the right incident label, within a minute, and never page falsely. The lab adds Strimzi's Extra Metrics, Prometheus, and Grafana.
- **L16 Protect the neighbors** (security): SASL/SCRAM, ACLs, quotas as Strimzi KafkaUser resources. 🔵 Least privilege, checked by seven reads and writes; 🗺️ mTLS and OAuth/OIDC; 💀 a 100 MB backfill must stay within its 2 MB/s quota while live-ops keeps reading within a second.
- **L17 Scaling out** (book ch. 12, Strimzi + Cruise Control): traffic triples and the studio adds a fourth broker, which joins empty. 🔵 A `KafkaRebalance` (add-brokers) gives it its share while the game writes, losing nothing; 🗺️ which broker settings change without a restart; 💀 scaling in: Strimzi refuses to remove a broker that still holds replicas, so empty it first (remove-brokers). Replication throttles and preferred leader election are covered in the guide and quiz.
- **L18 The bottomless log** (segments and object storage): tiered storage (KIP-405) into RustFS with Aiven's S3 plugin. 🔵 at most half of game.events may stay on broker disks and every event must replay from the beginning (segment rolls plus local retention, not lower retention); 🗺️ tiered versus diskless (KIP-1150) and object-storage-native systems; 💀 30-day retention, at most 30% local, and a broker crash while segments are copied.
- **L19 The region is gone** (book ch. 10): a second Strimzi cluster as DR and the learner's `KafkaMirrorMaker2`. 🔵 live-ops' topic must exist on DR under the same name with every event (IdentityReplicationPolicy); 🗺️ cluster linking, stretched clusters, active-active; 💀 live-ops fails over with the same group and resumes where it stopped: nothing skipped, at most 1,000 events reprocessed (checkpoint offset sync), with a leader crash during the game; 💀 active-active: both regions write, two `KafkaMirrorMaker2` mirror each to the other, the studio region drops off for 20 s and returns, and each region must hold every event once (identity naming both ways loops; the default policy prefixes copies); 🗺️ failing back after a one-way failover.

## Final raid: Partition Studio's real-time platform ✅ playable

- **L20 The raid**: launch night, on the learner's own code. 💀 the L5 processor at 1.5× volume with a frozen instance, a crashed instance, and a leader's broker dying mid-transaction; 💀 the L8 consumer with poison, a flaky fraud service, and a broker crash; 💀 the L14 detection SQL through an abuse surge, a broker crash, and doubled bots; 💀 the L15 alert rules against all five incidents in a new order; 🗺️ an architecture document, an ADR, and a blameless postmortem.
