# L18 · The Bottomless Log

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 6, "Kafka Internals" (physical storage, segments), then Kafka's [tiered storage](https://kafka.apache.org/documentation/#tiered_storage) docs and [KIP-405](https://cwiki.apache.org/confluence/display/KAFKA/KIP-405%3A+Kafka+Tiered+Storage)<br>
> 🎯 Quests: [L18-1](../quests/L18-1.md) 🟢 · [L18-2](../quests/L18-2.md) 🔵 · [L18-3](../quests/L18-3.md) 🗺️ · [L18-4](../quests/L18-4.md) 💀 · [L18-5](../quests/L18-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Data science wants to replay a month of game events to train a matchmaking model. Keeping a month on the brokers would mean disks ten times larger, replicated three times, for data that is read once a quarter. Lowering retention would throw away exactly what they need.

Tiered storage splits the two: the brokers keep the recent tail on fast local disk, and closed segments move to object storage (RustFS here, S3 or GCS in production), where a month costs little.

## The lab: tiered storage

`make tiered-storage` (quest starts it for this level) changes the Kafka cluster once; the brokers restart for it:

- The brokers run an image with [Aiven's remote storage manager](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka) for S3 (`k8s/kafka-tiered`).
- Strimzi's `tieredStorage` setting points it at RustFS bucket `tiered` (console <http://localhost:30901>, `quest` / `questquest`).
- The brokers check retention every 10 s and copy segments every 5 s, so that the lab sees segments move within a minute.

A topic tiers only when it sets `remote.storage.enable=true`.

## Core ideas

### 1. Segments

A partition is a directory of segment files (`.log`, plus `.index` and `.timeindex`). Only the newest, the **active** segment, takes writes. A segment closes when it reaches `segment.bytes` (default 1 GiB) or `segment.ms` (default 7 days) old. Retention deletes whole closed segments.

### 2. Two retentions

With tiering on, `retention.ms` / `retention.bytes` still say how long a record exists, now in remote storage. `local.retention.ms` / `local.retention.bytes` say how long it also stays on the broker. The leader copies each closed segment, records it in the internal topic `__remote_log_metadata`, and only then may delete it locally.

![Timeline of one segment: it closes, is copied to remote storage, is deleted from the broker's disk after local.retention.ms, stays readable from remote storage, and is gone after retention.ms.](../figures/l18-two-retentions.svg)

1. The active segment closes. Until it is copied, the brokers have the only copy, so it must stay, whatever the local retention says.
2. The leader copies it to remote storage. Now it is in both places.
3. `local.retention.ms` has passed: the broker deletes its copy. Consumers can still read the segment.
4. `retention.ms` has passed: the segment is deleted from remote storage too. Now it is gone.

### 3. Reading old offsets

<!-- pictures for L18-2 -->

A fetch for an offset older than the local tail goes to remote storage. The plugin reads it in chunks and caches them. ListOffsets has a timestamp for the first local offset (`-4`, "earliest-local", KIP-1005). quest grades how much of the topic is still local with it.

![A fetch for offset 5 does not find it on the broker's disk, which holds 100 to 149. The broker gets a chunk with it from remote storage. A fetch for offset 120 is answered from the disk.](../figures/l18-read-old.svg)

1. A consumer asks for offset 5. The broker has deleted its copy: only 100 to 149 are still on its disk.
2. The broker gets a chunk with offset 5 from remote storage, keeps it in a cache, and answers. The consumer notices only that it takes longer.
3. Offset 120 is still on the broker's disk and is answered as always.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L18-1 Segments

```bash
make tiered-storage
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --create \
  --topic tiered.demo --partitions 1 --config remote.storage.enable=true --config segment.ms=10000 --config local.retention.ms=10000
kubectl -n kafka exec studio-broker-0 -- bin/kafka-producer-perf-test.sh --topic tiered.demo --num-records 200000 \
  --record-size 200 --throughput 5000 --bootstrap-server localhost:9092
kubectl -n kafka exec studio-broker-0 -- bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic tiered.demo --time -4
kubectl -n kafka exec studio-broker-0 -- bash -c 'ls -l /var/lib/kafka/data-0/kafka-log*/tiered.demo-0/'
```

Then open the RustFS console and browse bucket `tiered`: each segment becomes a log object, its indexes, and a manifest.

### 🗺️ L18-3 Tiered versus diskless

- **Tiered storage (KIP-405, production-ready since Kafka 3.9):** replication and the local tail as before, history in object storage.
- **Diskless topics (KIP-1150):** accepted for Apache Kafka but not yet released. Brokers write directly to object storage, with no broker replication and no cross-zone traffic, at the cost of latency.
- **Object-storage-native systems:** WarpStream, AutoMQ, Aiven Inkless, Confluent Freight, and others already work this way behind the Kafka protocol.
- **Kafka 4.4 delayed upload (KIP-1241)** changes when segments are copied; read it and note what it would change for the lab's settings.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Bigger disks or lower retention:** the old trade-off. Tiering removes it for append-only topics.
- **Sinking to a lakehouse** (Act 3, L9-L10) gives history as tables for analytics. Tiered storage keeps it as a Kafka log for consumers that want to replay with the same code.
- **Compacted topics** cannot be tiered. Keep them small, or materialize them elsewhere.
- **Segment size in production** is hundreds of MB to 1 GiB. The lab's 10-second segments exist only to make the movement visible in a minute.

## What changed since the book

The book's brokers keep everything on local disk. KIP-405 tiered storage arrived in Kafka 3.6 (early access) and became production-ready in 3.9. Since then, open plugins for S3, GCS, and Azure exist, Strimzi configures it, and diskless designs push further.

## Official docs

- Kafka tiered storage: <https://kafka.apache.org/documentation/#tiered_storage>
- KIP-405: <https://cwiki.apache.org/confluence/display/KAFKA/KIP-405%3A+Kafka+Tiered+Storage>
- Strimzi tiered storage: <https://strimzi.io/docs/operators/latest/deploying#ref-tiered-storage-str>
- Aiven tiered storage plugin: <https://github.com/Aiven-Open/tiered-storage-for-apache-kafka>
- KIP-1150 diskless topics: <https://cwiki.apache.org/confluence/display/KAFKA/KIP-1150%3A+Diskless+Topics>
