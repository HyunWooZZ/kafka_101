# L8 · Poison Pill

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 4, "Kafka Consumers" (commits and rebalances again, with errors in mind); then [KIP-932: Queues for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
> 🎯 Quests: L8-1 🟢 · L8-2 💀 · L8-3 🗺️ · L8-4 🧠
> 📜 SLA and SLOs: see `quest show L8-2` and [how grading works](../slo.md)

## The story

The contract (L6, L7) keeps honest producers in line. Not every producer is honest: a buggy game server build sends garbage bytes, a test environment writes with a schema ID that production never had, and a client bug sends purchases with negative amounts. Meanwhile the fraud service, which every event must pass, sometimes answers "busy, try again later".

Last night one bad record stopped the live-ops dashboard for an hour: every instance that picked up its partition crashed on the same record.

## Core ideas

### 1. A partition is a queue with one head

Within a partition, a consumer group commits one offset: "everything before this is done". If the record at the head cannot be processed, nothing after it can be committed either. Retrying forever stalls the partition. Crashing hands it to another instance, which meets the same record. Skipping it silently loses it. None of these is acceptable for a record that will never get better.

### 2. Permanent and transient

The question to ask about an error is not where it came from, but **will it work later?**

| Failure | Later? | Where the record goes |
|---|---|---|
| No magic byte, bytes that do not decode | never | dead-letter topic |
| Schema ID the registry does not have | never | dead-letter topic |
| Valid record, impossible value (negative amount) | never | dead-letter topic |
| Registry unreachable (L6) | yes | wait and retry: every record needs it |
| Fraud service throws `TryAgainException` | yes, for this record | retry later, without blocking the partition |
| Database down | yes, for every record | stop and retry: nothing can be done anyway |

### 3. Dead-letter and retry topics

A **dead-letter topic** (DLQ) keeps the record **exactly as it arrived** (the same bytes, so it can be replayed once the bug is fixed), plus headers saying why, where it came from (topic, partition, offset), and when. A **retry topic** parks a record with a "not before" time; a second consumer picks it up when the time comes, tries again, and either succeeds, parks it again with a longer delay, or gives up into the DLQ after enough attempts.

The order that keeps this safe: produce to the DLQ or retry topic, **wait for the acknowledgement**, then commit the input offset. A crash in between means the record is parked twice, which is harmless (the DLQ and the retry path are at-least-once, and applying is idempotent). The other order loses it.

### 4. Share groups: records instead of partitions

A **share group** (KIP-932, production-ready in Kafka 4.2) hands out **records**, not partitions. Any number of members can read the same partition. Each record is acknowledged on its own:

| Ack | Meaning |
|---|---|
| `AckAccept` | done |
| `AckRelease` | give it to someone (maybe me) again later |
| `AckReject` | never: drop it (Kafka 4.4 can send it to a DLQ, KIP-1191) |

A record released too often hits the **delivery-count limit** (`group.share.delivery.count.limit`, default 5) and is dropped as well. There are no offsets to commit; the broker tracks each record's state. The cost: no order. Two events of one player may be processed at the same time, in either order.

## Quests

### 🟢 L8-1 One record stops a partition

Write **L8-1 Prediction**, then run `quest check L8-2` with the starter code and watch the instances' output. Fill in **L8-1 Observation**.

### 💀 L8-2 Keep the line moving

Fill in `TODO(L8-2)` in `levels/L8-poison-pill/consumer/src/main/java/consumer/LiveOpsConsumer.java` (the decoder in `Decoder.java` is given). To look at what you parked:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic game.events.dlq --from-beginning --timeout-ms 5000 --property print.headers=true | head -c 2000
```

### 🗺️ L8-3 A queue instead of a log

Fill in `TODO(L8-3)`. The fraud service is slower here (4 ms per event), and 12 instances share 6 partitions. `quest` plays the run as a consumer group and as a share group, and prints both side by side. Write **L8-3 Comparison**.

### 🧠 L8-4 Interview prep

Three questions in `NOTES.md`.

## Inspect and change settings

The topics and groups of this level, from a broker pod:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group live-ops
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic game.events.dlq --from-beginning \
  --max-messages 3 --property print.headers=true
kubectl -n kafka exec studio-broker-0 -- bin/kafka-share-groups.sh --bootstrap-server localhost:9092 --describe --group <share group>
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name <share group> --describe --all
```

A share group's behavior (where a new group starts, how long a record stays locked to one consumer) is a set of group configs, shown by the last command, and changed with `--alter --add-config`. The delivery-count limit is a broker setting. Check the [share group configs](https://kafka.apache.org/documentation/#groupconfigs) before you rely on a default.

## Why this way? / Other options

**What we chose:** classify errors by "will it work later?"; permanent ones go to a DLQ with the original bytes and error headers; transient per-record ones go through a retry topic with a delay, so the main partition keeps moving; everything parked is acknowledged before the offset commits. For work where order does not matter, a share group does the retrying (release) and giving up (delivery-count limit) for you.

| Option | Keeps the partition moving | Keeps order | Cost |
|---|---|---|---|
| Retry in place with backoff | no, for the whole outage | yes | stalls; fine for very short outages |
| Retry topic + DLQ (our choice for L8-2) | yes | not for retried records | a second consumer, two more topics |
| Skip and log | yes | yes | silent data loss |
| Crash and let the platform restart it | no | yes | the crash loop of L8-1 |
| Share group (our choice for L8-3) | yes | no | no transactions yet; DLQ only from Kafka 4.4 |

**In production today:** Kafka Connect has a built-in DLQ (`errors.tolerance=all`, `errors.deadletterqueue.topic.name`); Spring Kafka and many frameworks ship retry-topic support; Flink jobs route bad records to side outputs. Share groups are new: use them for task queues (sending notifications, calling slow APIs), not for state that depends on order.

## What changed since the book

- **Share groups** (KIP-932): early access in Kafka 4.0, production-ready in 4.2. The Java client has `KafkaShareConsumer`.
- **DLQ for share groups** (KIP-1191, Kafka 4.4): rejected and exhausted records can go to a dead-letter topic on the broker side. The lab runs Kafka 4.4, so the broker can do it: set `errors.deadletterqueue.topic.name` on the share group with `kafka-configs.sh --entity-type groups`. L8-3 still grades the dead letters your code writes, so try the broker-side DLQ after you pass and compare.
- **KIP-848** (L3) and share groups both move assignment to the broker; the classic protocol remains available.

## Official docs

- [KIP-932: Queues for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
- [`KafkaShareConsumer` Javadoc](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaShareConsumer.html): acknowledgement modes and `AcknowledgeType`
- [Confluent: error handling patterns in Kafka](https://www.confluent.io/blog/error-handling-patterns-in-kafka/)
