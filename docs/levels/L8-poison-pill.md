# L8 · Poison Pill

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 4, "Kafka Consumers" (commits and rebalances again, with errors in mind); then [KIP-932: Queues for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
> 🎯 Quests: L8-1 🟢 · L8-2 💀 · L8-3 🗺️ · L8-4 🧠 · L8-5 🔵
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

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
| `ACCEPT` | done |
| `RELEASE` | give it to someone (maybe me) again, at once |
| `REJECT` | never: drop it (Kafka 4.4 can send it to a DLQ, KIP-1191) |

A record released too often hits the **delivery-count limit** (`group.share.delivery.count.limit`, default 5) and is dropped as well. A released record comes back without a delay, so an outage of a few seconds can use up all five deliveries of a good record. `RELEASE` suits a failure of this member; a record that has to wait belongs in a retry topic, in a share group too. There are no offsets to commit; the broker tracks each record's state. The cost: no order. Two events of one player may be processed at the same time, in either order.

### 5. Dead letters written by the broker

Since Kafka 4.4 (KIP-1191) the broker can write a share group's rejected and exhausted records to a topic. Three owners have to agree first, or it writes nothing:

| Who | Setting | Default |
|---|---|---|
| The group | `errors.deadletterqueue.topic.name` | none: no dead letters |
| The topic | `errors.deadletterqueue.group.enable` | `false` |
| The broker | `errors.deadletterqueue.topic.name.prefix`: names it allows | `dlq.` |

A dead letter holds headers that say where the record was. The record itself is copied only if the group asks for it (`errors.deadletterqueue.copy.record.enable`).

This works for share groups only. A consumer group, such as one that reads a retry topic, cannot reject a record, so its dead letters are still its own job.

The broker also needs the feature `share.version` 2. A cluster created on 4.4 has it; one upgraded from an older version needs `kafka-features.sh upgrade --feature share.version=2`.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, the SLOs, and which section of this page to read first. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 💀 L8-2 Keep the line moving

To look at what you parked:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic game.events.dlq --from-beginning --timeout-ms 5000 --formatter-property print.headers=true | head -c 2000
```

### 🔵 L8-5 Let the broker keep the dead letters

What the group is set to, and what the broker wrote:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name live-ops-dlq-share --describe
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic <your topic> --from-beginning --timeout-ms 5000 --formatter-property print.headers=true | head -c 2000
kubectl -n kafka exec studio-broker-0 -- bin/kafka-features.sh --bootstrap-server localhost:9092 describe | grep share.version
```

## Inspect and change settings

The topics and groups of this level, from a broker pod:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group live-ops
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic game.events.dlq --from-beginning \
  --max-messages 3 --formatter-property print.headers=true
kubectl -n kafka exec studio-broker-0 -- bin/kafka-share-groups.sh --bootstrap-server localhost:9092 --describe --group <share group>
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name <share group> --describe --all
```

A share group's behavior (where a new group starts, how long a record stays locked to one consumer) is a set of group configs, shown by the last command, and changed with `--alter --add-config`. The delivery-count limit is a broker setting. Check the [share group configs](https://kafka.apache.org/documentation/#groupconfigs) before you rely on a default.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What we chose:** classify errors by "will it work later?"; permanent ones go to a DLQ with the original bytes and error headers; transient per-record ones go through a retry topic with a delay, so the main partition keeps moving; everything parked is acknowledged before the offset commits. For work where order does not matter, a share group spreads single records over any number of members. Records that must wait still go through the retry topic, because a released record comes back at once and is dropped after five deliveries.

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
- **DLQ for share groups** (KIP-1191, Kafka 4.4): rejected and exhausted records can go to a dead-letter topic on the broker side. L8-3 grades the dead letters your code writes, L8-5 the broker's.
- **KIP-848** (L3) and share groups both move assignment to the broker; the classic protocol remains available.

## Official docs

- [KIP-932: Queues for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
- [`KafkaShareConsumer` Javadoc](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaShareConsumer.html): acknowledgement modes and `AcknowledgeType`
- [Confluent: error handling patterns in Kafka](https://www.confluent.io/blog/error-handling-patterns-in-kafka/)
