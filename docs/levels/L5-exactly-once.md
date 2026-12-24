# L5 · Exactly Once

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 8 "Exactly-Once Semantics"
> 🎯 Quests: L5-1 🟢 · L5-2 🔵 · L5-3 💀 · L5-4 🧠
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

## The story

Finance turns `game.purchases` into the daily revenue report. A small processor fills it from `game.events`, keeping only purchases. After every deploy, finance finds some purchases counted twice. The previous owner's answer was *"Finance can dedupe downstream."* Finance's answer is that the topic should be right in the first place, for anyone reading it with `isolation.level=read_committed`.

In L3 you made a consumer exactly-once **into a database** with idempotent writes. Here both the input and the output are Kafka topics, and Kafka can do it for you.

## Core ideas

### 1. Read-process-write needs one atomic step

A processor does three things per batch: read input, write output, commit the input offsets. If a crash lands between "write output" and "commit offsets", the input is read again and the output is written twice. The fix is to make the output writes and the offset commit **one transaction**.

```
begin transaction
  produce purchase A → game.purchases
  produce purchase B → game.purchases
  commit input offsets (as part of the transaction)
commit transaction   → all of it becomes visible at once, or none of it
```

### 2. What read_committed readers see

Records of a transaction are written to the log right away, followed later by a **commit** or **abort marker**. `read_committed` consumers read only up to the **last stable offset** and skip aborted records. A crashed transaction is aborted, so its records never count.

### 3. Zombies and fencing

An instance can stall instead of dying: a long GC pause, a frozen VM. The group gives its partitions to someone else, and then the stalled instance wakes up mid-transaction, believing it still owns them. The broker must reject it. Since [KIP-447](https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics), the transactional offset commit carries the consumer group's **generation**; a zombie's generation is stale, its commit fails, and its transaction is aborted.

### 4. A crashed transaction blocks until someone ends it

When an instance crashes mid-transaction, its transaction stays open on the broker. Until it ends, the new owner of those partitions cannot safely read the committed input offsets (with *stable offsets*, it waits), and `read_committed` readers of the output stop at the open transaction. Two things end it:

- **The same transactional ID registers again.** `initTransactions()` does this at startup and aborts the previous incarnation's open transaction at once. (Some clients in other languages register lazily on the first produce, which never comes if the instance is still waiting for its offsets.)
- **The transaction times out** (`transaction.timeout.ms`, 60 s by default), plus up to 10 s until the coordinator's cleanup runs.

### 5. Where exactly-once stops

Transactions cover Kafka to Kafka. A side effect outside Kafka, such as a database row, an HTTP call, or an email, is not part of the transaction. For those you are back to L3: idempotent writes or storing offsets with the results.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, the SLOs, and which section of this page to read first. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L5-1 Committed and uncommitted

Write **L5-1 Prediction**. Then, after you have a transactional processor running (L5-2), start some traffic and your processor in separate terminals:

```bash
loggen -brokers localhost:30093,localhost:30094,localhost:30095 -topic game.events \
  -dials '{"rate":200,"schema_version":1}'
./gradlew :levels:L5-exactly-once:processor:installDist
levels/L5-exactly-once/processor/build/install/processor/bin/processor -brokers localhost:30093,localhost:30094,localhost:30095 -instance 0
```

Look at the transactions and compare the two isolation levels:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-transactions.sh \
  --bootstrap-server localhost:9092 list

kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic game.purchases --from-beginning --timeout-ms 5000 --isolation-level read_uncommitted | wc -l
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic game.purchases --from-beginning --timeout-ms 5000 --isolation-level read_committed | wc -l
```

Kill the processor in the middle of a batch with `pkill -9 -f processor.PurchaseProcessor` (SIGKILL; Ctrl-\ only makes a JVM print a thread dump) and compare the counts again.

## Inspect and change settings

Producer settings live in its `Properties`; the Java client logs them at startup (`ProducerConfig values:`), including the ones it changed for you, such as idempotence. Beyond L5-1's `list`, one transactional ID can be inspected while your processor runs:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-transactions.sh --bootstrap-server localhost:9092 describe --transactional-id <id>
kubectl -n kafka exec studio-broker-0 -- bin/kafka-transactions.sh --bootstrap-server localhost:9092 find-hanging --broker-id 0
```

`describe` shows the producer epoch, which grows each time a new instance takes over the transactional ID (and fences the old one). `find-hanging` lists transactions that stay open, which hold back every `read_committed` consumer of their partitions.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What we chose:** a transactional consume-transform-produce loop (`beginTransaction`, `send`, `sendOffsetsToTransaction` with the consumer's group metadata, `commitTransaction`), with a transactional ID per instance and group-generation fencing (KIP-447). Each instance registers its transactional ID at startup, so a restart ends its crashed transaction at once. A `commitTransaction` that times out is called again, never aborted: the commit may already have happened, and the producer refuses anything else. The alternative, a short `transaction.timeout.ms`, also bounds the wait, but a transaction that runs longer than the timeout (a slow batch, a long pause) is aborted and the producer must start over.

| Option | Guarantee | Cost | When it is the right choice |
|---|---|---|---|
| Kafka transactions (our choice) | Exactly-once Kafka to Kafka for read_committed readers | A few round trips per commit; readers wait for commits | Stream processing between topics |
| Idempotent producer + commit after flush | At-least-once: duplicates after crashes | Cheapest | Downstream is idempotent anyway |
| Deduplicate downstream by event ID | Exactly-once results, at-least-once topic | Every consumer must dedupe, and needs state | Consumers you control, few of them |
| Flink or Kafka Streams with exactly-once | Same transactions, managed for you, plus state | A framework to run | Real stream processing (Act 4) |

**In production today:** most teams get exactly-once by using a stream processor (Flink, Kafka Streams) configured for it, and keep hand-written transactional loops for small, focused processors like this one.

## What changed since the book

- **KIP-447** (Kafka 2.5) made fencing group-aware, so one transactional ID per instance is enough; the book covers it in chapter 8.
- **Transactions V2** ([KIP-890](https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense)) hardened the protocol on the server side against hanging and zombie transactions; with Kafka 4.x brokers and clients it is on by default.
- **Share groups** (KIP-932) do not support transactions yet, so exactly-once pipelines still use consumer groups.

## Official docs

- [Apache Kafka: message delivery semantics](https://kafka.apache.org/documentation/#semantics)
- [Transactional producer configs](https://kafka.apache.org/documentation/#producerconfigs_transactional.id)
- [`KafkaProducer` Javadoc](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html): the transactional producer and `sendOffsetsToTransaction`
- [KIP-98: exactly once delivery and transactional messaging](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
