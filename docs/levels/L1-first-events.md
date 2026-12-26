# L1 · First Events

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 1 "Meet Kafka" and chapter 2 "Installing Kafka" (skip the ZooKeeper parts, see below)<br>
> 🎯 Quests: [L1-1](../quests/L1-1.md) 🟢 · [L1-2](../quests/L1-2.md) 🔵 · [L1-3](../quests/L1-3.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Your first week at Partition Studio. Before anyone trusts you with the pipelines, learn where the studio's events actually live: which topic, which partition, which offset. By Friday you should be able to answer a live-ops question like "where are this player's events?" from the command line.

## Core ideas

### 1. A topic is a log, split into partitions

```
topic game.events
  partition 0:  [0][1][2][3][4][5] ... ← new records are appended here
  partition 1:  [0][1][2][3] ...
  partition 2:  [0][1][2][3][4] ...
                  ↑ offsets
```

- Records are **appended**, never changed in place. Each record in a partition gets the next **offset**.
- Reading does **not** remove anything. Each consumer group keeps its own position. Records disappear only when **retention** (time or size) removes old segments.
- Each partition is **replicated** to several brokers. One replica is the **leader** and serves reads and writes; the others follow.

### 2. The key decides the partition

```
partition = murmur2(key) mod number_of_partitions
```

Records with the same key always go to the same partition, so **order is kept per key**. Records without a key are spread over partitions in batches (the sticky partitioner). Order is guaranteed **only inside one partition**.

![Records with key p42 both go to partition 1, the logout after the login. The record with key p7 goes to partition 2. The record without a key goes to any partition.](../figures/l1-key-partition.svg)

1. p42's login goes to partition 1, because that is what the formula gives for the key `p42`.
2. p42's logout has the same key, so it goes to the same partition, behind the login. Their order is safe.
3. p7 has another key and lands in partition 2. Nothing says whether p7's login or p42's logout is read first.
4. A record without a key can land in any partition, so it has no order with anything.

### 3. KRaft: Kafka manages its own metadata

Older Kafka needed a separate ZooKeeper cluster to store which brokers exist, which topics exist, and who leads each partition. Since Kafka 4.0 that is gone. A quorum of **controllers** keeps the metadata in a replicated log inside Kafka itself. In this lab, three pods are brokers (`studio-broker-0`, `-1`, `-2`) and one pod is a dedicated controller (`studio-controller-3`). Production clusters run three or five controllers so the quorum survives a controller failure.

## Where to run the tools

Kafka's command-line tools live in every broker pod. Run them with `kubectl exec`; inside the pod, the broker listens on `localhost:9092`:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

From your own programs (outside the cluster) use `localhost:30093,localhost:30094,localhost:30095`.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L1-1 Your first topic

Write **L1-1 Prediction** first. Then create the topic and look at it:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic lobby.chat --partitions 3 --replication-factor 3

kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic lobby.chat
```

Which broker leads each partition? Which brokers are in each partition's ISR (in-sync replicas)?

Write keyed messages, one per line as `room:message`, and end with Ctrl-D:

```bash
kubectl -n kafka exec -i studio-broker-0 -- bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic lobby.chat --reader-property parse.key=true --reader-property key.separator=:
room-1:hello
room-2:anyone here?
room-1:gg
```

Read them back, with each record's partition and key, and run the same command twice:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic lobby.chat --from-beginning --timeout-ms 5000 \
  --formatter-property print.partition=true --formatter-property print.key=true
```

When no new message arrives for 5 seconds (`--timeout-ms 5000`), the consumer stops and prints a `TimeoutException`. That is expected: it is how the console consumer ends a bounded read.

Write at least 10 messages, all with keys, then fill in **L1-1 Observation** and run `quest check L1-1`.

## Inspect and change settings

Every topic has settings (retention, cleanup policy, segment size, and more). Most have a broker-wide default; a topic overrides it only when you set it. Try them on a scratch topic:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic l1.scratch --partitions 3
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name l1.scratch --describe --all | head -20
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name l1.scratch --alter --add-config retention.ms=3600000
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name l1.scratch --describe        # only the overrides
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name l1.scratch --alter --delete-config retention.ms
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic l1.scratch
```

`--describe --all` shows every setting with its source (`DEFAULT_CONFIG`, `STATIC_BROKER_CONFIG`, `DYNAMIC_TOPIC_CONFIG`). The partition count is not a config: it changes with `kafka-topics.sh --alter --partitions`, and only upward.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

| Choice | What you get | What it costs |
|---|---|---|
| Key by player (what game.events does) | Every player's events in order, in one partition | A very active player makes one partition hotter than others |
| No key | Even spread over partitions | No order between related events |
| One partition | Total order | One consumer at a time; no parallelism |
| Many partitions | More parallel consumers | More files, more leader elections; changing the count later moves keys |

**In production today:** pick the key from what must stay in order (player, order, account), pick the partition count from target throughput with room to grow, and avoid changing it on keyed topics.

## What changed since the book

- **No ZooKeeper.** The book installs ZooKeeper first and runs brokers against it. Kafka 4.0 removed ZooKeeper; clusters run in **KRaft** mode ([KIP-500](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)). Skip the ZooKeeper sections of chapter 2.
- **Kafka on Kubernetes.** Instead of installing brokers by hand, this lab uses the [Strimzi](https://strimzi.io) operator: you describe the cluster in `k8s/kafka.yaml` and the operator runs it. Have a look at that file.
- **Sticky partitioning** for unkeyed records ([KIP-480](https://cwiki.apache.org/confluence/display/KAFKA/KIP-480%3A+Sticky+Partitioner)) replaced plain round-robin.

## Official docs

- [Apache Kafka: introduction and concepts](https://kafka.apache.org/documentation/#introduction)
- [Apache Kafka: basic operations](https://kafka.apache.org/documentation/#basic_ops)
- [KRaft](https://kafka.apache.org/documentation/#kraft)
