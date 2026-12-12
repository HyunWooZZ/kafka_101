# L4 · The Payment Topic

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 6 "Kafka Internals" and chapter 7 "Reliable Data Delivery"; chapter 12 for partition reassignment
> 🎯 Quests: L4-1 🟢 · L4-2 🔵 · L4-3 💀 · L4-4 🧠
> 📜 SLA and SLOs: see `quest show L4-2` and [how grading works](../slo.md)

## The story

Partition Studio sells gems and battle passes. Every purchase goes through the `payments` topic, and the payments team reconciles it against the bank every night. The previous owner created the topic in a hurry, "to keep it available". Before the next sale, the payments team wants one promise from you: **an acknowledged payment is never lost.**

There is no code to write in this level. The work is to understand what the broker does, and to choose and apply the right configuration.

## Core ideas

### 1. Replicas, ISR, and the high watermark

```
partition payments-0, replication factor 3
  broker 0 (leader)    [0 1 2 3 4 5 6 7]      ← producers write here
  broker 1 (follower)  [0 1 2 3 4 5 6]        ← fetches from the leader
  broker 2 (follower)  [0 1 2 3 4 5]
                                   ↑ high watermark: every in-sync replica has up to here
```

- Followers copy the leader by fetching from it, exactly like consumers.
- The **ISR** (in-sync replicas) is the set of replicas that are caught up. A replica that falls behind or stops responding is removed.
- Consumers read only below the **high watermark**, so they never see a record that a leader change could still remove.

### 2. What acks=all really promises

`acks=all` means "every replica currently in the ISR has it". If the ISR has shrunk to the leader alone, that is **one copy**. `min.insync.replicas` sets the floor: below it, the leader **refuses** writes with `NOT_ENOUGH_REPLICAS` instead of acknowledging them on too few copies.

| replication.factor | min.insync.replicas | One broker down | Two brokers down |
|---|---|---|---|
| 3 | 1 | writes OK | writes OK **on one copy** (risky) |
| 3 | 2 | writes OK | writes refused, nothing at risk |
| 3 | 3 | writes refused | writes refused |

### 3. Unclean leader election

When every in-sync replica is down, Kafka can wait for one of them to come back (the partition is **offline**), or make an out-of-sync replica leader (**unclean election**). The second keeps the partition available but silently drops whatever only the old leader had. When the old leader returns, it truncates its log to match the new one.

### 4. Changing the replication factor is a reassignment

Replication factor is not a config: it is the length of each partition's replica list. To go from 2 to 3 you **reassign** partitions with a new replica list. The new replicas copy the log from the leader, join the ISR when they catch up, and only then is the change complete.

## Quests

### 🟢 L4-1 Inside a broker

Write **L4-1 Prediction** first. Then look around:

```bash
# Who is in the controller quorum, and who leads it?
kubectl -n kafka exec studio-broker-0 -- bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 describe --status

# Leader, replicas, and ISR of every partition of a topic
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic game.events

# The log segment files of one partition on this broker's disk
kubectl -n kafka exec studio-broker-0 -- bash -c 'ls -l /var/lib/kafka/data-0/kafka-log*/game.events-0/'

# What is inside a segment
kubectl -n kafka exec studio-broker-0 -- bash -c \
  'bin/kafka-dump-log.sh --print-data-log --files /var/lib/kafka/data-0/kafka-log*/game.events-0/00000000000000000000.log | head -20'
```

If `game.events` does not exist yet, play L1-2 or L2 first. Record what you find under **L4-1 Observation**.

### 🔵 L4-2 Fix the payment topic

Write **L4-2 Prediction**, then run `quest check L4-2`. The first run creates `payments` as the previous owner left it, with 20,000 payments in it. Describe it, decide what is wrong, and fix it **in place**: deleting and recreating the topic loses the payments.

The tools you need are `kafka-topics.sh --describe`, `kafka-configs.sh`, and `kafka-reassign-partitions.sh`. A reassignment plan is a JSON file; inside the broker pod you can write one with a heredoc:

```bash
kubectl -n kafka exec -i studio-broker-0 -- bash -c 'cat > /tmp/plan.json' <<'EOF'
{"version": 1, "partitions": [ ... ]}
EOF
```

Run `quest check L4-2` again when you are done. It passes only when the new replicas have fully caught up.

### 💀 L4-3 Split brain at the bank

Payment servers write to your fixed `payments` topic with `acks=all` while brokers misbehave:

```
t=5s    brokers 0 and 1 freeze (alive, but answering nobody)
t=20s   broker 2 crashes (SIGKILL), and brokers 0 and 1 come back
later   Kubernetes replaces broker 2's pod and it rejoins
```

Afterwards, run `kafka-topics.sh --describe --topic payments` and look at the `Elr` and `LastKnownElr` columns.

Write **L4-3 Prediction** first: with the previous owner's settings, what happens to payments acknowledged while only broker 2 was answering?

### 🧠 L4-4 Interview prep

Three questions in `NOTES.md`.

## Why this way? / Other options

**What we chose:** replication factor 3, `min.insync.replicas=2`, unclean leader election off, and producers with `acks=all` that retry until acknowledged.

| Option | Durability | Availability | When it is the right choice |
|---|---|---|---|
| RF 3, min ISR 2, unclean off (our choice) | An acknowledged write survives any single broker loss | Writes stop when 2 of 3 brokers are down | Payments, orders, anything you reconcile |
| RF 3, min ISR 1 | Acknowledged writes can exist on one copy | Writes continue with 1 broker | Logs and metrics where a gap is acceptable |
| Unclean election on | Acknowledged writes can be dropped on failover | Partitions come back faster | Availability matters more than completeness |
| RF 3 across 3 availability zones (rack awareness) | Survives losing a whole zone | Same as above | Production clusters in the cloud |

**In production today:** RF 3 with `min.insync.replicas=2` is the common default for important topics, replicas are spread across availability zones with rack awareness, and unclean election stays off (it has been off by default since Kafka 0.11).

## What changed since the book

- **KRaft.** Leader election is done by the KRaft controller quorum, not by a ZooKeeper-based controller. Brokers that stop heartbeating are **fenced** after `broker.session.timeout.ms` and removed from the ISR.
- **Eligible Leader Replicas ([KIP-966](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas)).** Kafka 4 remembers replicas that left the ISR while it was below `min.insync.replicas` (the ELR): they still hold every acknowledged record, so the controller can elect one of them safely instead of going offline or electing an unclean leader. A broker that **crashes** is dropped from the ELR when it restarts, because a crash can lose unflushed data. That is why this boss crashes broker 2 instead of freezing it: frozen, it would stay eligible and come back as a safe leader. Compare this with chapter 7's description of unclean election.
- **Tiered storage (KIP-405)** moves old segments to object storage. Act 5 covers it.

## Official docs

- [Replication design](https://kafka.apache.org/documentation/#replication)
- [Topic configs: min.insync.replicas, unclean.leader.election.enable](https://kafka.apache.org/documentation/#topicconfigs)
- [Increasing the replication factor](https://kafka.apache.org/documentation/#basic_ops_increase_replication_factor)
- [KIP-966: Eligible Leader Replicas](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas)
