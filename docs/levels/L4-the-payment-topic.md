# L4 · The Payment Topic

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 6 "Kafka Internals" and chapter 7 "Reliable Data Delivery"; chapter 12 for partition reassignment<br>
> 🎯 Quests: [L4-1](../quests/L4-1.md) 🟢 · [L4-2](../quests/L4-2.md) 🔵 · [L4-3](../quests/L4-3.md) 💀 · [L4-4](../quests/L4-4.md) 🧠 · [L4-5](../quests/L4-5.md) 🔵 · [L4-6](../quests/L4-6.md) 🗺️<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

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

![Timeline: the leader writes record 7, one follower copies it at once and the other later. Only then does the high watermark move past 7 and the consumer can read it. Before that, record 7 could still disappear.](../figures/l4-high-watermark.svg)

1. A producer sends record 7. The leader writes it at the end of its log.
2. Broker 1 fetches and has record 7 too.
3. Broker 2 is slower. Until it has the record, a leader change could still remove it, so consumers do not see it.
4. Now every in-sync replica has record 7, and the leader moves the high watermark past it.
5. Consumers can read record 7.

### 2. What acks=all really promises

`acks=all` means "every replica currently in the ISR has it". If the ISR has shrunk to the leader alone, that is **one copy**. `min.insync.replicas` sets the floor: below it, the leader **refuses** writes with `NOT_ENOUGH_REPLICAS` instead of acknowledging them on too few copies.

| replication.factor | min.insync.replicas | One broker down | Two brokers down |
|---|---|---|---|
| 3 | 1 | writes OK | writes OK **on one copy** (risky) |
| 3 | 2 | writes OK | writes refused, nothing at risk |
| 3 | 3 | writes refused | writes refused |

![Three brokers, of which two fail one after the other. With min.insync.replicas 1 a write is acknowledged on three, two, and then one copy. With 2 the last write is refused.](../figures/l4-min-isr.svg)

1. All three replicas are in sync: an acknowledged write has three copies.
2. Broker 2 is down. `acks=all` now means two copies, and nothing in the answer tells the producer.
3. Broker 1 is down too. With `min.insync.replicas=1` the leader still says OK, on a single copy. If broker 0 fails now, the write is gone.
4. With `min.insync.replicas=2` the leader refuses the write. The producer knows, and can try again later.

### 3. Unclean leader election

When every in-sync replica is down, Kafka can wait for one of them to come back (the partition is **offline**), or make an out-of-sync replica leader (**unclean election**). The second keeps the partition available but silently drops whatever only the old leader had. When the old leader returns, it truncates its log to match the new one.

![Timeline: broker 1 falls out of the ISR, broker 0 alone acknowledges records 100 to 109 and crashes, outdated broker 1 becomes leader, and broker 0 cuts off its records when it returns.](../figures/l4-unclean.svg)

1. Broker 1 freezes and leaves the ISR. Its log ends at 99.
2. A producer sends 100 to 109. Broker 0 is the whole ISR now, so it acknowledges them alone.
3. Broker 0 crashes. No in-sync replica is left.
4. An unclean election makes broker 1 leader, although its log ends at 99.
5. Broker 0 comes back as a follower and cuts off 100 to 109 to match its leader. Acknowledged records are gone.

### 4. Changing the replication factor is a reassignment

Replication factor is not a config: it is the length of each partition's replica list. To go from 2 to 3 you **reassign** partitions with a new replica list. The new replicas copy the log from the leader, join the ISR when they catch up, and only then is the change complete.

![Timeline: broker 2 is added to the replica list and copies the whole log while the leader takes writes. Until it has caught up, the partition is under-replicated. Then it joins the ISR and the change is done.](../figures/l4-reassign.svg)

1. Broker 2 is on the partition's replica list and starts to copy the log. The leader goes on taking writes.
2. Broker 2 has caught up with the leader. Until then only brokers 0 and 1 are in sync, and whoever looks finds the partition under-replicated.
3. Broker 2 joins the ISR. Now the change is complete.

### 5. Zones: where replicas live, and where consumers read

Cloud regions have availability zones: separate buildings with their own power and network. A cluster spread over three zones survives losing one, if every partition has a replica in each zone. `broker.rack` tells Kafka which zone (rack) a broker is in, and then it spreads a new topic's replicas over as many racks as it can.

Zones cost money too: clouds bill traffic between zones, in both directions. A consumer fetches from each partition's leader, and with leaders spread evenly over three zones, two thirds of what it reads crosses a zone. Since Kafka 2.4 ([KIP-392](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica)) a consumer can read from a follower instead: it sends its `client.rack`, and a leader whose brokers run `replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector` answers "read from the replica in your rack". Followers serve only up to the high watermark, so the consumer never sees unreplicated data; it may see new records a little later.

![Three zones with one broker each. A consumer in zone a that reads from leaders fetches P1 and P2 from other zones, which is billed. With follower fetching it reads all three partitions from its own zone.](../figures/l4-zones.svg)

1. P0's leader is in the consumer's own zone: free.
2. The leaders of P1 and P2 are in zones b and c. Everything read from them crosses a zone and is billed.
3. With follower fetching the consumer reads P1 and P2 from the followers in its own zone.
4. Followers still copy from leaders in other zones. That traffic is the price of surviving the loss of a zone.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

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

The tools you need are `kafka-topics.sh --describe`, `kafka-configs.sh`, and `kafka-reassign-partitions.sh`. A reassignment plan is a JSON file; inside the broker pod you can write one with a heredoc:

```bash
kubectl -n kafka exec -i studio-broker-0 -- bash -c 'cat > /tmp/plan.json' <<'EOF'
{"version": 1, "partitions": [ ... ]}
EOF
```

### 💀 L4-3 Split brain at the bank

```
t=5s    brokers 0 and 1 freeze (alive, but answering nobody)
t=20s   broker 2 crashes (SIGKILL), and brokers 0 and 1 come back
later   Kubernetes replaces broker 2's pod and it rejoins
```

Afterwards, run `kafka-topics.sh --describe --topic payments` and look at the `Elr` and `LastKnownElr` columns.

### 🔵 L4-5 Read in your own zone

The studio's new cluster runs in three zones, one Kafka node in each: node 0 in zone-a, node 1 in zone-b, node 2 in zone-c. It is a separate cluster from the studio's, on `localhost:30292`. `make zones` starts it, and `quest check L4-5` does too. Strimzi reads a broker's rack from the Kubernetes node it runs on, and the lab has a single node, so this cluster runs Apache Kafka's own image: each node knows its zone as `ZONE`.

Two files are yours:

- `zones/broker.properties` is added to every node's configuration, with `${ZONE}` replaced by that node's zone. When it changes, `quest` restarts the three nodes with an empty cluster (a few seconds).
- `zones/consumer.properties` configures the live-ops dashboard's consumer, which runs in zone-a. `quest` runs that consumer itself and counts which broker served every byte it read.

```bash
# Racks the brokers report, and where each partition's replicas are
kubectl -n kafka exec zones-0 -- /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | grep rack
kubectl -n kafka exec zones-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic game.events
# A node's full configuration, with your file at the end
kubectl -n kafka exec zones-1 -- tail -5 /tmp/server.properties
```

### 🗺️ L4-6 Zones, racks, and the bill

- **Rack-aware placement.** With `broker.rack` set, a new topic's replicas go to different racks round-robin. With six brokers in three zones, RF 3 puts one replica in each zone; without racks, two can land in the same zone, and that zone's outage takes two of three replicas, below `min.insync.replicas=2`. Replica assignments you write by hand (as in L4-2) and reassignments must keep the rule themselves; Cruise Control's rack-aware goal (Act 5) does.
- **The controller quorum.** KRaft needs a majority of controllers. Three controllers in three zones keep a majority when one zone fails. With two zones, one of them holds two controllers, and losing it stops the quorum.
- **What still crosses zones.** Producers write to leaders, and every write is replicated to the two other zones. Follower fetching only fixes reads. Diskless topics ([KIP-1150](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1150%3A+Diskless+Topics), Act 5) replace broker replication with object storage, which zones share.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What we chose:** replication factor 3, `min.insync.replicas=2`, unclean leader election off, and producers with `acks=all` that retry until acknowledged.

| Option | Durability | Availability | When it is the right choice |
|---|---|---|---|
| RF 3, min ISR 2, unclean off (our choice) | An acknowledged write survives any single broker loss | Writes stop when 2 of 3 brokers are down | Payments, orders, anything you reconcile |
| RF 3, min ISR 1 | Acknowledged writes can exist on one copy | Writes continue with 1 broker | Logs and metrics where a gap is acceptable |
| Unclean election on | Acknowledged writes can be dropped on failover | Partitions come back faster | Availability matters more than completeness |
| RF 3 across 3 availability zones (rack awareness) | Survives losing a whole zone | Same as above | Production clusters in the cloud |
| Follower fetching (`client.rack`, rack-aware replica selector) | Unchanged | Unchanged; reads lag the leader slightly | Consumers in several zones, where cross-zone traffic is billed |

**In production today:** RF 3 with `min.insync.replicas=2` is the common default for important topics, replicas are spread across availability zones with rack awareness, and unclean election stays off (it has been off by default since Kafka 0.11).

## What changed since the book

- **KRaft.** Leader election is done by the KRaft controller quorum, not by a ZooKeeper-based controller. Brokers that stop heartbeating are **fenced** after `broker.session.timeout.ms` and removed from the ISR.
- **Eligible Leader Replicas ([KIP-966](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas)).** Kafka 4 remembers replicas that left the ISR while it was below `min.insync.replicas` (the ELR): they still hold every acknowledged record, so the controller can elect one of them safely instead of going offline or electing an unclean leader. A broker that **crashes** is dropped from the ELR when it restarts, because a crash can lose unflushed data. That is why this boss crashes broker 2 instead of freezing it: frozen, it would stay eligible and come back as a safe leader. Compare this with chapter 7's description of unclean election.
- **Tiered storage (KIP-405)** moves old segments to object storage. Act 5 covers it.
- **Follower fetching (KIP-392, Kafka 2.4)** came after the book's first edition and is a standard cost control in the cloud: consumers read from the replica in their own zone.

## Official docs

- [Replication design](https://kafka.apache.org/documentation/#replication)
- [Topic configs: min.insync.replicas, unclean.leader.election.enable](https://kafka.apache.org/documentation/#topicconfigs)
- [Increasing the replication factor](https://kafka.apache.org/documentation/#basic_ops_increase_replication_factor)
- [Broker configs: broker.rack, replica.selector.class](https://kafka.apache.org/documentation/#brokerconfigs) and [consumer configs: client.rack](https://kafka.apache.org/documentation/#consumerconfigs)
- [KIP-392: Fetch from the closest replica](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica)
- [KIP-966: Eligible Leader Replicas](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas)
