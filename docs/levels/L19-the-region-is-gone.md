# L19 · The Region Is Gone

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 10, "Cross-Cluster Data Mirroring", then Strimzi's [MirrorMaker 2](https://strimzi.io/docs/operators/latest/deploying#con-mirrormaker-str)<br>
> 🎯 Quests: [L19-1](../quests/L19-1.md) 🟢 · [L19-2](../quests/L19-2.md) 🔵 · [L19-3](../quests/L19-3.md) 🗺️ · [L19-4](../quests/L19-4.md) 💀 · [L19-5](../quests/L19-5.md) 🧠 · [L19-6](../quests/L19-6.md) 💀 · [L19-7](../quests/L19-7.md) 🗺️<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

A cloud region goes dark on a Saturday night, taking the studio cluster with it. The game servers in other regions can reconnect within minutes, but only if a copy of the data is waiting for them, and live-ops can resume only if it knows where it stopped.

The studio gets a disaster recovery cluster in another region and a MirrorMaker 2 to keep it current. Your job is to make the failover boring.

## The lab: the DR cluster

`make dr` (quest starts it for this level) creates a second Kafka cluster, `dr`, managed by the same Strimzi operator:

- one node, which is both controller and broker, with its data in memory;
- `localhost:30192` from this machine, and `dr-kafka-bootstrap:9092` inside the cluster.

MirrorMaker 2 is yours to deploy: `mirror.yaml` is a `KafkaMirrorMaker2` resource.

quest's failover run goes like this:

1. quest applies your file and waits for it.
2. The game servers write `game.events` on the studio cluster, and quest's live-ops consumer (group `live-ops`) reads it and commits.
3. The region disappears. quest stops everything on the studio cluster, waits 30 s, and removes MirrorMaker.
4. live-ops starts on the DR cluster with the same topic and group.

## Core ideas

### 1. MirrorMaker 2 is Kafka Connect

Three connectors run on a Connect cluster next to the target:

- **MirrorSourceConnector** copies records, topic configs, and ACLs, and records **offset syncs** (an upstream offset matching a downstream offset).
- **MirrorCheckpointConnector** translates consumer group offsets into `<source>.checkpoints.internal`, and optionally into the target's groups.
- **MirrorHeartbeatConnector** emits heartbeats that prove the link works.

![MirrorSource carries records, topic settings, and offset pairs. MirrorCheckpoint carries each group's place in DR's offsets. MirrorHeartbeat says that the link is alive. Without checkpoints the events are in DR but a group's place is not.](../figures/l19-connectors.svg)

1. The source connector copies the records and the topics' settings, and notes which offsets belong together.
2. The checkpoint connector uses these pairs to say where each consumer group is, in the other cluster's offsets.
3. The heartbeat connector writes a sign of life. If it stops, the link is broken, even if no events are being sent.
4. Without checkpoints every event is on the DR cluster, and still no group knows where to go on.

### 2. Names

`DefaultReplicationPolicy` names the copy `studio.game.events`, so that two-way mirroring cannot loop and consumers can tell copies apart. `IdentityReplicationPolicy` keeps `game.events`, which is simpler for one-way DR.

![With default names the copy is called studio.game.events and stays in DR. With the same name in both directions the copy in DR looks like an original, goes back to the studio, and every event is there twice.](../figures/l19-names.svg)

1. The default name says where the topic comes from. The mirror in the other direction sees that this is the studio's own topic, and leaves it alone.
2. With the same name on both sides, nothing tells the copy from DR's own events.
3. The mirror in the other direction copies it back. The studio has every event twice, and the next round has begun.

### 3. Offsets are per cluster

The same record can have a different offset on each cluster, because of retention, transaction markers, or mirroring starting late. Committed offsets must be translated, and translation rounds back to the last sync: a failover may reprocess, but never skips.

![Studio offsets 100 to 104 are DR offsets 40 to 44, but MirrorMaker 2 recorded only the pair 100 and 40. The group committed 104, so after the failover it starts at 41 and processes 41 to 43 again.](../figures/l19-offsets.svg)

1. MirrorMaker 2 records a pair from time to time: studio offset 100 is DR offset 40.
2. live-ops processes 101, 102, and 103, and commits 104 on the studio cluster.
3. To translate 104, MirrorMaker 2 looks for the last pair before it. It knows 100 and 40, and nothing newer.
4. The studio's region is lost, and live-ops starts on the DR cluster.
5. Its translated offset is 41, right after the known pair: the only place that is certainly not too far.
6. It processes 41, 42, and 43 again. They are the studio's 101 to 103. Nothing is skipped.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L19-1 Two clusters

```bash
make dr
kubectl -n kafka apply -f levels/L19-the-region-is-gone/mirror.yaml
kubectl -n kafka wait kafkamirrormaker2/studio-to-dr --for=condition=Ready --timeout=300s
kubectl -n kafka exec dr-node-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep -v "^_"
```

### 🗺️ L19-3 Other ways across

- **Cluster linking** (Confluent) and KIP-1279 (a proposal for Apache Kafka) replicate the log byte for byte: offsets stay identical, so there is nothing to translate.
- **Stretched clusters** span three zones or regions with `acks=all`: RPO 0, but every write pays the cross-region round trip, and the KRaft quorum must survive a region loss.
- **Active-active** runs producers in both regions with two-way mirroring and prefixed topics. Consumers read both.

### 💀 L19-4 Carry on where you stopped

Check the group on the DR cluster after a run:

```bash
kubectl -n kafka exec dr-node-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group live-ops
kubectl -n kafka exec dr-node-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic studio.checkpoints.internal --from-beginning --max-messages 5 \
  --formatter org.apache.kafka.connect.mirror.formatters.CheckpointFormatter
```

### 💀 L19-6 Both regions live

Failover keeps one region idle until disaster. **Active-active** serves players from both: each region's game servers write `game.events` to their own cluster, and two MirrorMaker 2 resources copy each region to the other. `active-active.yaml` holds both, one per direction (a `KafkaMirrorMaker2` has one target cluster, so two directions need two resources).

quest plays both regions' game servers at once. Ten seconds in, the studio's region drops off the network (its brokers freeze) for 20 seconds, then comes back. At the end, each region must hold every event of both regions exactly once, counting its own `game.events` and the other region's copy (quest reads committed records only). quest removes your MirrorMaker 2 resources after grading.

Two things break "exactly once" here: names (a copy that looks like an original crosses back) and restarts (a MirrorMaker task that restarts copies again what it sent since its last offset commit). Connect's exactly-once source support ([KIP-618](https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors)) commits the copied records and the source offsets in one transaction.

```bash
# Both regions' topics while it runs (how many game.events-like topics, how many records?)
kubectl -n kafka exec studio-broker-0 -- bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic-partitions '.*game\.events' | awk -F: '{s[$1]+=$3} END {for (t in s) print t, s[t]}'
kubectl -n kafka exec dr-node-0 -- bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic-partitions '.*game\.events' | awk -F: '{s[$1]+=$3} END {for (t in s) print t, s[t]}'
```

### 🗺️ L19-7 Coming home

The region is back after L19-4's one-way failover. The studio cluster's `game.events` stops where the region died; the DR cluster's has that, plus everything written since. Failing back is a second failover, in the other direction, planned instead of forced:

1. **A clean target.** Mirroring DR back with identity naming appends DR's whole `game.events` (including every event that came from the studio) to the studio's old one: every old event twice. Empty or recreate the studio's topic first, or mirror into a new topic.
2. **Reverse mirror and catch up.** A `KafkaMirrorMaker2` targeting the studio, with checkpoints, so that groups' offsets translate back.
3. **Quiet the writers.** Stop producers in DR, wait until the reverse mirror's lag is zero.
4. **Move clients back.** Producers first, then consumers with their translated offsets.
5. **Restore the forward mirror** (studio to DR) and remove the reverse one.

With active-active mirroring (L19-6) there is nothing to reverse: both regions already hold everything, and clients just move back.

## Inspect and change settings

MirrorMaker 2 runs as connectors on its own Connect cluster. Strimzi reports their state in the resource's status:

```bash
kubectl -n kafka get kafkamirrormaker2 studio-to-dr -o jsonpath='{.status.connectors}' | jq '.[] | {name, state: .connector.state}'
kubectl -n kafka get kafkamirrormaker2 studio-to-dr -o jsonpath='{.status.conditions}' | jq .
kubectl -n kafka exec dr-node-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Change connector settings in `mirror.yaml` and apply it: Strimzi updates the connectors. The source connector's settings go under `mirrors[].sourceConnector.config`, the checkpoint connector's under `checkpointConnector.config`. A setting in the wrong one is accepted and ignored, so check the [MirrorMaker 2 configs](https://kafka.apache.org/documentation/#mirrormakerconfigs) for which connector reads it.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Why not copy `__consumer_offsets`?** Offsets on the source mean nothing on the target. Only translation makes them valid.
- **Exactly-once mirroring:** MirrorMaker 2 can run with Connect's exactly-once source support (KIP-618), so the copy has no duplicates after a task restart.
- **Clients and DNS:** failover also means pointing clients at the other cluster. A bootstrap DNS name you can switch, or client config from a service registry, keeps RTO short.

## What changed since the book

The book covers MirrorMaker 2 as new, alongside Confluent Replicator and uReplicator. Since then, operators like Strimzi deploy MirrorMaker 2 as one resource, offset translation was made conservative so that it never skips (Kafka 3.5), and byte-for-byte replication is becoming available outside Confluent.

## Official docs

- MirrorMaker 2 (geo-replication): <https://kafka.apache.org/documentation/#georeplication>
- Strimzi KafkaMirrorMaker2: <https://strimzi.io/docs/operators/latest/configuring#type-KafkaMirrorMaker2-reference>
- KIP-382 (MirrorMaker 2): <https://cwiki.apache.org/confluence/display/KAFKA/KIP-382%3A+MirrorMaker+2.0>
- KIP-618 (exactly-once source connectors): <https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors>
