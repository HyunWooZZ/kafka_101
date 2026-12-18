# L17 · Scaling Out

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 12, "Administering Kafka" (partition management and reassignment), then Strimzi's [Cruise Control for cluster rebalancing](https://strimzi.io/docs/operators/latest/deploying#cruise-control-concepts-str)
> 🎯 Quests: L17-1 🟢 · L17-2 🔵 · L17-3 🗺️ · L17-4 💀 · L17-5 🧠
> 📜 SLA and SLOs: see `quest show L17-2` and [how grading works](../slo.md)

## The story

A season launch triples the traffic, and the studio adds a fourth broker. A week later the dashboards show it idle: it joined empty, and all existing partitions still live on the first three. After the season ends, finance asks to remove it again, and Strimzi refuses.

Both are the same job: moving replicas between brokers while the game keeps writing. Cruise Control plans the moves, and Strimzi's `KafkaRebalance` resource lets you review and approve them.

## The lab: Cruise Control

`make cruise-control` (quest starts it for this level) changes the Kafka cluster once; the brokers restart for Cruise Control's metrics reporter. It:

- deploys Cruise Control, which samples load every 15 seconds into 15-second windows (instead of the default five-minute samples), so that proposals come within a minute, not hours;
- gets broker 4 ready to join: its node ID in the broker pool and its external NodePort, `localhost:30089`.

quest adds and removes broker 4 by setting the `broker` KafkaNodePool's `replicas`.

## Core ideas

### 1. Replicas stay where they are created

A new broker receives only partitions created after it joins. Moving an existing replica is a **reassignment**: the new replica fetches the whole log, joins the ISR, leadership moves if needed, and the old replica is deleted.

### 2. Cruise Control: load, goals, proposals

Cruise Control models each broker's load (disk, network in and out, CPU, replicas, leaders) and searches for moves that satisfy an ordered list of **goals**. Hard goals (rack awareness, capacity) must hold, and soft goals (distribution) are optimized. A `KafkaRebalance` asks for a proposal in a **mode**: `full`, `add-brokers`, or `remove-brokers`. Strimzi shows the proposal, waits for approval (`strimzi.io/rebalance=approve`), and executes it.

### 3. Throttles keep producers fast

Copying logs competes with producers and followers for network and disk. `replicationThrottle` (bytes/s) and `concurrentPartitionMovementsPerBroker` bound the move: too loose and producer latency rises, too tight and the move never finishes.

## Quests

### 🟢 L17-1 Where do the replicas live?

```bash
make cruise-control
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic __consumer_offsets | head -5
kubectl -n kafka apply -f levels/L17-scaling-out/rebalance/add-broker.yaml
kubectl -n kafka get kafkarebalance add-broker -o jsonpath='{.status.optimizationResult}'; echo
kubectl -n kafka delete kafkarebalance add-broker      # a proposal only moves data once approved
```

### 🔵 L17-2 The empty broker

Fix `rebalance/add-broker.yaml`. quest starts traffic, adds broker 4, applies your file, approves the proposal, and waits for the moves. It then checks broker 4's share of all replicas and that no event was lost or duplicated.

### 🗺️ L17-3 What changes without a restart

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type brokers --entity-default --alter --add-config log.retention.ms=86400000
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type brokers --entity-name 0 --describe --all | grep -i "num.io.threads\|log.retention.ms"
```

Try a few settings from the [broker config list](https://kafka.apache.org/documentation/#brokerconfigs) and note their "Update Mode": read-only, per-broker, or cluster-wide.

### 💀 L17-4 Scaling in

Broker 4 holds a share of `game.events`. quest starts traffic, applies `rebalance/remove-broker.yaml`, approves, waits, and scales the pool down to three. If broker 4 still holds replicas, Strimzi keeps it and says why in the Kafka resource's status.

### 🧠 L17-5 Interview prep

Answer the quiz in `NOTES.md`, then read the next section.

## Why this way? / Other options

- **By hand:** `kafka-reassign-partitions.sh` with a JSON plan and `--throttle` does the same moves without a model. It is fine for a few partitions and painful for a cluster.
- **Self-healing:** Cruise Control can detect broker failures and goal violations and fix them on its own. Strimzi also has an auto-rebalance on scale up and down.
- **Tiered and diskless storage** (L18) shrink what a move has to copy: with most data in object storage, a reassignment moves only the local tail.

## What changed since the book

The book's chapter 12 reassigns partitions with the command-line tool. Since then, Cruise Control became the standard planner, operators like Strimzi wrapped it in resources with approval, and KRaft made metadata changes during moves faster.

## Official docs

- Strimzi Cruise Control and KafkaRebalance: <https://strimzi.io/docs/operators/latest/deploying#cruise-control-concepts-str>
- Kafka partition reassignment: <https://kafka.apache.org/documentation/#basic_ops_cluster_expansion>
- Dynamic broker configs: <https://kafka.apache.org/documentation/#dynamicbrokerconfigs>
- Cruise Control goals: <https://github.com/linkedin/cruise-control/wiki/Pluggable-Components#goals>
