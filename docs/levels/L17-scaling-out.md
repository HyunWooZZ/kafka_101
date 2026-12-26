# L17 · Scaling Out

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 12, "Administering Kafka" (partition management and reassignment), then Strimzi's [Cruise Control for cluster rebalancing](https://strimzi.io/docs/operators/latest/deploying#cruise-control-concepts-str)<br>
> 🎯 Quests: [L17-1](../quests/L17-1.md) 🟢 · [L17-2](../quests/L17-2.md) 🔵 · [L17-3](../quests/L17-3.md) 🗺️ · [L17-4](../quests/L17-4.md) 💀 · [L17-5](../quests/L17-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

A season launch triples the traffic, and the studio adds a fourth broker. A week later the dashboards show it idle: it joined empty, and all existing partitions still live on the first three. After the season ends, finance asks to remove it again, and Strimzi refuses.

Both are the same job: moving replicas between brokers while the game keeps writing. Cruise Control plans the moves, and Strimzi's `KafkaRebalance` resource lets you review and approve them.

## The lab: Cruise Control

`make cruise-control` (quest starts it for this level) changes the Kafka cluster once; the brokers restart for Cruise Control's metrics reporter. It:

- deploys Cruise Control, which samples load every 15 seconds into 30-second windows (instead of the default five-minute samples), so that proposals come within a minute, not hours;
- gets broker 4 ready to join: its node ID in the broker pool and its external NodePort, `localhost:30089`.

quest adds and removes broker 4 by setting the `broker` KafkaNodePool's `replicas`.

## Core ideas

### 1. Replicas stay where they are created

A new broker receives only partitions created after it joins. Moving an existing replica is a **reassignment**: the new replica fetches the whole log, joins the ISR, leadership moves if needed, and the old replica is deleted.

![Timeline: broker 4 copies a partition's log from broker 1 while producers write. The copy uses disk and network. Then broker 4 joins the ISR, becomes leader, and the old replica on broker 1 is deleted last.](../figures/l17-move.svg)

1. The new replica on broker 4 starts to copy the whole log, while producers go on writing. This is the expensive part: the copy uses the same disks and network as they do.
2. It has caught up and joins the ISR. The partition has one replica more than before.
3. If the old replica was the leader, the new one takes over.
4. Only now is the old replica deleted. The partition never has fewer copies than before.

### 2. Cruise Control: load, goals, proposals

Cruise Control models each broker's load (disk, network in and out, CPU, replicas, leaders) and searches for moves that satisfy an ordered list of **goals**. Hard goals (rack awareness, capacity) must hold, and soft goals (distribution) are optimized. A `KafkaRebalance` asks for a proposal in a **mode**: `full`, `add-brokers`, or `remove-brokers`. Strimzi shows the proposal, waits for approval (`strimzi.io/rebalance=approve`), and executes it.

![Timeline: you apply a KafkaRebalance, Cruise Control computes a plan, and Strimzi shows it as ProposalReady. Replicas move only after you approve. Without the approval nothing ever moves.](../figures/l17-approval.svg)

1. You apply a `KafkaRebalance` with a mode. Strimzi hands it to Cruise Control.
2. Cruise Control compares the load with the goals and plans the moves. Strimzi shows the plan in the resource: `ProposalReady`.
3. You read the plan and approve it.
4. Only now do replicas move.
5. Without the approval the plan stays a plan. A resource that says `ProposalReady` is not a finished rebalance.

### 3. Throttles keep producers fast

Copying logs competes with producers and followers for network and disk. `replicationThrottle` (bytes/s) and `concurrentPartitionMovementsPerBroker` bound the move: too loose and producer latency rises, too tight and the move never finishes.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L17-1 Where do the replicas live?

```bash
make cruise-control
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic __consumer_offsets | head -5
kubectl -n kafka apply -f levels/L17-scaling-out/rebalance/add-broker.yaml
kubectl -n kafka get kafkarebalance add-broker -o jsonpath='{.status.optimizationResult}'; echo
kubectl -n kafka delete kafkarebalance add-broker      # a proposal only moves data once approved
```

### 🗺️ L17-3 What changes without a restart

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type brokers --entity-default --alter --add-config log.retention.ms=86400000
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type brokers --entity-name 0 --describe --all | grep -i "num.io.threads\|log.retention.ms"
```

Try a few settings from the [broker config list](https://kafka.apache.org/documentation/#brokerconfigs) and note their "Update Mode": read-only, per-broker, or cluster-wide.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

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
