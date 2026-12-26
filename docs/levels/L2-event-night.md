# L2 · Event Night

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 3 "Kafka Producers"<br>
> 🎯 Quests: [L2-1](../quests/L2-1.md) 🟢 · [L2-2](../quests/L2-2.md) 🔵 · [L2-3](../quests/L2-3.md) 💀 · [L2-4](../quests/L2-4.md) 🧠 · [L2-5](../quests/L2-5.md) 🔵<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Partition Studio runs a weekend in-game event, "Event Night". Traffic triples, and the next morning the live-ops team reports missing purchase events. Player rewards and payment settlement are wrong. The program that ships game events into Kafka was written by an engineer who has since left. Its only documentation is a comment: *"Had to be fast, so I turned acks and timeouts down and made batches big. Losing a few now and then is unavoidable."*

Your job: prove that losing events is *not* unavoidable.

## Core ideas

### 1. `send` means "queued", not "sent"

![Two timelines. When the program waits, send returns at once, the batch goes to the leader later, and the callback says it arrived. When the program ends first, the client buffer is lost and the broker never sees the record.](../figures/l2-send.svg)

1. `send()` puts the record in the client's buffer and returns at once. Nothing has left your program yet.
2. Later the client sends a whole batch. The leader writes it, and the followers copy it, depending on `acks`.
3. Your callback runs. Only now do you know that the record arrived, or that it failed.
4. The same `send()`, but `main()` ends right after it.
5. The buffer dies with the program. The broker never sees the record, and nobody reports an error.

`send` puts the record in a buffer and returns at once. The client groups records into **batches per partition**, sends them, and calls your callback when the broker answers. Until the callback fires, nothing is guaranteed. If your program exits first, or closes the producer without waiting, the records still in the buffer are gone.

### 2. `acks`: when does a write count as successful?

| `acks` | Acknowledged when | If the leader dies right after the ack |
|---|---|---|
| `0` | The client sent it | May be lost, and you never know |
| `1` | The leader wrote it | Lost if followers had not copied it yet |
| `all` | Every **in-sync replica** has it | Survives, as long as `min.insync.replicas` ≥ 2 |

![Two timelines. With acks=1 the producer gets its ack before the follower has copied record 7, the leader crashes, and the new leader does not have it. With acks=all the ack comes after the copy, so the new leader has record 7.](../figures/l2-acks.svg)

1. The producer sends record 7, and the leader writes it.
2. With `acks=1` the leader answers at once. The followers have not copied the record yet.
3. The leader crashes. A follower becomes leader without record 7: acknowledged, and lost.
4. With `acks=all` the leader writes the record and waits for the in-sync followers.
5. The ack comes only after they have copied it.
6. The same crash loses nothing: the new leader has record 7.

`acks=all` is only as strong as the topic's `min.insync.replicas`. With RF=3 and `min.insync.replicas=2`, one broker can die and every acknowledged record is still on at least one other broker.

### 3. Retries create duplicates, unless the producer is idempotent

When a request succeeds but the response is lost (the leader dies at the wrong moment), the client retries and the record is written twice. An **idempotent producer** attaches a producer ID and a sequence number to every batch, and the broker drops batches it has already seen.

![Two timelines in which the ack of a written batch is lost and the producer sends it again. Without idempotence the leader writes it twice. With idempotence it recognizes batch number 7 and only answers.](../figures/l2-retry.svg)

1. The producer sends a batch, and the leader writes it. The ack gets lost on the way back.
2. The producer cannot tell a lost ack from a lost batch, so it sends the batch again.
3. The leader sees a new batch and writes the same records a second time.
4. An idempotent producer numbers its batches. The leader writes number 7, and again the ack is lost.
5. The producer sends number 7 again.
6. The leader has number 7 already. It answers and writes nothing.

### 4. Giving up is a setting too

A **delivery timeout** is how long the client keeps retrying a record before failing it. Leader election after a crash takes seconds. A timeout shorter than that turns a short outage into permanent loss.

### 5. Batching trades latency for throughput

`linger.ms` waits a little so batches fill up. Fewer, bigger requests mean higher throughput and better compression, but each record waits a bit longer. Your latency SLO decides how long you can afford to wait.

### 6. A key is a promise about order

Records with the same key go to the same partition (the default partitioner hashes the key), and a partition keeps its order. So a key promises "these stay in order", and the price is that one partition, on one broker, read by one consumer of a group, carries all of them.

That is cheap while no key is big. If one key makes a third of the traffic, its partition gets at least a third, with 6 partitions or with 600: a **hot partition**. Adding partitions, brokers, or consumers spreads the other keys and leaves this one where it is.

What helps is a smaller promise. Ask what the readers really need in order, and use the smallest unit that covers it:

| Key | Keeps in order | Largest unit |
|---|---|---|
| none | nothing | one batch |
| the player | everything a player ever does | grows without limit |
| a session, an order, a match | what belongs together | small, and there are many |
| the player plus a random suffix (salting) | nothing across suffixes | as small as you choose |

![With the player as key, one star fills partition 1. With twice the partitions the star's part stays in one piece. With a smaller unit as key, such as a session, all partitions are even.](../figures/l2-hot-key.svg)

1. All events of the star have one key, so they are in one partition, and one consumer has to read all of them.
2. More partitions spread the other players. The star's events still have one key and stay in one piece.
3. A smaller unit splits the star's events over all partitions. The price: only events of the same unit are in order.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L2-1 Feel batching and compression

Write your prediction in `NOTES.md` under **L2-1 Prediction** first. Then create a test topic and measure. These commands run the tools that ship inside the broker pod:

```bash
kubectl -n kafka exec -it studio-broker-0 -- bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic perf --partitions 6 --replication-factor 3

kubectl -n kafka exec -it studio-broker-0 -- bin/kafka-producer-perf-test.sh \
  --topic perf --num-records 200000 --record-size 1024 --throughput -1 \
  --bootstrap-server localhost:9092 --command-property acks=all linger.ms=0 compression.type=none
```

Repeat with `linger.ms` = 0, 5, 50 and `compression.type` = none, lz4, zstd. Put the results table under **L2-1 Observation**, then run `quest check L2-1`.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What we chose:** `acks=all` + idempotent producer + `min.insync.replicas=2` on the topic + no short delivery timeout + flush before exit + a non-zero exit code when anything failed.

| Option | What you get | What it costs | When it is the right choice |
|---|---|---|---|
| `acks=all` + idempotence (our choice) | No loss of acknowledged records, no duplicates from retries | A few ms more latency per request | Payments, orders, anything you reconcile |
| `acks=1` | Lower latency | Loses recently acknowledged records when a leader crashes | Metrics or logs where a small gap is acceptable |
| `acks=0` | Lowest latency, highest throughput | Silent loss | Almost never; high-volume telemetry at most |
| Store-and-forward (write to local disk first, ship later) | Survives the producer process crashing too | Disk, complexity, more latency | Edge devices, unreliable networks |
| Transactional producer (L5) | Atomic writes across partitions, exactly-once with Kafka Streams/Flink | More coordination, more latency | Consume-transform-produce pipelines |

**In production today:** most teams keep the client defaults (since Kafka 3.0 they are `acks=all` and idempotence on) and set `min.insync.replicas=2` with replication factor 3.

## What changed since the book

- **Defaults:** since Kafka 3.0 ([KIP-679](https://cwiki.apache.org/confluence/display/KAFKA/KIP-679%3A+Producer+will+enable+the+strongest+delivery+guarantee+by+default)) producers default to `acks=all` and `enable.idempotence=true`. The previous owner had to turn safety *off* on purpose.
- **Partitioning:** records without a key use the sticky partitioner ([KIP-480](https://cwiki.apache.org/confluence/display/KAFKA/KIP-480%3A+Sticky+Partitioner), improved by [KIP-794](https://cwiki.apache.org/confluence/display/KAFKA/KIP-794%3A+Strictly+Uniform+Sticky+Partitioner)), which fills one batch at a time instead of round-robin per record.
- **No ZooKeeper:** the cluster runs in KRaft mode. Leader election is handled by the controller quorum.

## Official docs

- [Apache Kafka producer configs](https://kafka.apache.org/documentation/#producerconfigs)
- [`KafkaProducer` Javadoc](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html): `send`, `flush`, `close`
- [Strimzi: configuring Kafka](https://strimzi.io/docs/operators/latest/deploying)
