# L3 · The Dashboard Lies

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 4 "Kafka Consumers: Reading Data from Kafka"
> 🎯 Quests: L3-1 🟢 · L3-2 🔵 · L3-3 💀 · L3-4 🧠
> 📜 SLA and SLOs: see `quest show L3-2` and [how grading works](../slo.md)

## The story

Your fixed shipper from L2 now gets every event into Kafka. But the live-ops team watches a dashboard fed by a *consumer*, and it is wrong in two ways: some purchases are counted twice, and during busy hours it falls minutes behind. The consumer was written by the same previous owner. Its documentation: *"One consumer per pod, autocommit on. Works on my machine."*

The dashboard is the `player_stats` table in PostgreSQL:

| column | meaning |
|---|---|
| `player_id` | primary key |
| `purchases`, `spent` | number of purchases and their total amount |
| `matches`, `wins` | finished matches and how many were won |

The referee reads every event in the topic, works out what each player's row should be (each `event_id` once), and compares.

## Core ideas

### 1. A group splits partitions, not records

```
game.events:  P0  P1  P2  P3  P4  P5
group "dashboard":
  instance 0 ── P0 P1
  instance 1 ── P2 P3
  instance 2 ── P4 P5
```

Each partition is read by exactly one member of the group. Order is guaranteed only inside a partition. So:

- A group can use at most as many members as there are partitions. Extra members wait as standbys.
- Within one instance you can process **different partitions in parallel**, but records of **one partition in order**.

### 2. The offset you commit is a promise

The committed offset says "everything before this is done". When a member dies, the next owner of its partitions starts from the last committed offset.

| You commit... | A crash then means | Name |
|---|---|---|
| before processing | records committed but not processed are **lost** | at-most-once |
| after processing | records processed but not committed are **read again** | at-least-once |
| atomically with the results | nothing lost, nothing repeated | exactly-once |

Autocommit commits in the background on a timer. Whether that is "before" or "after" processing depends on how your code is structured, which is exactly why it surprises people.

Lag is measured from committed offsets, so committing early also makes lag **lie**: a consumer that commits before processing shows almost no lag while the work is still queued in memory, and losing that memory loses the work.

### 3. At-least-once everywhere means idempotent consumers

The game servers also deliver at least once, so the same `event_id` can appear twice in the topic. Re-reading after a crash adds more repeats. A consumer whose effect is *"add 1"* must remember which events it already applied, **in the same transaction as the effect**. Otherwise a crash between the two leaves them inconsistent.

### 4. Rebalances and dead members

A member that stops heartbeating keeps its partitions until its **session timeout** expires (45 s by default). Meanwhile nobody reads them and lag grows. Two tools:

- **Static membership** (`group.instance.id`, KIP-345): a restarted member with the same instance ID gets its partitions back immediately, without a rebalance.
- **Shorter session timeout**: dead members are detected sooner, at the risk of kicking out members that are only slow.

## Quests

### 🟢 L3-1 Who reads which partition

Write **L3-1 Prediction** first. Then, in one terminal, create the topic and start some traffic:

```bash
kubectl -n kafka exec studio-dual-role-0 -- bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic game.events --partitions 6 --replication-factor 3

loggen -brokers localhost:30093,localhost:30094,localhost:30095 -topic game.events \
  -dials '{"rate":200,"schema_version":1}'
```

In other terminals, start consumers with different instance numbers:

```bash
go run ./levels/L3-the-dashboard-lies/consumer -instance 0
go run ./levels/L3-the-dashboard-lies/consumer -instance 1   # and so on
```

After each change, look at the assignment:

```bash
kubectl -n kafka exec studio-dual-role-0 -- bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group dashboard --members --verbose
```

Try 1, 3, and 7 instances, and record what you see under **L3-1 Observation**.

### 🔵 L3-2 Make the dashboard honest

Two instances, Event Night traffic, about 2% of events delivered twice by the game servers. Fill in the `TODO(L3-2)` items in `levels/L3-the-dashboard-lies/consumer/main.go`.

### 💀 L3-3 Rolling restart at peak

Three instances. One is killed, comes back with a backlog, and is killed again while it is still catching up, like a pod in a crash loop; then another one is killed. This one is about the `TODO(L3-3)`: when offsets are committed, and how fast the group recovers from a dead member.

### 🧠 L3-4 Interview prep

Three questions in `NOTES.md`.

## Why this way? / Other options

**What we chose:** per-partition parallel processing, idempotent writes (an applied-events table updated in the same transaction as the stats), manual commits after processing, rebalances blocked while a poll is processed, and static membership.

Several instances start at the same moment, and PostgreSQL can fail concurrent `CREATE TABLE IF NOT EXISTS` statements. Create your own tables with `studio.EnsureSchema`, which runs them one instance at a time.

| Option | What you get | What it costs | When it is the right choice |
|---|---|---|---|
| At-least-once + idempotent writes (our choice) | Simple, robust, works with any store that has transactions | A deduplication table that grows (expire old IDs) | Most consumers that write to a database |
| Offsets stored in the database with the results | Exactly-once into the database, no dedup table | You manage offsets yourself and seek on assignment | One database is the only sink |
| Kafka transactions (L5) | Exactly-once from Kafka to Kafka | Only covers Kafka outputs | Stream processing between topics |
| Autocommit with synchronous processing | Least code | Correct only if every record finishes before the next poll | Simple, idempotent, low-stakes consumers |
| More partitions | More parallelism across instances | Changes which partition a key goes to; more overhead | Planned capacity growth, not a quick fix |

**In production today:** at-least-once with idempotent sinks is the norm, lag is alerted on in **time** rather than records, and static membership plus the new consumer protocol (KIP-848) keep rolling deploys from stalling the group.

## What changed since the book

- **New consumer group protocol (KIP-848):** generally available since Kafka 4.0. The group coordinator on the broker computes assignments and moves only the partitions that need to move, instead of every member stopping to rejoin. In franz-go it is `kgo.ServerSideBalancer()`; the Java client uses `group.protocol=consumer`.
- **Cooperative rebalancing** (KIP-429) became the common default for the classic protocol; franz-go uses the cooperative-sticky balancer by default.
- **Share groups (KIP-932):** Kafka 4.2 added queue-style consumption where several consumers share one partition. That is Act 2; the dashboard needs per-player order, so it stays a consumer group.

## Official docs

- [Apache Kafka consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
- [franz-go group options](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#GroupOpt)
- [KIP-345: static membership](https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances)
- [KIP-848: the next generation of the consumer rebalance protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [PostgreSQL INSERT ... ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html#SQL-ON-CONFLICT)
