# L3 · The Dashboard Lies

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 4 "Kafka Consumers: Reading Data from Kafka"
> 🎯 Quests: L3-1 🟢 · L3-2 🔵 · L3-3 💀 · L3-4 🔵 · L3-5 🗺️ · L3-6 🧠 · L3-7 🔵
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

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
- Within one instance you can always process **different partitions in parallel**. Inside one partition, keep the order **where it matters**: here, between events of the same player.

There are many ways to do that: a pool of threads, queues with workers, batches. Whatever you build, be able to answer:

1. Which events can now be applied out of order, and does it matter?
2. How do you know that a record is finished? (L3-3 builds on this.)
3. What happens when one worker fails?
4. What stops work from piling up in memory?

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

If you need a table for that, create it with `Database.ensureSchema`: several instances start at the same moment, PostgreSQL can fail concurrent `CREATE TABLE IF NOT EXISTS` statements, and `ensureSchema` runs them one instance at a time.

### 4. Rebalances and dead members

A member that stops heartbeating keeps its partitions until its **session timeout** expires (45 s by default). Meanwhile nobody reads them and lag grows. Two tools:

- **Static membership** (`group.instance.id`, KIP-345): a restarted member with the same instance ID gets its partitions back immediately, without a rebalance.
- **Shorter session timeout**: dead members are detected sooner, at the risk of kicking out members that are only slow.

With the new consumer protocol (KIP-848, L3-5) the session timeout is a **broker** setting (`group.consumer.session.timeout.ms`, 45 s by default), so an instance that dies keeps its partitions that long.

### 5. Growing a topic moves keys

A key's partition is `hash(key) mod partitions`. Grow `game.events` from 6 to 12 partitions and about half of the players move to a new partition. Their **older** events stay in the old partition; their **newer** events go to the new one, once the producers refresh metadata. The two partitions are consumed independently, so a player's events can now be applied out of order:

```
player p42 moves from partition 3 to partition 9
  partition 3: [login, match_start]   ← still waiting behind a backlog
  partition 9: [match_end, logout]    ← consumed first
  last write wins → player_status says in_match, but p42 logged out
```

Counting (`player_stats`) does not care about order; a "latest state" table (`player_status`) does. Two more things change when a topic grows:

- **Discovery.** Clients learn about new partitions only when they refresh metadata (`metadata.max.age.ms`, 5 minutes by default). Until then, a classic consumer group does not read them at all.
- **Contention.** A moved player's rows are now updated from two partitions at once, so two transactions can lock the same rows in opposite orders and deadlock (PostgreSQL error 40P01). Retry the transaction, or lock rows in a fixed order.

### 6. Slow is not dead, and stuck is not slow

A group watches its members with two clocks:

| Clock | Watches | Who resets it | Default |
|---|---|---|---|
| `session.timeout.ms` | the process | a background thread's heartbeats | 45 s |
| `max.poll.interval.ms` | your code | your own calls to `poll()` | 5 min |

The heartbeats go on while your code is busy, so only the second clock can tell that a member is alive but gets nowhere. When it runs out, the member leaves the group, its partitions go to others, and its next commit fails (`CommitFailedException`): the records it just processed are read again by the new owner.

So one poll's work must fit into the interval: at most `max.poll.records` records (500) times the cost of one. If it never fits, no member ever commits. Each one is thrown out, the next one starts at the same offset, and the group rebalances without end: a **rebalance storm**. Lag grows while every pod looks healthy.

Moving the work to other threads and polling all the time silences the second clock too. That is fine if your code has its own limit for each piece of work, and a trap if it does not.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, the SLOs, and which section of this page to read first. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L3-1 Who reads which partition

Write **L3-1 Prediction** first. Then, in one terminal, create the topic and start some traffic:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic game.events --partitions 6 --replication-factor 3

loggen -brokers localhost:30093,localhost:30094,localhost:30095 -topic game.events \
  -dials '{"rate":200,"schema_version":1}'
```

Build the consumer once, then start it in other terminals with different instance numbers:

```bash
./gradlew :levels:L3-the-dashboard-lies:consumer:installDist
levels/L3-the-dashboard-lies/consumer/build/install/consumer/bin/consumer -instance 0
levels/L3-the-dashboard-lies/consumer/build/install/consumer/bin/consumer -instance 1   # and so on
```

After each change, look at the assignment:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group dashboard --members --verbose
```

Try 1, 3, and 7 instances, and record what you see under **L3-1 Observation**.

### 🔵 L3-7 The report that never finishes

Watch the group from a second terminal while the check runs. The state and the members change, and the committed offsets do not:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group season-report --state
kubectl -n kafka exec studio-broker-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group season-report
```

## Inspect and change settings

A consumer's settings live in its `Properties`. At startup the Java client logs every value it uses (look for `ConsumerConfig values:` in your instances' output), so that is where to check what you set. The group's state lives on the brokers:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group dashboard --members --verbose
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name dashboard --describe --all
```

With the consumer protocol (KIP-848), some timeouts are group settings on the broker rather than client settings, and the last command shows them. Committed offsets change only while the group is empty: `kafka-consumer-groups.sh --reset-offsets --group <group> --topic <topic> --to-earliest --dry-run` previews a reset (`--execute` applies it).

## Why this way? / Other options

> 🚧 **Spoilers.** This section describes one complete design for L3-2 to L3-4. Read it after you pass them, and compare it with yours.

**What the reference solution does (one of many good designs):** per-partition parallel processing, idempotent writes (an applied-events table updated in the same transaction as the stats), manual commits after processing (rebalances happen only inside `poll()`, so partitions cannot move away while a poll's records are being processed), and static membership.

**Processing in parallel (L3-2a):**

| Option | What you get | What it costs | When it is the right choice |
|---|---|---|---|
| A task per partition, wait for the whole poll (our choice) | Simple commits: after the wait, everything is done | A poll takes as long as its slowest partition | Records cost about the same |
| A queue and a worker per partition | A slow partition does not hold up the others | Bounded queues (`pause`/`resume`), commits per partition, cleanup on a rebalance | Uneven or slow partitions |
| A pool split by key | More parallelism than partitions; order kept per key | Offsets finish out of order: commit only up to the first unfinished one | Slow work per record, few partitions |
| One thread, large batches | No concurrency to reason about | Helps only when the database is the slow part, not `fraudCheck` | Cheap processing, expensive writes |

**Counting once and committing (L3-2b, L3-3):**

| Option | What you get | What it costs | When it is the right choice |
|---|---|---|---|
| At-least-once + idempotent writes (our choice) | Simple, robust, works with any store that has transactions | A deduplication table that grows (expire old IDs) | Most consumers that write to a database |
| Offsets stored in the database with the results | Exactly-once into the database, no dedup table | You manage offsets yourself and seek on assignment | One database is the only sink |
| Kafka transactions (L5) | Exactly-once from Kafka to Kafka | Only covers Kafka outputs | Stream processing between topics |
| Autocommit with synchronous processing | Least code | Correct only if every record finishes before the next poll | Simple, idempotent, low-stakes consumers |
| More partitions | More parallelism across instances | Changes which partition a key goes to; more overhead | Planned capacity growth, not a quick fix |

**Growing a keyed topic (L3-4):**

| Option | Per-key order | Cost | When it is the right choice |
|---|---|---|---|
| Order-safe writes: apply only events newer than the stored one (our choice) | Kept in the result, whatever order events arrive in | A version or timestamp column; every write compares | State tables; also fixes late and replayed events |
| Create the topic with enough partitions from the start | Never broken | Guessing future load; idle partitions cost a little | New topics: size for 2-3 years of growth |
| Drain, then cut over to a new topic with more partitions | Kept in the topic | Coordinated switch of producers and consumers | When downstream consumers you do not control need per-key order |
| Grow the topic and hope | Broken for moved keys until the old backlog drains | Nothing up front | Only when order truly does not matter |

**In production today:** at-least-once with idempotent sinks is the norm, lag is alerted on in **time** rather than records, and static membership plus the new consumer protocol (KIP-848) keep rolling deploys from stalling the group.

## What changed since the book

- **New consumer group protocol (KIP-848):** generally available since Kafka 4.0. The group coordinator on the broker computes assignments and moves only the partitions that need to move, instead of every member stopping to rejoin. The Java client opts in with `group.protocol=consumer`. Session timeout, heartbeat interval, and the assignor become broker or group settings (`group.consumer.*`). Try it in L3-5.
- **Cooperative rebalancing** (KIP-429) is available for the classic protocol. The Java client's default `partition.assignment.strategy` is `RangeAssignor, CooperativeStickyAssignor`, so a group rebalances eagerly until every member lists only `CooperativeStickyAssignor`.
- **Share groups (KIP-932):** Kafka 4.2 added queue-style consumption where several consumers share one partition. That is Act 2; the dashboard needs per-player order, so it stays a consumer group.

## Official docs

- [Apache Kafka consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
- [`KafkaConsumer` Javadoc](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html): offsets and commits, static membership, multi-threaded processing
- [KIP-345: static membership](https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances)
- [KIP-848: the next generation of the consumer rebalance protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [PostgreSQL INSERT ... ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html#SQL-ON-CONFLICT)
