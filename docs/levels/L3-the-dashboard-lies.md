# L3 · The Dashboard Lies

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 4 "Kafka Consumers: Reading Data from Kafka"<br>
> 🎯 Quests: [L3-1](../quests/L3-1.md) 🟢 · [L3-2](../quests/L3-2.md) 🔵 · [L3-3](../quests/L3-3.md) 💀 · [L3-4](../quests/L3-4.md) 🔵 · [L3-5](../quests/L3-5.md) 🗺️ · [L3-6](../quests/L3-6.md) 🧠 · [L3-7](../quests/L3-7.md) 🔵<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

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

Threads and async calls keep the order in which records **start**, not the order in which they **finish**:

![Timeline: a poll loop hands a player's login to worker 1 and the logout to worker 2. The logout reaches the database first, the slow login last, and the status ends up wrong.](../figures/l3-async-order.svg)

1. The poll loop hands out p42's login, then the logout. Both workers start at almost the same moment.
2. The logout is quick and reaches the database first: `offline`.
3. The login was slow and lands last. The player is long gone, and the status says `lobby`.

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

The same crash, with the commit on one side of the work or the other:

![Two timelines. Committing before the work loses records 3 and 4 after a crash. Committing after the work makes the next consumer process records 0 to 4 again.](../figures/l3-commit-crash.svg)

1. Consumer A polls records 0 to 4 and commits offset 5 before it works on them.
2. A crashes after record 2. Consumer B takes over and starts at the committed offset, 5.
3. Nobody ever processes 3 and 4.
4. The other way round: A finishes all five records and crashes just before the commit, so the committed offset is still 0.
5. B starts at 0.
6. Records 0 to 4 are done a second time. Nothing is lost, but a counter counts them twice.

Autocommit commits in the background on a timer. Whether that is "before" or "after" processing depends on how your code is structured, which is exactly why it surprises people.

With several workers there is one more trap. "The newest record that finished" is not "everything before this is done":

![Timeline: worker 2 finishes records 2, 3, and 4 while worker 1 still works on record 1. Offset 5 is committed, both crash, and the next consumer starts at 5, so record 1 is lost.](../figures/l3-commit-gap.svg)

1. Worker 2 has finished 2, 3, and 4. Worker 1 is still busy with record 1.
2. The program commits 5, because 4 is the newest record that finished.
3. The process crashes, and consumer B starts at 5.
4. Record 1 was never finished, but the committed offset says it was.

Lag is measured from committed offsets, so committing early also makes lag **lie**: a consumer that commits before processing shows almost no lag while the work is still queued in memory, and losing that memory loses the work.

### 3. At-least-once everywhere means idempotent consumers

The game servers also deliver at least once, so the same `event_id` can appear twice in the topic. Re-reading after a crash adds more repeats. A consumer whose effect is *"add 1"* must remember which events it already applied, **in the same transaction as the effect**. Otherwise a crash between the two leaves them inconsistent.

Checking, counting, and remembering as separate steps leaves gaps, and things happen in gaps:

![Two timelines. First, two workers both ask the database whether event e7 was counted, both hear no, and both count it. Second, a worker crashes after counting but before remembering, and the next worker counts again.](../figures/l3-race.svg)

1. Worker 1 asks whether event e7 was counted. The answer is no.
2. Worker 2 has another copy of e7 and asks too, before worker 1 has written anything. Also no.
3. Worker 1 adds the purchase and remembers e7.
4. Worker 2 does the same, because its answer is out of date by now: two purchases.
5. It also happens without two workers at once. A worker adds the purchase and crashes before it remembers e7.
6. The event is read again, and the next worker hears no.
7. It adds the purchase a second time.

If you need a table for that, create it with `Database.ensureSchema`: several instances start at the same moment, PostgreSQL can fail concurrent `CREATE TABLE IF NOT EXISTS` statements, and `ensureSchema` runs them one instance at a time.

### 4. Rebalances and dead members

When a member joins, leaves, or dies, the group **rebalances**: partitions get new owners. This is the order in which it happens when consumer B joins:

![Timeline of a rebalance. Consumer B joins, the coordinator tells consumer A, A gives up both partitions at its next poll, and both get a new plan. In between nobody reads. In an incremental rebalance only the moving partition stops.](../figures/l3-rebalance.svg)

1. B starts with the same `group.id` and asks the coordinator, a broker, to join.
2. The coordinator tells A, in the answer to A's next heartbeat, that everyone must join again.
3. A acts on it inside its next `poll()`: it gives up all its partitions (`onPartitionsRevoked` is its last chance to commit) and joins again.
4. Once everyone has joined, each member gets its part of the new plan and starts at the committed offsets.
5. Between 3 and 4 nobody reads anything, not even P0, which A gets back.
6. In an **incremental** rebalance (the cooperative assignor, or the new protocol in L3-5) A gives up only P1, and P0 never stops.

A member that dies is worse, because it cannot say so. A member that stops heartbeating keeps its partitions until its **session timeout** expires (45 s by default). Meanwhile nobody reads them and lag grows. Two tools:

- **Static membership** (`group.instance.id`, KIP-345): a restarted member with the same instance ID gets its partitions back immediately, without a rebalance.
- **Shorter session timeout**: dead members are detected sooner, at the risk of kicking out members that are only slow.

![Two timelines after a crash. Without a return, nobody reads the partition until the session timeout ends and the group rebalances. A static member that restarts in time gets its partition back without a rebalance.](../figures/l3-dead-member.svg)

1. Consumer A crashes. Its heartbeats stop.
2. The coordinator cannot tell a dead member from a slow one, so it waits for the whole session timeout. Then it removes A and rebalances.
3. Until then P0 still belongs to A: nobody reads it.
4. With static membership, A restarts with the same `group.instance.id` before the timeout.
5. The coordinator knows this member and gives it the same partitions, without a rebalance.
6. The gap is only as long as the restart.

With the new consumer protocol (KIP-848, L3-5) the session timeout is a **broker** setting (`group.consumer.session.timeout.ms`, 45 s by default), so an instance that dies keeps its partitions that long.

### 5. Growing a topic moves keys

A key's partition is `hash(key) mod partitions`. Grow `game.events` from 6 to 12 partitions and about half of the players move to a new partition. Their **older** events stay in the old partition; their **newer** events go to the new one, once the producers refresh metadata. The two partitions are consumed independently, so a player's events can now be applied out of order:

![Timeline: a player's match_start waits in old partition 3 behind a backlog. After the topic grows, the logout goes to new partition 9 and is applied first. The older match_start is applied last, so the status is wrong.](../figures/l3-moved-key.svg)

1. p42's `match_start` goes to partition 3 and waits there behind a backlog.
2. The topic grows. p42's key now belongs to partition 9, so the `logout` goes there.
3. Partition 9 has no backlog, and the `logout` is applied at once: `offline`.
4. Partition 3 catches up and applies the older `match_start` last. The status says `in_match`, for a player who has left.

Counting (`player_stats`) does not care about order; a "latest state" table (`player_status`) does. Two more things change when a topic grows:

- **Discovery.** Clients learn about new partitions only when they refresh metadata (`metadata.max.age.ms`, 5 minutes by default). Until then, a classic consumer group does not read them at all.
- **Contention.** A moved player's rows are now updated from two partitions at once, so two transactions can lock the same rows in opposite orders and deadlock (PostgreSQL error 40P01). Retry the transaction, or lock rows in a fixed order.

### 6. Slow is not dead, and stuck is not slow

A group watches its members with two clocks:

| Clock | Watches | Who resets it | Default |
|---|---|---|---|
| `session.timeout.ms` | the process | a background thread's heartbeats | 45 s |
| `max.poll.interval.ms` | your code | your own calls to `poll()` | 5 min |

![Timeline: consumer A's heartbeats are never late, but the work of one poll takes longer than max.poll.interval.ms. A leaves the group, consumer B starts on the same records, and A's commit fails.](../figures/l3-two-clocks.svg)

1. A's `poll()` returns records. From now on A has `max.poll.interval.ms` until its next `poll()`. Its heartbeats go on in the background.
2. The work takes longer than that. The client notices that the time is up, leaves the group, and stops its heartbeats, although none of them was late. (A static member only stops its heartbeats, and is out once the session timeout has passed too.)
3. Consumer B gets the partition and starts at the last committed offset: the same records, the same slow work, the same end.
4. A finishes and tries to commit, but it is no longer a member.

The heartbeats go on while your code is busy, so only the second clock can tell that a member is alive but gets nowhere. When it runs out, the member leaves the group, its partitions go to others, and its next commit fails (`CommitFailedException`): the records it just processed are read again by the new owner.

So one poll's work must fit into the interval: at most `max.poll.records` records (500) times the cost of one. If it never fits, no member ever commits. Each one is thrown out, the next one starts at the same offset, and the group rebalances without end: a **rebalance storm**. Lag grows while every pod looks healthy.

Moving the work to other threads and polling all the time silences the second clock too. That is fine if your code has its own limit for each piece of work, and a trap if it does not.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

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
