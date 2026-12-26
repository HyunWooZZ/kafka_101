# L14 · Strange Players

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 14, "Stream Processing" (design patterns), then Flink's [window TVFs](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/window-tvf/) and [deduplication](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/deduplication/)<br>
> 🎯 Quests: [L14-1](../quests/L14-1.md) 🟢 · [L14-2](../quests/L14-2.md) 🔵 · [L14-3](../quests/L14-3.md) 🗺️ · [L14-4](../quests/L14-4.md) 💀 · [L14-5](../quests/L14-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The game servers now carry two kinds of cheaters (generator v4). **Bots** farm rewards: they start a match and win it at once, again and again. **Payment abusers** test stolen cards: they buy the cheapest item over and over. Trust and safety wants an alert for each of them in seconds, and no alert for anyone else.

This is real-time detection, the classic job of stream processing: per-key counts over time, rules on them, and alerts that people act on. quest knows who the cheaters are, so it grades your alerts by **precision** (how many of your alerts are right) and **recall** (how many cheaters you caught).

## Core ideas

### 1. Rules sit in the gap

Humans need time for each win: a match, a lobby, another match. Bots do not. Count per player per minute and the two groups separate. A threshold in that gap gives high precision and high recall at once. Where the gap is narrow, you choose which error costs more.

### 2. Windows decide the delay

A tumbling minute reports when it ends, up to a minute after the evidence. A **hopping** window of one minute that slides every five seconds reports at most five seconds after the evidence, and each event lands in twelve windows.

![Timeline: a bot's fifth win comes at 0:20. The hopping window that ends at 0:25 reports it 5 seconds later. The tumbling window ends at 1:00 and reports it 40 seconds later.](../figures/l14-windows.svg)

1. At 0:20 the bot wins for the fifth time. From now on there is enough evidence.
2. A hopping window ends every five seconds. The next one ends at 0:25 and reports the bot.
3. The tumbling window ends at 1:00. The bot was free for 40 more seconds.

### 3. Deduplicate to keep alerts append-only

Overlapping windows flag the same cheater again on every slide. `ROW_NUMBER() OVER (PARTITION BY player_id, reason ORDER BY window_time) = 1` keeps the first row per key. Ordered by a time attribute, Flink keeps this append-only, so a plain Kafka topic can take it.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L14-1 Look for outliers

Run `quest check L14-2` once, then in `make flink-sql` (with the `game_events` table from `sql/detect.sql`):

```sql
SET 'sql-client.execution.result-mode' = 'tableau';
SELECT window_start, player_id, COUNT(*) AS wins
FROM TABLE(TUMBLE(TABLE game_events, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
WHERE event_type = 'match_end' AND `result` = 'win'
GROUP BY window_start, window_end, player_id
HAVING COUNT(*) > 1;
```

Do the same for `event_type = 'purchase'`.

### 🗺️ L14-3 Streaming storage

Apache Fluss (incubating) and similar systems store **tables with primary keys that are also streams**. You can upsert into them, look up by key, read them as columns, and subscribe to their changes, and they tier old data to Iceberg or Paimon. In Acts 3 and 4 you built the same with an upsert-kafka topic (L12), an Iceberg upsert table (L13), and Flink state in between. Write in `NOTES.md` what streaming storage would replace and what you would keep.

## Inspect and change settings

Your detection runs as one Flink job. In `make flink-sql`, `SHOW CREATE TABLE game_events;` and `SHOW CREATE TABLE alerts;` show the options quest's runs use, and `EXPLAIN` before a query shows how Flink will run it (windows, state, exchanges):

```sql
EXPLAIN SELECT player_id, COUNT(*) FROM game_events GROUP BY player_id;
```

The alerts land in `alerts.players`. Read them as trust and safety would:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic alerts.players --from-beginning --max-messages 10 --formatter-property print.timestamp=true
```

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Checkpoints for a job that only sends alerts:** without them Flink does not restart a failed job, and detection stays off until someone notices. The reference checkpoints every 10 s (L13).
- **Over-aggregations** (`COUNT(*) OVER (PARTITION BY player_id ORDER BY event_time RANGE BETWEEN INTERVAL '1' MINUTE PRECEDING AND CURRENT ROW)`) evaluate the rule on every event, which is the lowest delay at the cost of per-key state.
- **MATCH_RECOGNIZE** expresses sequences: five purchases followed by a chargeback, a login from a new device followed by a large purchase.
- **Scores instead of rules:** production systems combine many signals (devices, payment instruments, account graphs) into a score, often with a model served next to the stream, and keep humans in the loop.

## What changed since the book

The book's chapter 14 lists stream processing patterns. Since then, Flink SQL brought window TVFs, deduplication, and pattern matching into SQL, and streaming storage projects started to blur the line between topics and tables.

## Official docs

- Window TVFs: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/window-tvf/>
- Deduplication: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/deduplication/>
- Over aggregation: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/over-agg/>
- Pattern recognition: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/match_recognize/>
- Apache Fluss: <https://fluss.apache.org/>
