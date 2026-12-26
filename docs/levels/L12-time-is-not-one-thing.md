# L12 · Time Is Not One Thing

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 14, "Stream Processing" (sections on time, state, and windows), then Flink's [Timely Stream Processing](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/time/)<br>
> 🎯 Quests: [L12-1](../quests/L12-1.md) 🟢 · [L12-2](../quests/L12-2.md) 🔵 · [L12-3](../quests/L12-3.md) 🗺️ · [L12-4](../quests/L12-4.md) 💀 · [L12-5](../quests/L12-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Act 4 starts with the live-ops dashboard: during an in-game event, the team watches how many logins, matches, and purchases happen every ten seconds. The numbers look plausible and are wrong. Some game servers buffer events and send them seconds later, so each event lands in whichever window it *arrived* in.

Stream processing has more than one clock, and choosing the wrong one is the most common bug in real-time analytics. This level does it with **Apache Flink** and Flink SQL, the lab's stream processor from here on.

## The lab: Flink

Act 4 adds a Flink session cluster (`make flink`, started by quest when a level needs it): one JobManager with the **SQL Gateway** next to it, and one TaskManager with four slots.

- Web UI: <http://localhost:30881> (jobs, their graphs, watermarks, checkpoints, exceptions)
- SQL client: `make flink-sql`
- quest submits your `.sql` file statement by statement through the SQL Gateway, like the SQL client does, after cancelling the jobs of earlier attempts.

## Core ideas

### 1. Three clocks

**Event time** is when it happened (`event_time` in the record). **Processing time** is when an operator sees it (`PROCTIME()`). The **watermark** is Flink's running claim that no event older than it will come any more. Windows by event time close when the watermark passes their end.

![A login at 12:04 reaches Flink at 12:06. By event time it belongs to the window until 12:05, by processing time it is counted in the next one. The watermark keeps the first window open until it has passed 12:05.](../figures/l12-clocks.svg)

1. A login happens at 12:04. By event time it belongs to the first window.
2. It reaches Flink at 12:06. By processing time it is counted in the second window, which is wrong for every question about when players log in.
3. The watermark says up to where nothing older is expected. The first window closes only when the watermark has passed 12:05, and the late login is in it.

### 2. Watermarks are a promise about your data

`WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND` says: events come at most five seconds out of order. Events later than that are dropped by windows. Too small a bound loses data; too large delays every result by that much.

For a window from 0 to 10 and a bound of 5 seconds:

![Timeline: events with times 3, 8, 12, 9, 16, and 7 arrive in this order. The watermark is the newest time minus 5. At 16 it is 11, the window from 0 to 10 closes with 3 events, and the event with time 7 is dropped.](../figures/l12-watermark.svg)

1. Event 12 arrives. The watermark is 12 - 5 = 7. The window waits: events before 10 may still come.
2. Event 9 arrives after 12, so it is out of order. The window is open and counts it.
3. Event 16 moves the watermark to 11. That is past 10, so the window closes with the result 3.
4. Event 7 arrives now. Its window is closed, and the event is dropped.

### 3. Append-only and updating results

A window aggregate with a watermark emits each window once, final: an **append-only** result that any sink takes. An aggregate without windows (`GROUP BY` over the whole stream) changes its results as events come: an **updating** result (a changelog of `+I`, `-U`, `+U`). Only sinks that understand updates can take it, such as `upsert-kafka`, which writes the latest row per primary key.

![Three events. A window sends the result 3 once at its end. Without a window the count is corrected to 1, 2, and 3. An upsert sink ends with 3. An append-only sink keeps 1, 2, and 3 side by side.](../figures/l12-updating.svg)

1. A window waits for its end and sends one result, which never changes.
2. Without a window there is no end. Every event corrects the result: 1, no, 2, no, 3.
3. An upsert sink replaces the row of the same key and ends with 3.
4. An append-only sink cannot replace anything. It would keep 1, 2, and 3 as if they were three results, so Flink refuses to write there.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L12-1 Three clocks

Run `quest check L12-2` once so that `game.events` has data, then in `make flink-sql`:

```sql
SET 'sql-client.execution.result-mode' = 'tableau';
-- paste the CREATE TABLE game_events (...) from sql/dashboard.sql, with a WATERMARK line, then:
SELECT event_type, event_time, PROCTIME() AS proc_time, CURRENT_WATERMARK(event_time) AS wm
FROM game_events;
```

Watch the job in the web UI: each operator shows its current watermark.

### 🔵 L12-2 Count what happened, not what arrived

The results quest compares with what the game servers sent:

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dash.events_per_window --from-beginning --max-messages 10
```

### 🗺️ L12-3 The same in Kafka Streams

The same dashboard in Kafka Streams is a few lines inside your own service:

```java
builder.stream("game.events", Consumed.with(Serdes.String(), gameEventSerde)
        .withTimestampExtractor((rec, prev) -> ((GameEvent) rec.value()).eventTime().toInstant().toEpochMilli()))
    .groupBy((key, ev) -> ev.eventType())
    .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofSeconds(10), Duration.ofSeconds(5)))
    .count()
    .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
    .toStream()
    .to("dash.events_per_window");
```

Compare it with your Flink job in `NOTES.md`: state (local RocksDB plus changelog topics versus Flink's managed state and checkpoints), lateness (grace versus watermarks), emission (updates unless suppressed versus once per window), and what you operate (instances of your service versus a cluster).

## Inspect and change settings

Flink has three layers of settings. In `make flink-sql`:

```sql
SET;                                                   -- the session's settings
SET 'parallelism.default' = '2';                       -- applies to statements submitted after it
RESET 'parallelism.default';
SHOW CREATE TABLE game_events;                          -- a table's connector and format options
ALTER TABLE game_events SET ('<option>' = '<value>');   -- change one option of a table
```

The cluster's own configuration (memory, checkpoint storage) is read-only here. See it with `curl -s http://localhost:30881/jobmanager/config | jq .`, and running jobs with `curl -s http://localhost:30881/jobs/overview | jq .`. A running job keeps the settings it started with: change them, then submit it again (from a savepoint to keep its state).

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Why Flink and not Kafka Streams?** Both are good; the curriculum uses Flink for SQL, connectors beyond Kafka (Iceberg in L13), and a cluster model that matches how platform teams run stream processing in 2026. L12-3 keeps Kafka Streams in view.
- **Late events:** the DataStream API can send events behind the watermark to a side output, and window operators can have allowed lateness that re-emits windows. Flink SQL's updating aggregates are the declarative version of the same idea.
- **Fewer updates:** mini-batch settings (`table.exec.mini-batch.*`) buffer changes for a moment and emit one update per key instead of one per event.
- **Streaming storage:** Apache Fluss and similar projects keep updating tables as streams with primary keys, so dashboards read the latest value directly instead of folding a topic.

## What changed since the book

The book's chapter 14 explains event time, windows, and state with Kafka Streams. Since then, Flink SQL with window table-valued functions (`TUMBLE`, `HOP`, `CUMULATE`) became the common way to write these jobs, Flink 2 moved state toward disaggregated storage, and the SQL Gateway made Flink a service you submit SQL to.

## Official docs

- Flink time and watermarks: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/time/>
- Window TVFs: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/window-tvf/>
- Dynamic tables and changelogs: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/concepts/dynamic_tables/>
- Upsert Kafka connector: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/upsert-kafka/>
- SQL Gateway: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql-gateway/overview/>
- Kafka Streams windowing: <https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html#windowing>
