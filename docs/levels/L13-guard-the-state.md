# L13 · Guard the State

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 14, "Stream Processing" (state and reprocessing), then Flink's [Checkpoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/) and Iceberg's [Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/)
> 🎯 Quests: L13-1 🟢 · L13-2 🔵 · L13-3 🗺️ · L13-4 💀 · L13-5 🧠
> 📜 SLA and SLOs: see `quest show L13-2` and [how grading works](../slo.md)

## The story

Analysts want a table, not a topic: one row per player with their events and purchases, in the lakehouse next to everything from Act 3, and fresh during live events. L11 showed that the Connect sink can only append. Flink can keep the counts as **state** and write them to Iceberg as **upserts**.

State is what a stream processor must not lose. This level is about how Flink keeps it: checkpoints, restarts, and the commits that tie state, Kafka offsets, and the table together.

## Core ideas

### 1. Checkpoints

A checkpoint is a consistent snapshot of the whole job: every source's position (Kafka offsets) and every operator's state (the counts), taken while it runs. Barriers flow with the records, and each operator snapshots when the barrier passes. The lab stores checkpoints in RustFS (`s3://lake/flink/checkpoints`).

### 2. Restart from the last checkpoint

When a TaskManager dies, the JobManager restarts the tasks and restores the last completed checkpoint: offsets and counts go back together, so the records after it are read again and counted once. That is exactly-once state.

### 3. Exactly-once sinks commit on checkpoints

Side effects outside Flink need the same boundary. Iceberg's sink writes data files as records come and commits them in one snapshot when a checkpoint completes. A crash before that leaves files no snapshot references, and the restarted job writes them again. Without checkpoints there are no commits at all.

### 4. Upserts into Iceberg

An aggregate over a stream updates its results. With a primary key and `write.upsert.enabled`, the sink writes each update as an equality delete of the old row plus the new row (Iceberg v2). Readers merge them; maintenance (L10) compacts them away.

## Quests

### 🟢 L13-1 Checkpoints and savepoints

In `make flink-sql`, paste the statements of `sql/activity.sql` with checkpointing on (`SET 'execution.checkpointing.interval' = '10s';`), then run `quest check L13-2` in another terminal to send events. Watch **Checkpoints** in the job's page in the web UI. Then:

```sql
SHOW JOBS;
STOP JOB '<job id>' WITH SAVEPOINT;      -- prints the savepoint path
SET 'execution.state-recovery.path' = '<savepoint path>';
-- paste the INSERT INTO again: the job continues from the savepoint
```

Compare a player's counts in `make duckdb` before and after:

```sql
SELECT * FROM lake.studio.player_activity ORDER BY events DESC LIMIT 5;
```

### 🔵 L13-2 Nothing reaches the table

Fix `sql/activity.sql`. quest drops the table, submits your script, sends 20,000 events, and compares every player's row with what the game servers sent.

### 🗺️ L13-3 Parallelism and backpressure

Try `SET 'parallelism.default' = '1'`, `'2'`, and `'6'` before the `INSERT`, and compare the job graph in the web UI while traffic runs: busy and backpressured subtasks, source readers without partitions, checkpoint durations.

### 💀 L13-4 The machine dies, twice

quest kills the TaskManager 15 s and 40 s into the traffic. Kubernetes starts a new one, and Flink restores the last checkpoint. The table must be exact, fresh, and made of few snapshots.

### 🧠 L13-5 Interview prep

Answer the quiz in `NOTES.md`, then read the next section.

## Inspect and change settings

Checkpoint settings are session settings in `make flink-sql` (`SET 'execution.checkpointing.interval' = '<interval>';`), taken by the jobs you submit after them. A running job's checkpoints, and the configuration it runs with, are in Flink's REST API:

```bash
JOB=$(curl -s http://localhost:30881/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid' | head -1)
curl -s http://localhost:30881/jobs/$JOB/checkpoints/config | jq .
curl -s http://localhost:30881/jobs/$JOB/checkpoints | jq '.counts, .latest.completed.external_path'
```

An Iceberg table's properties (`write.upsert.enabled`, format version) are part of its `CREATE TABLE`: `SHOW CREATE TABLE` shows them in Flink, `SHOW TBLPROPERTIES` in Spark.

## Why this way? / Other options

- **Why not upsert with Kafka Connect?** The Apache Iceberg sink appends only (L11). Flink keeps the aggregation state and writes upserts natively.
- **Unaligned checkpoints** let barriers overtake records under backpressure, so checkpoints finish in time at the cost of storing in-flight data.
- **State backends:** the lab uses the default heap backend. Large state uses RocksDB with incremental checkpoints, or Flink 2's disaggregated state (ForSt) on object storage.
- **High availability:** the lab's JobManager is a single pod without HA; a production cluster uses Kubernetes HA services so a JobManager crash keeps the jobs.

## What changed since the book

The book's chapter 14 discusses state and reprocessing for Kafka Streams. Since then, Flink's checkpointing and exactly-once sinks became the standard way to write from streams into lakehouse tables, Iceberg v2 added row-level deletes for upserts, and Flink 2 moved toward state on object storage.

## Official docs

- Checkpoints: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/>
- Savepoints: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/>
- SQL client job statements: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sqlclient/>
- Iceberg Flink writes and upserts: <https://iceberg.apache.org/docs/latest/flink-writes/>
- Backpressure monitoring: <https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/monitoring/back_pressure/>
