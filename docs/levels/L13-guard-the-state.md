# L13 · Guard the State

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 14, "Stream Processing" (state and reprocessing), then Flink's [Checkpoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/) and Iceberg's [Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/)<br>
> 🎯 Quests: [L13-1](../quests/L13-1.md) 🟢 · [L13-2](../quests/L13-2.md) 🔵 · [L13-3](../quests/L13-3.md) 🗺️ · [L13-4](../quests/L13-4.md) 💀 · [L13-5](../quests/L13-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Analysts want a table, not a topic: one row per player with their events and purchases, in the lakehouse next to everything from Act 3, and fresh during live events. L11 showed that the Connect sink can only append. Flink can keep the counts as **state** and write them to Iceberg as **upserts**.

State is what a stream processor must not lose. This level is about how Flink keeps it: checkpoints, restarts, and the commits that tie state, Kafka offsets, and the table together.

## Core ideas

### 1. Checkpoints

A checkpoint is a consistent snapshot of the whole job: every source's position (Kafka offsets) and every operator's state (the counts), taken while it runs. Barriers flow with the records, and each operator snapshots when the barrier passes. The lab stores checkpoints in RustFS (`s3://lake/flink/checkpoints`).

![Timeline: the source saves offset 100 and sends a barrier. The count operator goes on with records before 100, and saves its counts when the barrier reaches it. Until both are saved, checkpoint 8 is not complete and a crash uses number 7.](../figures/l13-barrier.svg)

1. Checkpoint 8 begins. The source saves its position, offset 100, and puts a barrier into the stream behind record 99.
2. The count operator is a little behind. When the barrier reaches it, it has counted exactly the records before 100, and saves its counts.
3. Every part is saved, and checkpoint 8 is complete. A crash before this moment goes back to number 7.

### 2. Restart from the last checkpoint

When a TaskManager dies, the JobManager restarts the tasks and restores the last completed checkpoint: offsets and counts go back together, so the records after it are read again and counted once. That is exactly-once state.

![Two timelines. After a crash the offset goes back to 100 and the count to 40, and reading to 150 gives 60 again. If only the offset went back, the count would go from 60 to 80, and 20 events would count twice.](../figures/l13-restore.svg)

1. A checkpoint holds offset 100 and a count of 40.
2. The job reads on to offset 150, the count is 60, and the TaskManager dies.
3. Both go back to the checkpoint: offset 100, count 40.
4. The job reads 100 to 150 again, and the count is 60 again.
5. If only the offset went back, the same records would be added to 60: 80, and 20 events counted twice.

### 3. Exactly-once sinks commit on checkpoints

Side effects outside Flink need the same boundary. Iceberg's sink writes data files as records come and commits them in one snapshot when a checkpoint completes. A crash before that leaves files no snapshot references, and the restarted job writes them again. Without checkpoints there are no commits at all.

![Timeline: file 1 becomes part of the table when checkpoint 8 completes. A crash before checkpoint 9 leaves file 2 in no snapshot. The job goes back to checkpoint 8, writes file 2 again, and checkpoint 9 commits it once.](../figures/l13-sink-commit.svg)

1. The sink has written file 1, and checkpoint 8 completes.
2. Now the sink commits: file 1 is part of the table.
3. The job writes file 2 and crashes before checkpoint 9. File 2 is in storage, and no snapshot points to it.
4. The job goes back to checkpoint 8 and writes the same rows again.
5. Checkpoint 9 completes, and the table has these rows once.

### 4. Upserts into Iceberg

An aggregate over a stream updates its results. With a primary key and `write.upsert.enabled`, the sink writes each update as an equality delete of the old row plus the new row (Iceberg v2). Readers merge them; maintenance (L10) compacts them away.

![Checkpoint 8 adds a row with p7 at 5. Checkpoint 9 adds a delete for older rows of p7 and a new row with 6. A reader merges them and sees 6. Without the delete it would see two rows.](../figures/l13-upsert.svg)

1. The first checkpoint adds a file with p7's row: 5.
2. The count changes. The sink does not touch the old file: it adds a delete for every older row of p7, and a new row.
3. A reader puts the files together, applies the delete, and sees one row: 6.
4. Without the delete, both rows would be there, and p7 would be counted twice.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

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

### 🗺️ L13-3 Parallelism and backpressure

Try `SET 'parallelism.default' = '1'`, `'2'`, and `'6'` before the `INSERT`, and compare the job graph in the web UI while traffic runs: busy and backpressured subtasks, source readers without partitions, checkpoint durations.

## Inspect and change settings

Checkpoint settings are session settings in `make flink-sql` (`SET 'execution.checkpointing.interval' = '<interval>';`), taken by the jobs you submit after them. A running job's checkpoints, and the configuration it runs with, are in Flink's REST API:

```bash
JOB=$(curl -s http://localhost:30881/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid' | head -1)
curl -s http://localhost:30881/jobs/$JOB/checkpoints/config | jq .
curl -s http://localhost:30881/jobs/$JOB/checkpoints | jq '.counts, .latest.completed.external_path'
```

An Iceberg table's properties (`write.upsert.enabled`, format version) are part of its `CREATE TABLE`: `SHOW CREATE TABLE` shows them in Flink, `SHOW TBLPROPERTIES` in Spark.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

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
