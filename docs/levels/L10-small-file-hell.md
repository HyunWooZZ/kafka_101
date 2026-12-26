# L10 · Small-File Hell

> 📖 Read first: Apache Iceberg's [maintenance guide](https://iceberg.apache.org/docs/latest/maintenance/) and the [Java API quickstart](https://iceberg.apache.org/docs/latest/java-api-quickstart/)<br>
> 🎯 Quests: [L10-1](../quests/L10-1.md) 🟢 · [L10-2](../quests/L10-2.md) 🔵 · [L10-3](../quests/L10-3.md) 🗺️ · [L10-4](../quests/L10-4.md) 💀 · [L10-5](../quests/L10-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

L9 made the table fresh. A week later, analysts complain that a query over yesterday takes a minute. The table is fine; its files are not: the sink commits every few seconds, and every commit leaves a small Parquet file per partition, a manifest, and a snapshot. Thousands of tiny files mean thousands of requests to object storage and a huge plan before the first row is read.

Freshness wants frequent commits; queries want few, big files. You keep both with **maintenance**: a job that compacts small files, expires old snapshots, and merges manifests, while the sink keeps writing.

## Core ideas

### 1. Compaction is a rewrite commit

Compaction reads a partition's small files, writes the same rows into one bigger file, and commits a **rewrite**: one snapshot that removes the old files and adds the new one. Readers see the old files or the new one, never both, so no row appears twice or goes missing.

![Snapshot 5 lists small files a to d. The job writes their rows into one file abcd. Snapshot 6 lists only abcd. If it had only added abcd, every row would be there twice.](../figures/l10-rewrite.svg)

1. Snapshot 5 lists four small files. A query that has started on it goes on with these files.
2. The job writes the same rows into one big file. No snapshot lists it yet, so nobody sees it.
3. Snapshot 6 adds the big file and removes the small ones, in one step.
4. A commit that only adds the big file would list the old and the new copy: every row twice.

### 2. Optimistic concurrency next to a streaming writer

Your job and the sink commit to the same table. Each commit is based on the snapshot its writer read. If the catalog's pointer moved in the meantime, Iceberg refreshes and re-applies the change, as long as it does not conflict. An append (the sink) never conflicts with a rewrite of other files. A rewrite whose files were removed by someone else does: `validateFromSnapshot(base)` tells Iceberg which snapshot you read, so it can refuse instead of resurrecting deleted rows.

![Two timelines. Your job rewrites files A and B from snapshot 5 while the sink adds file C: the commit is refused and succeeds on snapshot 6. If another job deletes rows in A meanwhile, the commit must fail, because the rewritten file still holds them.](../figures/l10-two-writers.svg)

1. Your job reads snapshot 5 and starts to rewrite files A and B into one file.
2. Meanwhile the sink adds file C. The current snapshot is 6.
3. Your job commits on top of 5, and the catalog refuses: 5 is not current any more.
4. A and B are still there, so nothing conflicts. Iceberg applies the same change on top of 6.
5. The same start, with a different neighbor.
6. Another job deletes rows in file A.
7. Your new file was made from the old A and still holds those rows. This commit must fail, or the deleted rows come back.

### 3. Snapshots and manifests pile up too

Each snapshot keeps every file it references alive: time travel has a storage price. **Expiring** snapshots drops old ones and deletes files only they referenced. One of them is special: the Iceberg sink keeps its committed Kafka offsets in the summary of its own snapshots (L9), so its newest one must survive, however many snapshots compaction adds after it. Every commit also adds a manifest; **rewriting manifests** merges them, so planning reads a few manifests instead of hundreds. In the Java API that needs `clusterBy`: without it, `rewriteManifests().commit()` merges nothing and only adds a snapshot.

![Snapshots 4 and 5 keep the small files on disk after compaction. Expiring them deletes the files. Snapshot 7 is the sink's newest and holds offset 900. Keeping only snapshot 8 loses that offset.](../figures/l10-expire.svg)

1. Your job replaced the small files in snapshot 6, but snapshots 4 and 5 still list them. They stay on disk.
2. Expiring the old snapshots deletes the files that only they listed.
3. Two snapshots stay: the newest one, and the sink's newest one, which holds its Kafka offsets.
4. "Keep only the newest" would drop number 7, and with it the place where the sink has to go on.

### 4. Late data lands in old partitions

Offline mobile clients sync hours or days of play at once. With `day(event_time)` partitioning, their events go to old partitions, which then fill with small files again. A job that only compacts today misses them.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L10-1 Count the files

Reuse L9's sink (`levels/L9-topics-into-tables/connect/game-events-sink.yaml`). Run `quest check L9-2` once with `iceberg.control.commit.interval-ms: 10000`, then once with `300000`, and after each run count in `make duckdb`:

```sql
SELECT count(*) AS snapshots FROM iceberg_snapshots(lake.studio.game_events);
SELECT count(*) AS data_files, sum(file_size_in_bytes) / count(*) AS avg_bytes
FROM iceberg_metadata(lake.studio.game_events) WHERE content = 'EXISTING' OR status = 'ADDED';
```

### 🔵 L10-2 Write the maintenance job

The sink that fills the table is `connect/ingest.yaml`. Run your job by hand against whatever is in the table:

```bash
./gradlew -q :levels:L10-small-file-hell:maintenance:installDist
levels/L10-small-file-hell/maintenance/build/install/maintenance/bin/maintenance \
  -catalog http://localhost:30181/catalog -warehouse lake -table studio.game_events
```

The job needs no S3 keys: Lakekeeper tells it where the files are and signs its requests (remote signing).

### 🗺️ L10-3 The same with Spark

Spark ships the procedure teams use in production. Run it once against the table (about 2 GB of memory, so stop other things first):

```bash
kubectl -n kafka run spark --rm -it --restart=Never --image=apache/spark:4.0.1 -- \
  /opt/spark/bin/spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=rest \
  --conf spark.sql.catalog.lake.uri=http://lakekeeper:8181/catalog \
  --conf spark.sql.catalog.lake.warehouse=lake \
  -e "CALL lake.system.rewrite_data_files(table => 'studio.game_events')"
```

Compare it with your job in `NOTES.md`: time, memory, how it splits work (file groups), partial progress, conflicts.

## Inspect and change settings

Iceberg tables carry their own settings (target file size, metadata retention, commit retries). Read them with Spark (the `spark-sql` command above, with `-e` replaced):

```sql
SHOW TBLPROPERTIES lake.studio.game_events;
SELECT committed_at, operation, summary['added-data-files'] FROM lake.studio.game_events.snapshots ORDER BY committed_at DESC LIMIT 5;
ALTER TABLE lake.studio.game_events SET TBLPROPERTIES ('<property>' = '<value>');
ALTER TABLE lake.studio.game_events UNSET TBLPROPERTIES ('<property>');
```

Your maintenance job takes its catalog, warehouse, and table on the command line (`-catalog`, `-warehouse`, `-table`); everything else it decides in code. The [table properties](https://iceberg.apache.org/docs/latest/configuration/) page lists what a table can set.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Why not just commit less often?** Freshness is the reason the table exists. Commit as often as the SLA needs and compact behind it; that is the standard lakehouse pattern.
- **Where maintenance runs in production:** Spark jobs on a schedule (Airflow), catalog services that compact on their own (managed offerings, some catalogs' table optimizers), or Flink's maintenance API next to the writer. All of them do what your job does: plan file groups, rewrite, commit with validation.
- **Sorting while compacting:** rewriting with a sort order (or z-order) lets queries skip inside a partition too. The lab skips it to keep the job short.
- **Orphan files:** files written by a commit that never landed (L9-3's crash) are in no snapshot. Expiry cannot see them; `remove_orphan_files` lists storage and compares it with metadata.

## What changed since the book

The book has no table formats. Small files were the classic HDFS problem; object storage made them worse (per-request costs and latency), and table formats turned compaction into an ordinary, concurrent commit instead of an offline batch.

## Official docs

- Iceberg maintenance: <https://iceberg.apache.org/docs/latest/maintenance/>
- Java API: <https://iceberg.apache.org/docs/latest/api/>
- `RewriteFiles`: <https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/RewriteFiles.html>
- Spark procedures: <https://iceberg.apache.org/docs/latest/spark-procedures/>
- Iceberg reliability and concurrency: <https://iceberg.apache.org/docs/latest/reliability/>
