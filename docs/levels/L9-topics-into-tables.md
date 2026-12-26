# L9 · Topics into Tables

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 9, "Building Data Pipelines" (Kafka Connect), then the Apache Iceberg [table spec overview](https://iceberg.apache.org/spec/#overview)<br>
> 🎯 Quests: [L9-1](../quests/L9-1.md) 🟢 · [L9-2](../quests/L9-2.md) 🔵 · [L9-3](../quests/L9-3.md) 💀 · [L9-4](../quests/L9-4.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Analytics stopped asking for topics. They want tables: SQL, history, joins with last quarter's data, and no consumer code. In 2026 that means a lakehouse table format, and the studio picked **Apache Iceberg**: Parquet files in object storage (RustFS in the lab), described by metadata files, found through a **REST catalog** (Lakekeeper).

You own ingestion now. Every event in `game.events` must show up in `studio.game_events` exactly once and quickly, and a schema change upstream must grow the table instead of stopping it.

## Core ideas

### 1. An Iceberg table is an immutable tree behind one pointer

```
catalog ──> metadata.json (current)      schema, partition spec, snapshots
              └─ snapshot ──> manifest list (snap-*.avro)
                                └─ manifests (*.avro)       which files, their stats
                                     └─ data files (*.parquet)
```

A commit never edits a file. It writes new data files, a manifest for them, a manifest list naming every live manifest, and a new `metadata.json`, then asks the catalog to swap its pointer from the old `metadata.json` to the new one. Readers see one snapshot or the next, never half a commit. Old snapshots stay readable for time travel until they are expired (L10).

![Timeline: a writer puts data files, manifests, and metadata 2 into object storage while the catalog still points to metadata 1. A reader in that time sees the old table. The pointer swap at the end makes the new table visible at once.](../figures/l9-swap.svg)

1. The writer puts new data files into object storage. Nothing points to them yet.
2. It writes the manifests and a new metadata file, which point to them. A crash up to here leaves files that nobody uses, and an unchanged table.
3. A reader that starts now asks the catalog and gets the old table, complete.
4. The writer asks the catalog to swap its pointer: one small step that happens or does not.
5. A reader that starts now gets the new table, complete.

### 2. Kafka Connect: converters and connectors

A Connect worker runs **connectors** split into **tasks**. A *converter* turns bytes into records with a schema (`AvroConverter` reads the Confluent wire format from L6 through Schema Registry). The connector then writes them. In the lab, connectors are Strimzi `KafkaConnector` resources: you `kubectl apply` a file, and Strimzi configures the worker.

### 3. The Iceberg sink commits centrally, with the offsets

Each task writes Parquet files for the records it reads. A **coordinator** asks all tasks for their files every `iceberg.control.commit.interval-ms` and commits them in one snapshot, **together with the Kafka offsets** they cover (in the snapshot's summary). After a crash, the sink resumes from the offsets in the table. Files written but never committed are orphans: wasted space, not duplicates. That is how a sink gets exactly-once without Kafka transactions on the destination.

![Timeline: sink tasks write files, the coordinator commits rows and offset 100 in one snapshot. The tasks crash after writing files for 100 to 149, start again at offset 100 from the table, and those rows are committed once.](../figures/l9-sink-offsets.svg)

1. The tasks have written files for offsets 0 to 99. The coordinator collects them.
2. One snapshot adds the rows and records "up to offset 100". They cannot disagree.
3. The tasks write files for 100 to 149 and crash before the next commit. No snapshot knows these files.
4. After the restart the sink takes its position from the table: 100.
5. It writes the rows again, and this time they are committed. Each row is in the table once.

### 4. Hidden partitioning and schema evolution

A partition spec like `day(event_time)` is derived from a column. Writers do not fill a `dt` column, and queries filter on `event_time` and still skip whole days. Schema evolution adds columns by ID, so renames and new fields never rewrite data. But a **required** column cannot lose its values: a field can only go away if its column is optional.

![New rows go into files by the day of their event_time. A query on the 25th opens only that day's file. In a table without partitions the same query opens every file.](../figures/l9-hidden-partition.svg)

1. Writers only give `event_time`. The table works out the day and files each row under it.
2. A query filters on `event_time`. The table knows that the files of the 24th cannot match, and nobody opens them.
3. Only the files of the 25th are read, although the query never mentions a partition.
4. Without partitioning, rows of all days share the files, and the same query may have to open all of them.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L9-1 Read the metadata

Start the lakehouse once (quest starts it for you in L9-2): `make lakehouse`. Then open DuckDB with the catalog attached (`make duckdb`, which runs `scripts/lake.sql`):

```sql
CREATE SCHEMA IF NOT EXISTS lake.tutorial;
CREATE TABLE lake.tutorial.t (id INTEGER, name VARCHAR);
INSERT INTO lake.tutorial.t VALUES (1, 'a'), (2, 'b');
INSERT INTO lake.tutorial.t VALUES (3, 'c'), (4, 'd');

-- What the table says about itself
SELECT * FROM iceberg_snapshots(lake.tutorial.t);
SELECT * FROM iceberg_metadata(lake.tutorial.t);
```

Now open RustFS's console at <http://localhost:30901> (`quest` / `questquest`), bucket `lake`, and walk the chain: the newest `metadata/*.metadata.json`, the `snap-*.avro` manifest list it points to, the manifests, the Parquet files under `data/`. Predict what a third insert adds, run it, and check.

### 🔵 L9-2 Topics into tables

Useful while you work:

```bash
kubectl -n kafka get kafkaconnector game-events-sink -o yaml   # status, errors
curl -s localhost:30083/connectors/game-events-sink/status       # the worker's view
make duckdb   # then: SELECT count(*) FROM lake.studio.game_events;
```

## Inspect and change settings

A connector is a `KafkaConnector` resource: Strimzi applies its `spec.config` to Kafka Connect. Next to the status commands above, see the configuration Connect actually runs with (Strimzi's and the defaults filled in):

```bash
kubectl -n kafka get kafkaconnector
curl -s http://localhost:30083/connectors/game-events-sink/config | jq .
curl -s http://localhost:30083/connector-plugins | jq '.[].class'
```

To change a setting, edit the file and `kubectl -n kafka apply -f` it: Strimzi updates the connector. A change made through the REST API directly is overwritten by the resource at the next reconciliation. `spec.state: paused` pauses it, and `strimzi.io/restart` (an annotation) restarts it.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Why Kafka Connect and not a consumer you write?** Connect gives you offset management, scaling by tasks, restarts, and a large catalog of tested sinks. You still need to understand the commit protocol, as L9-3 shows.
- **Other ways into Iceberg:** Confluent Tableflow and Redpanda Iceberg Topics write tables from the broker itself, with no Connect cluster. Flink (Act 4) writes Iceberg with checkpoint-aligned commits, and you can transform on the way. Spark Structured Streaming does micro-batches. The trade is the same everywhere: commit interval against file count and freshness.
- **Why a REST catalog?** One HTTP API that every engine speaks (DuckDB, Spark, Flink, Trino, the Connect sink, iceberg-go in `quest`), with the catalog doing the atomic pointer swap. Lakekeeper and Apache Polaris are open-source implementations.
- **Why make ingestion columns optional?** Upstream schemas drop fields. A required column turns that into an outage. Data contracts (L7) decide what is required; the raw landing table should not.

## What changed since the book

The book's chapter 9 sinks into HDFS and databases. Since then, object storage and open table formats (Iceberg, Delta, Hudi) became the default landing zone, and Iceberg's REST catalog became the common interface. The Iceberg sink moved from Tabular into the Apache Iceberg project.

## Official docs

- Iceberg Kafka Connect sink: <https://iceberg.apache.org/docs/latest/kafka-connect/>
- Iceberg table spec: <https://iceberg.apache.org/spec/>
- Strimzi KafkaConnector: <https://strimzi.io/docs/operators/latest/deploying#con-creating-managing-connectors-str>
- Confluent Avro converter: <https://docs.confluent.io/platform/current/schema-registry/connect.html>
- DuckDB Iceberg REST catalogs: <https://duckdb.org/docs/current/core_extensions/iceberg/iceberg_rest_catalogs>
