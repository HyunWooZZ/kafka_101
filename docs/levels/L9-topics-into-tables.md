# L9 · Topics into Tables

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 9, "Building Data Pipelines" (Kafka Connect), then the Apache Iceberg [table spec overview](https://iceberg.apache.org/spec/#overview)
> 🎯 Quests: L9-1 🟢 · L9-2 🔵 · L9-3 💀 · L9-4 🧠
> 📜 SLA and SLOs: see `quest show L9-2` and [how grading works](../slo.md)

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

### 2. Kafka Connect: converters and connectors

A Connect worker runs **connectors** split into **tasks**. A *converter* turns bytes into records with a schema (`AvroConverter` reads the Confluent wire format from L6 through Schema Registry). The connector then writes them. In the lab, connectors are Strimzi `KafkaConnector` resources: you `kubectl apply` a file, and Strimzi configures the worker.

### 3. The Iceberg sink commits centrally, with the offsets

Each task writes Parquet files for the records it reads. A **coordinator** asks all tasks for their files every `iceberg.control.commit.interval-ms` and commits them in one snapshot, **together with the Kafka offsets** they cover (in the snapshot's summary). After a crash, the sink resumes from the offsets in the table. Files written but never committed are orphans: wasted space, not duplicates. That is how a sink gets exactly-once without Kafka transactions on the destination.

### 4. Hidden partitioning and schema evolution

A partition spec like `day(event_time)` is derived from a column. Writers do not fill a `dt` column, and queries filter on `event_time` and still skip whole days. Schema evolution adds columns by ID, so renames and new fields never rewrite data. But a **required** column cannot lose its values: a field can only go away if its column is optional.

## Quests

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

Edit `levels/L9-topics-into-tables/connect/game-events-sink.yaml` and run `quest check L9-2`. quest removes any earlier connector and table, applies your file, waits until the connector runs, sends 15,000 Avro events, and compares the table with what it sent. Useful while you work:

```bash
kubectl -n kafka get kafkaconnector game-events-sink -o yaml   # status, errors
curl -s localhost:30083/connectors/game-events-sink/status       # the worker's view
make duckdb   # then: SELECT count(*) FROM lake.studio.game_events;
```

### 💀 L9-3 The worker dies mid-commit

Same file, harder run: quest kills the Connect pod 8 seconds in, and the game servers switch to schema v3 while it is down. Strimzi restarts the worker. Your table must end with every event exactly once and a `price` column.

### 🧠 L9-4 Interview prep

Answer the quiz in `NOTES.md`, then read the next section.

## Inspect and change settings

A connector is a `KafkaConnector` resource: Strimzi applies its `spec.config` to Kafka Connect. Next to the status commands above, see the configuration Connect actually runs with (Strimzi's and the defaults filled in):

```bash
kubectl -n kafka get kafkaconnector
curl -s http://localhost:30083/connectors/game-events-sink/config | jq .
curl -s http://localhost:30083/connector-plugins | jq '.[].class'
```

To change a setting, edit the file and `kubectl -n kafka apply -f` it: Strimzi updates the connector. A change made through the REST API directly is overwritten by the resource at the next reconciliation. `spec.state: paused` pauses it, and `strimzi.io/restart` (an annotation) restarts it.

## Why this way? / Other options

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
