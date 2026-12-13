# L11 · Follow the Database

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 9, "Building Data Pipelines", then Debezium's [PostgreSQL connector overview](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-overview)
> 🎯 Quests: L11-1 🟢 · L11-2 🔵 · L11-3 🔵 · L11-4 💀 · L11-5 🧠
> 📜 SLA and SLOs: see `quest show L11-2` and [how grading works](../slo.md)

## The story

Not everything the studio knows is an event. Player profiles, levels, and coins live in PostgreSQL, owned by the game backend. Analytics wants them next to the events in the lakehouse, and the shop's purchase service must tell the studio about every sale without ever announcing one that did not happen.

Both problems have the same answer: read the database's own change log. **Change data capture** (CDC) with Debezium turns every committed change into a Kafka record, in commit order, without touching the application.

## Core ideas

### 1. Logical replication, slots, and publications

PostgreSQL writes every change to its write-ahead log (WAL). With `wal_level=logical` (set in the lab), a **logical decoding** plugin (`pgoutput`, built in) turns WAL into row changes. A **publication** says which tables a consumer receives; a **replication slot** remembers how far that consumer has confirmed, and PostgreSQL keeps all WAL after that point until it does.

### 2. Snapshot, then stream

A new connector first snapshots the table (records with `op: r`) at a consistent LSN, then streams changes from the slot from exactly that LSN (`c`, `u`, `d`). A delete is followed by a **tombstone** (a record with a null value) so that log compaction can forget the key.

### 3. From envelopes to rows

A Debezium record is an envelope: `before`, `after`, `source` (LSN, transaction, timestamp), and `op`. The `ExtractNewRecordState` transform flattens it to the `after` row and can add envelope fields as columns (`__op`, `__lsn`) and mark deletes (`__deleted`). An append-only **changelog table** of such rows never loses history; "current state" is a query.

### 4. The outbox

Saving an order and publishing an event are two writes to two systems; no protocol makes them atomic. The **outbox pattern** writes the event into an `outbox` table in the same database transaction as the order. CDC publishes committed outbox rows, and Debezium's **outbox event router** sends each one to the topic its `aggregatetype` names, with its `payload` as the value.

## Quests

### 🟢 L11-1 Snapshot, then stream

Run `quest check L11-2` once (it creates the `players` table and starts your connectors), then watch the topic and change a row yourself:

```bash
kubectl -n kafka exec -it deploy/postgres -- psql -U studio -d studio \
  -c "UPDATE players SET coins = coins + 1 WHERE player_id = 'p1'" \
  -c "DELETE FROM players WHERE player_id = 'p2'"
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic cdc.public.players --from-beginning --max-messages 5
```

The values are Avro; the schema registry has the schemas (`curl localhost:30081/subjects`).

### 🔵 L11-2 The changelog table

Fix the sink in `connect/players-changelog.yaml`. quest recreates `players` with 2000 rows, applies both connector files, makes 4000 inserts, updates, and deletes, and compares the latest row per player in your table with the database. Try the view yourself:

```sql
-- make duckdb
SELECT * FROM lake.studio.players_changelog
QUALIFY row_number() OVER (PARTITION BY player_id ORDER BY __lsn DESC) = 1
    AND __deleted = 'false';
```

### 🔵 L11-3 The outbox

Fix the purchase service and `connect/outbox-source.yaml`. quest recreates the `orders` and `outbox` tables, applies your connector, and feeds 30,000 game events to your service; the payment provider (`Payments.java`) declines 10% of payments. Then quest compares `game.purchases` with the purchases that were paid.

### 💀 L11-4 The slot that ate the disk

Same connectors as L11-2. quest pauses `players-source` for 15 seconds during the changes, resumes it, then writes 64 MB to `audit_log` while `players` is quiet, and measures what your slot keeps:

```sql
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn))
FROM pg_replication_slots;
```

### 🧠 L11-5 Interview prep

Answer the quiz in `NOTES.md`, then read the next section.

## Inspect and change settings

Debezium's side has state in two places, the connectors and PostgreSQL:

```bash
kubectl -n kafka get kafkaconnector
curl -s http://localhost:30083/connectors/players-source/status | jq '.connector.state, [.tasks[].state]'
curl -s http://localhost:30083/connectors/players-source/config | jq .
kubectl -n kafka exec deploy/postgres -- psql -U studio -d studio -c "SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots"
kubectl -n kafka exec deploy/postgres -- psql -U studio -d studio -c "SELECT pubname, puballtables FROM pg_publication"
```

Change a connector by editing its file and applying it (`kubectl -n kafka apply -f`); Strimzi updates it in place. A replication slot outlives its connector: one nobody reads keeps WAL on the database's disk, which is why quest removes connectors between attempts.

## Why this way? / Other options

- **Why not poll with `updated_at`?** Polling misses deletes and intermediate versions, depends on every writer, and loads the database. The WAL already has everything.
- **Upserts instead of a changelog:** an upserted table (equality deletes in Iceberg) equals the source without a fold. The Apache Iceberg sink does not upsert yet, so the lab does it in Act 4 with Flink, which writes Iceberg upserts natively.
- **Other CDC routes:** Flink CDC reads the WAL directly into Flink jobs; managed services (Confluent's connectors, cloud DMS) run Debezium-like capture for you. The slot and WAL trade-offs are the same everywhere.
- **Outbox alternatives:** "listen to yourself" (write the event first and build the order from it) and transactional producers with idempotent consumers. The outbox wins when the database is the source of truth.

## What changed since the book

The book's chapter 9 mentions CDC and Debezium briefly. Since then, PostgreSQL's built-in `pgoutput` replaced external decoding plugins, Debezium became the default open-source CDC stack (now under the Commonhaus Foundation), and CDC into lakehouse tables became a standard way to build the analytics copy of operational data.

## Official docs

- Debezium PostgreSQL connector: <https://debezium.io/documentation/reference/stable/connectors/postgresql.html>
- New record state extraction: <https://debezium.io/documentation/reference/stable/transformations/event-flattening.html>
- Outbox event router: <https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html>
- PostgreSQL replication slots: <https://www.postgresql.org/docs/17/logicaldecoding-explanation.html#LOGICALDECODING-REPLICATION-SLOTS>
- `max_slot_wal_keep_size`: <https://www.postgresql.org/docs/17/runtime-config-replication.html#GUC-MAX-SLOT-WAL-KEEP-SIZE>
