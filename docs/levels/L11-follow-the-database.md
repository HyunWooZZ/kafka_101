# L11 · Follow the Database

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 9, "Building Data Pipelines", then Debezium's [PostgreSQL connector overview](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-overview)
> 🎯 Quests: L11-1 🟢 · L11-2 🔵 · L11-3 🔵 · L11-4 💀 · L11-5 🧠
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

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

`quest show` is the brief for each quest: the traffic, the steps, where the code is, the SLOs, and which section of this page to read first. Below is only what a terminal shows badly: commands, longer reading, and tables.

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

The view quest compares with the database, to try yourself:

```sql
-- make duckdb
SELECT * FROM lake.studio.players_changelog
QUALIFY row_number() OVER (PARTITION BY player_id ORDER BY __lsn DESC) = 1
    AND __deleted = 'false';
```

### 💀 L11-4 The slot that ate the disk

The noise goes to the table `audit_log`. What your slot keeps, which is what quest measures:

```sql
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn))
FROM pg_replication_slots;
```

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

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Why not poll with `updated_at`?** Polling misses deletes and intermediate versions, depends on every writer, and loads the database. The WAL already has everything.
- **Upserts instead of a changelog:** an upserted table (equality deletes in Iceberg) equals the source without a fold. The Apache Iceberg sink does not upsert yet, so the lab does it in Act 4 with Flink, which writes Iceberg upserts natively.
- **Other CDC routes:** Flink CDC reads the WAL directly into Flink jobs; managed services (Confluent's connectors, cloud DMS) run Debezium-like capture for you. The slot and WAL trade-offs are the same everywhere.
- **Charge outside the transaction:** a call to another service can take seconds, and a transaction that waits for it holds a connection and its locks. Charge first, with an ID that makes a repeated charge harmless, then save the order and its event together.
- **Cleaning the outbox:** the table grows with every event. Delete published rows on a schedule, or drop old partitions; the event router ignores deletes. Deleting a row in the transaction that inserts it also works, because CDC reads the WAL, but a new snapshot then has nothing to resend.
- **Outbox alternatives:** "listen to yourself" (write the event first and build the order from it) and transactional producers with idempotent consumers. The outbox wins when the database is the source of truth.

## What changed since the book

The book's chapter 9 mentions CDC and Debezium briefly. Since then, PostgreSQL's built-in `pgoutput` replaced external decoding plugins, Debezium became the default open-source CDC stack (now under the Commonhaus Foundation), and CDC into lakehouse tables became a standard way to build the analytics copy of operational data.

## Official docs

- Debezium PostgreSQL connector: <https://debezium.io/documentation/reference/stable/connectors/postgresql.html>
- New record state extraction: <https://debezium.io/documentation/reference/stable/transformations/event-flattening.html>
- Outbox event router: <https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html>
- PostgreSQL replication slots: <https://www.postgresql.org/docs/17/logicaldecoding-explanation.html#LOGICALDECODING-REPLICATION-SLOTS>
- `max_slot_wal_keep_size`: <https://www.postgresql.org/docs/17/runtime-config-replication.html#GUC-MAX-SLOT-WAL-KEEP-SIZE>
