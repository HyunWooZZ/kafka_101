# L11 · Follow the Database

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 9, "Building Data Pipelines", then Debezium's [PostgreSQL connector overview](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-overview)<br>
> 🎯 Quests: [L11-1](../quests/L11-1.md) 🟢 · [L11-2](../quests/L11-2.md) 🔵 · [L11-3](../quests/L11-3.md) 🔵 · [L11-4](../quests/L11-4.md) 💀 · [L11-5](../quests/L11-5.md) 🧠 · [L11-6](../quests/L11-6.md) 🔵 · [L11-7](../quests/L11-7.md) 💀<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Not everything the studio knows is an event. Player profiles, levels, and coins live in PostgreSQL, owned by the game backend. Analytics wants them next to the events in the lakehouse, and the shop's purchase service must tell the studio about every sale without ever announcing one that did not happen.

Both problems have the same answer: read the database's own change log. **Change data capture** (CDC) with Debezium turns every committed change into a Kafka record, in commit order, without touching the application.

## Core ideas

### 1. Logical replication, slots, and publications

PostgreSQL writes every change to its write-ahead log (WAL). With `wal_level=logical` (set in the lab), a **logical decoding** plugin (`pgoutput`, built in) turns WAL into row changes. A **publication** says which tables a consumer receives; a **replication slot** remembers how far that consumer has confirmed, and PostgreSQL keeps all WAL after that point until it does.

![Timeline: the database writes WAL all the time. While the connector is paused, the slot stays where it is and the WAL on disk grows. When the connector catches up and confirms, the slot moves and the WAL is freed.](../figures/l11-slot.svg)

1. The connector reads changes and confirms how far it got. The slot remembers that position.
2. The connector is paused. It confirms nothing, so the slot stays.
3. The database goes on writing and may not delete anything after the slot's position: the disk fills up.
4. The connector is back, reads everything it missed, and confirms.
5. The slot moves, and PostgreSQL can free the old WAL.

### 2. Snapshot, then stream

A new connector first snapshots the table (records with `op: r`) at a consistent LSN, then streams changes from the slot from exactly that LSN (`c`, `u`, `d`). A delete is followed by a **tombstone** (a record with a null value) so that log compaction can forget the key.

![Two timelines. A row changes at LSN 105 while the connector copies the table as of 100. Streaming from 120, after the copy, misses the change. Streaming from 100, the copy's own position, gets it.](../figures/l11-snapshot.svg)

1. The connector starts to copy the table as it was at LSN 100. That takes a while.
2. Player p7 changes at 105. The copy shows the table as of 100, so it does not have this change.
3. If streaming started where the log is after the copy, at 120, the change at 105 would be in neither part.
4. Instead, the slot keeps the log from 100 on, the position of the copy.
5. p7 changes at 105, as before.
6. Streaming starts at 100 and gets the change.

### 3. From envelopes to rows

A Debezium record is an envelope: `before`, `after`, `source` (LSN, transaction, timestamp), and `op`. The `ExtractNewRecordState` transform flattens it to the `after` row and can add envelope fields as columns (`__op`, `__lsn`) and mark deletes (`__deleted`). An append-only **changelog table** of such rows never loses history; "current state" is a query.

![An update record's after part becomes the row, its op and lsn become columns. A delete has nothing in after, so the row is marked with __deleted true. Without the mark the table would still show the old coins.](../figures/l11-envelope.svg)

1. The transform takes the `after` part: this is the row as it is now.
2. Operation and position become columns, so that a query can find the newest change.
3. A delete has no `after`. The transform takes what `before` has, which is at least the key, and sets `__deleted`.
4. Without the mark, the delete leaves no row at all, and the newest row still says that p7 has 5 coins.

### 4. The outbox

Saving an order and publishing an event are two writes to two systems; no protocol makes them atomic. The **outbox pattern** writes the event into an `outbox` table in the same database transaction as the order. CDC publishes committed outbox rows, and Debezium's **outbox event router** sends each one to the topic its `aggregatetype` names, with its `payload` as the value.

![Two timelines. With two separate writes the service saves the order and crashes before it sends the event, which is lost. With an outbox the order and the event are saved in one transaction, and CDC delivers the event after the crash.](../figures/l11-outbox.svg)

1. The service saves the order in the database.
2. It crashes before it sends the event. The order exists, and Kafka never hears of it.
3. With an outbox, one database transaction saves the order and the event: both or neither.
4. The service may crash now. CDC reads the committed outbox row from the log.
5. The event reaches the topic.

### 5. Personal data: mask at the source

CDC copies a table, and copies are where personal data gets out: into a topic with its own readers and retention, into Parquet files and their old snapshots, into backups of both. Whatever a source connector writes in the clear is already out, however well the last step hides it.

Every step of the pipeline could hide a column. The earlier it happens, the fewer copies exist:

| Where | What still holds the real value |
|---|---|
| A PostgreSQL publication with a column list (not with `REPLICA IDENTITY FULL`) | the database only |
| The source connector's column settings (Debezium) | the database and the connector's memory |
| A transform in the sink | the topic, its replicas, every other consumer |
| A masking view or policy in the query engine | the topic and the table's files |

![Four places to hide a column, from the publication to a query view. The later it happens, the more of database, connector, topic, and table files hold the real value.](../figures/l11-where-pii.svg)

1. The publication leaves the column out: the real value never leaves the database.
2. The connector changes it: the real value was in the connector's memory, and in nothing that is stored.
3. The sink changes it: the topic has the real value, and so has everybody who can read the topic.
4. The query engine hides it: the topic and the table's files both have the real value.

Debezium changes a captured column before it writes the record, for the snapshot and the stream, in `before` and `after`:

- `column.include.list` / `column.exclude.list`: publish only these columns, or all but these (one or the other).
- `column.mask.with.<n>.chars`: replace the value with `<n>` asterisks.
- `column.mask.hash.v2.<algorithm>.with.salt.<salt>`: replace it with a salted hash.

**Pseudonym or nothing?** A value nobody needs should not leave. A value that is only compared, joined, or counted can be a **pseudonym**: equal values get equal pseudonyms. A hash without a salt does not protect an email address or a phone number, because both can be listed: hash the list, compare, done. A salt stops that for as long as it stays secret. Pseudonyms are still personal data (whoever holds the salt can go back), so access rules still apply.

`REPLICA IDENTITY FULL` makes PostgreSQL log the whole old row with every update and delete. Consumers get a complete `before`, and personal data gets a second way out. It also rules out a publication with a column list: the list must cover the replica identity, so PostgreSQL would refuse every update and delete on the table, the backend's included.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L11-1 Snapshot, then stream

Run `quest check L11-2` once (it creates the `players` table and starts your connectors), then watch the topic in one terminal:

```bash
# Every new change from now on, with its key; Ctrl-C ends it
kubectl -n kafka exec -it studio-broker-0 -- bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic cdc.public.players --formatter-property print.key=true
```

and change two rows in another:

```bash
kubectl -n kafka exec -it deploy/postgres -- psql -U studio -d studio \
  -c "UPDATE players SET coins = coins + 1 WHERE player_id = 'p1'" \
  -c "DELETE FROM players WHERE player_id = 'p2'"
```

The snapshot's records are at the start of the topic:

```bash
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

### 🔵 L11-6 Nobody needs the phone number

See what another team sees when it reads the topic (Avro strings are plain UTF-8, so the console shows them):

```bash
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic crm.public.accounts --from-beginning --max-messages 3
```

And what analytics asks of the table, once the email column holds pseudonyms:

```sql
-- make duckdb
SELECT country, count(*) AS accounts, count(DISTINCT email) AS people
FROM (SELECT * FROM lake.studio.accounts_changelog
      QUALIFY row_number() OVER (PARTITION BY player_id ORDER BY __lsn DESC) = 1 AND __deleted = 'false')
GROUP BY country;
```

A salt to use: `openssl rand -hex 16`.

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
- **Where to mask:** a publication with a column list (`CREATE PUBLICATION ... FOR TABLE accounts (player_id, country, plan)`, PostgreSQL 15+, with `publication.autocreate.mode: disabled`) keeps a value inside the database, but it cannot hash, and the table needs `REPLICA IDENTITY DEFAULT` first: with `FULL`, PostgreSQL answers the backend's updates and deletes with an error. Debezium's column settings can, and they cover the snapshot. Transforms in the sink are the last resort: use them for a second, stricter copy, not as the only protection.
- **When somebody does need the real value** (support, fraud), encrypt the field instead of hashing it: client-side field-level encryption puts the key in a key management service, and access to the key is access to the value. Throwing one player's key away then deletes that player's data everywhere at once (crypto-shredding).
- **Hash, tokenize, or encrypt?** A hash needs no lookup but its salt can never change without breaking joins. A token vault can revoke and rotate, and is one more service that must be up. Debezium's salt is part of a property name, which Kafka's config providers do not fill in, and Kafka Connect logs it at every start (it hides only passwords). Restrict who can read connector configurations and the workers' logs.
- **A heartbeat without a table:** `accounts-source.yaml` can keep its slot moving with `SELECT pg_logical_emit_message(false, 'heartbeat', now()::varchar)` (PostgreSQL 14+) as `heartbeat.action.query`. The message goes through the WAL like a row, but needs no table and no place in the publication, and `message.prefix.exclude.list: heartbeat` keeps it out of Kafka.
- **Outbox alternatives:** "listen to yourself" (write the event first and build the order from it) and transactional producers with idempotent consumers. The outbox wins when the database is the source of truth.

## What changed since the book

The book's chapter 9 mentions CDC and Debezium briefly. Since then, PostgreSQL's built-in `pgoutput` replaced external decoding plugins, Debezium became the default open-source CDC stack (now under the Commonhaus Foundation), and CDC into lakehouse tables became a standard way to build the analytics copy of operational data.

## Official docs

- Debezium PostgreSQL connector: <https://debezium.io/documentation/reference/stable/connectors/postgresql.html>
- New record state extraction: <https://debezium.io/documentation/reference/stable/transformations/event-flattening.html>
- Outbox event router: <https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html>
- Debezium's column settings (`column.*`): <https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-connector-properties>
- PostgreSQL publications with column lists: <https://www.postgresql.org/docs/17/logical-replication-col-lists.html>
- PostgreSQL replication slots: <https://www.postgresql.org/docs/17/logicaldecoding-explanation.html#LOGICALDECODING-REPLICATION-SLOTS>
- `max_slot_wal_keep_size`: <https://www.postgresql.org/docs/17/runtime-config-replication.html#GUC-MAX-SLOT-WAL-KEEP-SIZE>
