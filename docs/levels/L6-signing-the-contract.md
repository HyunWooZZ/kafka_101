# L6 · Signing the Contract

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 3, "Serializers" (Avro and Schema Registry)<br>
> 🎯 Quests: [L6-1](../quests/L6-1.md) 🟢 · [L6-2](../quests/L6-2.md) 🔵 · [L6-3](../quests/L6-3.md) 💀 · [L6-4](../quests/L6-4.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Act 1 kept `game.events` correct. Now other teams depend on it: finance sums purchases, analytics builds player funnels. Their complaint is not loss or duplicates but meaning. *"Is `amount` in cents or dollars? Which fields can be missing? You added a field last week and our job crashed."* JSON with no contract leaves every reader guessing, and every change breaks someone.

You become the owner of the studio's data contracts. The contract is a schema, kept in **Schema Registry**, and every record says which schema it was written with.

## Core ideas

### 1. The schema lives in the registry, the record carries its ID

A record in the **Confluent wire format** is:

```
byte 0       magic byte, always 0
bytes 1-4    schema ID, a big-endian int32 that the registry assigned
bytes 5-     the body, encoded with that schema (Avro here)
```

The schema itself is not in the record. A producer registers it (or looks it up) once and then writes only the ID; a reader fetches the schema for an ID once and caches it. A schema never changes for a given ID, so the cache never goes stale.

### 2. Subjects: where compatibility is checked

The registry stores schemas under **subjects**, and each subject is a list of versions. The default **TopicNameStrategy** uses `<topic>-value` (and `<topic>-key`), so one topic has one evolving schema, and compatibility rules (L7) apply per topic. Other strategies (`RecordNameStrategy`, `TopicRecordNameStrategy`) allow several event types per topic, at the cost of weaker per-topic guarantees.

Confluent's `KafkaAvroSerializer` registers the schema and writes the header for you by default. Know that it does: L7 turns automatic registration off.

### 3. Writer schema and reader schema

Avro bodies carry no field names, only values in schema order, so a reader **must** know the writer's schema to read the bytes. It also has a schema of its own: the shape its code expects. **Schema resolution** maps one onto the other:

| Writer has | Reader has | Result |
|---|---|---|
| field | same field | the value |
| field | (nothing) | skipped |
| (nothing) | field with a default | the reader's default |
| (nothing) | field without a default | error: incompatible |

This is how a consumer built for v2 reads v1 records: `platform` was not written, so it gets v2's default, `"unknown"`.

![Three cases. A v2 reader of v1 bytes gets platform from the default. A v1 reader of v2 bytes skips platform. A reader whose new field has no default gets an error.](../figures/l6-resolution.svg)

1. A field that both schemas have arrives as it was written.
2. v2's reader wants `platform`, and v1 never wrote it. The reader's default fills it: `"unknown"`.
3. The other way round, v2 wrote `platform`, and v1's reader does not know it. It is skipped.
4. Without a default there is nothing to put into the field, and the record cannot be read.

### 4. The registry is a dependency at startup and at every new ID

Producers need the registry to register; consumers need it the first time they see an ID. Once warm, both run without it. A registry outage therefore hurts exactly when something changes: a deploy, a restart, or a new schema version. That is the moment L6-3 picks.

![Timeline: the producer registers v1 and v2, the consumer looks up ID 1 once. The registry goes down. Records with ID 1 are fine, but the first record with ID 2 cannot be read, because the consumer never saw that ID.](../figures/l6-new-id.svg)

1. The producer registers schema v1 and gets ID 1.
2. The consumer meets ID 1 for the first time, asks the registry, and remembers the answer.
3. The producer registers v2 and gets ID 2. No record uses it yet, so the consumer does not know it.
4. The registry goes down. Records with ID 1 still work. Then the first record with ID 2 arrives.
5. The consumer has never seen ID 2 and cannot ask. It cannot read this record until the registry is back.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L6-1 Read the bytes

Write **L6-1 Prediction** first. Then:

```bash
make schema-registry

# A topic of its own, so the quests' topics stay untouched
kubectl -n kafka exec studio-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic l6.bytes --partitions 1 --replication-factor 3

# Five Avro events; loggen registers schema v1 under l6.bytes-value
loggen -brokers localhost:30093,localhost:30094,localhost:30095 -topic l6.bytes -format avro \
  -limit 5 -http '' -ledger .quest/l6-1-ledger.csv -dials '{"rate":5,"schema_version":1}'

# What the registry knows
curl -s http://localhost:30081/subjects
curl -s http://localhost:30081/subjects/l6.bytes-value/versions/latest | jq .

# The raw bytes of one record
kubectl -n kafka exec studio-broker-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic l6.bytes --from-beginning --max-messages 1 --timeout-ms 10000 | xxd | head

# The same kind of event as JSON, for comparison
loggen -sink stdout -limit 5 -http '' -ledger /dev/null | head -1 | wc -c
```

Label the magic byte, the schema ID, and where the body starts. Compare the sizes, then read the format comparison below and fill in **L6-1 Observation**.

| | Avro | Protobuf | JSON Schema |
|---|---|---|---|
| In the bytes | values only, in schema order | field numbers (tags) and values | field names and values, as text |
| Reader needs the writer's schema | yes | no (unknown tags are skipped) | no |
| Evolution rules | defaults and resolution | never reuse a tag number | weakest: open or closed content models |
| Wire format extra | magic byte + ID | magic byte + ID + message indexes | magic byte + ID |
| Common use | data pipelines, lakehouse tables | services and RPC, shared with Kafka | teams starting from JSON |

## Inspect and change settings

The registry's state is plain REST, at `localhost:30081`:

```bash
curl -s http://localhost:30081/subjects | jq .
curl -s http://localhost:30081/subjects/game.events-value/versions | jq .
curl -s http://localhost:30081/subjects/game.events-value/versions/latest | jq '.id, .version'
curl -s http://localhost:30081/schemas/ids/1 | jq -r .schema | jq .
```

The serializer's own settings (`auto.register.schemas`, `use.latest.version`, the subject name strategy) go in the producer's `Properties`, and the client logs them at startup (`KafkaAvroSerializerConfig values:`). Compatibility, the registry's per-subject rule, is L7's topic.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What we chose:** Avro with Confluent Schema Registry, TopicNameStrategy, producers registering at startup, and consumers caching writer schemas by ID and resolving them into their own reader schema. A consumer that cannot fetch a schema waits and retries instead of skipping the record or exiting.

| Option | What you get | What it costs |
|---|---|---|
| Schema Registry + Avro (our choice) | Small records, enforced compatibility, readers that adapt to old data | A registry to run, a dependency at deploy time |
| Schema Registry + Protobuf | Tag-based evolution that forgives more, codegen in every language | Larger records, a less direct mapping to tables |
| JSON with a schema in a wiki | Nothing to run | No enforcement: every change is found by a broken consumer |
| Schema embedded in every record | Self-describing records | Every record pays the schema's size again |
| Auto-registration off, register from CI | Producers can never publish an unreviewed schema | Schema changes need a pipeline (L7) |

On waiting versus skipping: skipping a record you cannot read keeps the lag low and the data wrong. If a record can never be read (a poison pill), it belongs in a dead-letter topic, which is L8, not in a log line.

**In production today:** Confluent Schema Registry (or Confluent Cloud's), Apicurio, and Karapace all implement the same REST API and wire format, so clients work with any of them. Many teams turn off `auto.register.schemas` in production and register from CI, and use `use.latest.version` for producers.

## What changed since the book

- **Data contracts**: newer Confluent registries attach metadata and rules (such as validation or field-level encryption) to a subject, so a schema carries more than types.
- **Schema contexts and GUIDs**: registries can be split into contexts, and newer versions also identify schemas by GUID; the classic 4-byte ID is still the default on the wire.
- **The registry in the lakehouse**: Avro and Protobuf schemas now also become table schemas when topics land in Iceberg (Act 3).

## Official docs

- [Schema Registry overview](https://docs.confluent.io/platform/current/schema-registry/index.html) and [wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format)
- [Subject name strategies](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#subject-name-strategy)
- [Avro specification: schema resolution](https://avro.apache.org/docs/1.12.0/specification/#schema-resolution)
- [Confluent's Avro serializer and deserializer](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/serdes-avro.html) and [Apache Avro's Java API](https://avro.apache.org/docs/1.12.0/api/java/)
