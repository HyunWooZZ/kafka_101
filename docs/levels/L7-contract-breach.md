# L7 · Contract Breach

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 3, "Schema evolution" in the Avro section; then the registry's [schema evolution and compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)<br>
> 🎯 Quests: [L7-1](../quests/L7-1.md) 💀 · [L7-2](../quests/L7-2.md) 🔵 · [L7-3](../quests/L7-3.md) 🔵 · [L7-4](../quests/L7-4.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

L6 put a contract on `game.events`. Now other teams want to change it. The matchmaking team has seven schema changes queued for Friday. Finance redeploys its consumers once a month, and the analytics team replays `game.events` from the beginning whenever its models change, so v1 records must stay readable for as long as the topic keeps them.

The registry can refuse a change, but only by the rule you give it. Its default lets through a change that breaks finance.

## Core ideas

### 1. Two directions, two kinds of reader

Every change has to be checked in both directions:

| Question | Name | Who gets hurt if the answer is no |
|---|---|---|
| Can **new** code read **old** data? | BACKWARD | consumers that were upgraded, and every replay of old data |
| Can **old** code read **new** data? | FORWARD | consumers that were not upgraded yet |
| Both | FULL | nobody |

Adding a field with a default is safe both ways. Adding a field without a default breaks new readers of old data. Dropping a field that has no default breaks old readers of new data. Changing a type breaks both.

Both kinds of reader exist during every release, because nobody upgrades at the same moment:

![Timeline of a release: analytics upgrades to v2 before the producer and reads old v1 data with new code. The producer releases v2, and finance, which upgrades late, reads new data with old code.](../figures/l7-two-readers.svg)

1. Analytics releases its new code, which expects v2.
2. The producer still writes v1, and a replay will always bring old records back: **new code, old data**. Only a BACKWARD-compatible change survives this.
3. The producer releases v2.
4. Finance has not upgraded yet: **old code, new data**. Only a FORWARD-compatible change survives this.

### 2. Latest only, or every version

`BACKWARD`, `FORWARD`, and `FULL` compare a new schema with the **latest** version only. The `_TRANSITIVE` variants compare it with **every** version in the subject. A chain of changes can be compatible at each step and still end up unable to read the first version's data. If the topic keeps old data (retention, compaction, replays), only a transitive mode protects it.

### 3. Deploy order follows from the mode

| Mode | Deploy first | Why |
|---|---|---|
| BACKWARD | consumers | new readers can read old and new data; old readers might not read new data |
| FORWARD | producers | old readers can read new data |
| FULL | either | both directions hold |

### 4. A breaking change becomes a new contract

Some changes are worth breaking compatibility for, such as money with a currency. They do not go into the old subject. They get a new topic (and subject), filled from the old one by an **upcaster**, and readers move over one by one. The old topic is retired when its last reader has moved and its retention has passed.

![Timeline: an upcaster copies the old v2 topic into a new v3 topic. Finance moves early, analytics late. The old topic is retired only after analytics has moved.](../figures/l7-new-contract.svg)

1. The upcaster reads the old topic from the beginning and writes every event into the new topic as v3. Producers and readers notice nothing.
2. Finance moves to the new topic when it is ready.
3. Analytics moves much later. Until then it needs the old topic: retiring it too early breaks analytics.
4. The last reader has moved, and the retention has passed. Now the old topic can go.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 💀 L7-1 The other team's release

The proposals are in `levels/L7-contract-breach/proposals/`. Write **L7-1 Prediction** first. To see and set the compatibility:

```bash
make schema-registry
curl -s http://localhost:30081/config                                   # global default
curl -s "http://localhost:30081/config/game.events-value?defaultToGlobal=true"
curl -s -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data '{"compatibility": "<LEVEL>"}' http://localhost:30081/config/game.events-value
```

`quest check L7-1` starts the subject over with v1 under your setting and replays the release. You can also try a single proposal by hand:

```bash
curl -s -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data "$(jq -n --rawfile s levels/L7-contract-breach/proposals/p3-drop-amount.avsc '{schema: $s}')" \
  http://localhost:30081/compatibility/subjects/game.events-value/versions | jq .
```

### 🔵 L7-2 Catch it before merge

In your own fork, a workflow like this runs your check on every pull request that touches a schema (the registry URL would be your team's):

```yaml
name: schema-check
on:
  pull_request:
    paths: ["schemas/**.avsc"]
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v5
        with: {distribution: temurin, java-version: "25"}
      - run: |
          ./gradlew --quiet :levels:L7-contract-breach:schemacheck:installDist
          for f in schemas/*.avsc; do
            levels/L7-contract-breach/schemacheck/build/install/schemacheck/bin/schemacheck \
              -registry "$REGISTRY_URL" -subject "$(basename "$f" .avsc)-value" -schema "$f"
          done
        env:
          REGISTRY_URL: ${{ secrets.REGISTRY_URL }}
```

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What we chose:** `FULL_TRANSITIVE` on the subject, because the topic has readers on both sides of every deploy and keeps old data. A CI check that asks the registry (`/compatibility/subjects/{s}/versions`, every version the mode covers) before merge. For a change that must break the contract, a new topic and an exactly-once upcaster. The upcaster registers v3 once, before any traffic, and its serializer runs with `auto.register.schemas=false`, so no record can change the contract by accident.

| Option for a breaking change | What it costs | When it fits |
|---|---|---|
| New topic + upcaster (our choice) | A second topic for a while, a processor to run | Many readers who move at different times |
| Producer writes both topics (dual write) | Two writes that can disagree after a crash | Only with transactions spanning both topics |
| Change in place, everyone redeploys at once | Coordination, and a window where some readers break | One team owns every reader |
| Upcast in every consumer (read v2, convert) | Conversion code copied into each consumer | A few readers, all in one codebase |

| Compatibility | Protects | Typical use |
|---|---|---|
| BACKWARD (default) | upgraded readers | Kafka Streams and Flink state, consumers deployed first |
| FORWARD | readers not yet upgraded | many consumers, producers deployed first |
| FULL_TRANSITIVE | everyone, all data | shared event topics kept for a long time |
| NONE | nobody | development, or a subject being replaced |

**In production today:** schemas live in a repository next to the code, CI checks them against the registry, and a pipeline registers them (with `auto.register.schemas=false` in producers). Confluent's data contracts add rules and metadata on top of compatibility for what types cannot express, such as "amount is never negative".

## What changed since the book

- The book shows Avro evolution and the registry briefly; registries now also handle Protobuf and JSON Schema, each with its own compatibility rules.
- **Data contracts** (rules, metadata, migration rules that upcast between major versions inside the client) build on compatibility groups in newer Confluent registries.
- Many teams keep schemas in Git as the source of truth and treat the registry as a deployment target.

## Official docs

- [Schema evolution and compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Schema Registry API: compatibility and config](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
- [Avro specification: schema resolution](https://avro.apache.org/docs/1.12.0/specification/#schema-resolution)
- [Confluent's `RestService`](https://docs.confluent.io/platform/current/schema-registry/develop/api.html), the registry's REST API from Java (`testCompatibility`)
