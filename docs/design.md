# Design

> A learning game: you are the on-call data engineer of a fictional game studio, and you learn Kafka and today's streaming stack by keeping real-time events correct while failures are injected.
> As of 2026-12. Versions and feature status are listed with sources under [Technology baseline](#technology-baseline-2026-12).
> 한국어: [설계 (한국어)](ko/design.md)

## 1. Principles

1. **The book plus today's practice.** Levels follow *Kafka: The Definitive Guide* (2nd ed., 2021) chapter by chapter. Each level adds what changed since the book (KRaft, the new consumer group protocol, share groups, lakehouse integration, schema evolution) as a **"What changed since the book"** section.
2. **Graded by a ledger.** Whatever produces data records exactly what it produced. The referee compares the learner's results (a topic, a database, later an Iceberg table) with that ledger and counts loss, duplicates, and corruption exactly. Nobody grades by eye, including the learner's own logs.
3. **Failures are injected, not described.** Data failures (duplicates, late events, hot keys, poison messages, schema changes) come from the generator's dials. Infrastructure failures (broker crashes, frozen brokers, crashing or stalled consumer instances) come from `quest`.
4. **Learners write the code, without AI.** Starter code with `TODO`s that ask questions instead of giving answers, hints that point to concepts and official docs, and reference solutions kept on a separate branch.
5. **One runtime.** Every quest runs on the same Kubernetes lab (k3s + Strimzi), in Codespaces, in CI, and on any Linux machine.

## 2. Architecture

```
 ① Sources (what loggen and quest's game servers simulate)
    game servers ───────────── produce events ──────────────┐
    operational DB (PostgreSQL) ── CDC (Debezium, Act 3) ───┤
                                                            ▼
 ② Transport           Kafka 4.x on k3s (Strimzi, 3 KRaft nodes)
                                                            │
 ③ Processing          the learner's producer / consumer / processor,
                       connector configs (Act 3), Flink SQL (Act 4),
                       and cluster resources: rules, users, rebalances (Act 5)
                                                            │
 ④ Results             a topic · PostgreSQL · Iceberg tables · alerts
                                                            │
 ⑤ Grading     ledger (what ① really produced) ─▶ referee ◀─┘
                                                     │
                                SLIs vs SLOs → score (record/)

 quest: runs the learner's program (one or many instances), injects failures,
        waits for recovery, calls the referee, and keeps progress.
```

- **Two kinds of sources.** Applications writing events straight to Kafka (game servers), and changes captured from an operational database (DB → Kafka). Most real pipelines start with one of these.
- **Two roles for the database.** The source of CDC (Act 3) and the sink that consumer quests write to.

## 3. Game design

### World

The learner joins **Partition Studio** as a data engineer. Each Act brings more traffic, harsher failures, and more responsibility: on-call rookie → owner of data contracts → lakehouse → real-time dashboard → platform owner.

### Quest types

| Type | What it is | Example |
|---|---|---|
| 🟢 tutorial | Guided exploration with the tools; graded on notes | Watch partition assignment as consumers join |
| 🔵 mission | A goal and SLOs; the learner chooses how | Make the dashboard count every purchase once |
| 💀 boss fight | A mission while failures are injected | Keep the SLA while consumer pods crash |
| 🧠 quiz | Interview-style questions answered in your own words | Does `acks=all` mean nothing is ever lost? |
| 🗺️ exploration | Compare and research instead of building (later Acts) | Tableflow vs Iceberg Topics vs Connect sink |

### How quests are graded

Each level states an **SLA** (the promise to another team in the story). Each quest states **SLOs** on SLIs the referee measures. See [SLA, SLO, SLI](slo.md).

| Quest kind | Learner provides | quest does | Referee measures |
|---|---|---|---|
| producer | a program that ships events | runs it once, injects broker crashes | lost, duplicated, latency (ledger vs topic) |
| consumer | a program run as N instances in a group | produces traffic, crashes/restarts/freezes instances | missing and duplicate effects in PostgreSQL, lag, catch-up time |
| processor | a program reading one topic and writing another | same as consumer | lost and duplicated records in the output, read with `read_committed` |
| traffic | a topic configured by the learner | produces with `acks=all` while freezing brokers | acknowledged records that were lost |
| inspection | a topic created or fixed, or an answer found | prepares data, then inspects | topic layout and configs, data intact, answer correct |

Scores: hints share the points between the full score and a floor of a quarter, with weights rising from 0.7 to 1.3 (later hints give more away), so opening every hint leaves the floor. The best score is kept.

## 4. Runtime

### Stage 1: GitHub Codespaces (now)

- `.devcontainer/`: Go, kubectl, docker-in-docker, k3d. VS Code's AI features are off by default.
- Machine: **4 cores / 16 GB** (`hostRequirements`).
- **One runtime: k3s.** k3d runs k3s; the Strimzi operator runs Kafka; PostgreSQL runs next to it. `make up` is the same in Codespaces, GitHub Actions, and on Linux.
- **Local Macs are for development only.** An 8 GB Mac's Docker VM cannot hold the cluster; run Go code and `loggen -sink stdout` locally, and play in Codespaces.
- **The learner owns the record.** `quest check` grades locally; results go to `record/` (best result per quest, plus an append-only history of every check, hint, and pledge). It is git-ignored so it never enters the course repository; `quest save` commits it on purpose for the learner to push to their own fork. Caches (builds, run logs, backups) stay in `.quest/`.
- **CI verifies every level.** `.github/workflows/levels.yml` plays each level on a real cluster: the starter code must fail, and the reference solutions on the `solutions` branch must pass (`solutions/<level>/expect.txt`). A run plays only the levels a change can affect: a change under `levels/<L>/` plays level L, docs (level guides too) and unit tests play nothing, code one act owns (an `actN/` directory or an `actN_*` file) plays that act's levels, and anything else shared (Go code, the cluster, scripts) plays every level. A later push to a pull request plays only what changed since the previous push, as long as that push's run passed, and a squash merge whose tree already passed on the pull request plays nothing again (`scripts/ci-plan.sh`). Levels whose variants take 25 minutes or more in one job are split by quest (`scripts/ci-shards.txt`), and a weekly run plays everything, because images and artifacts change without us. `solutions` always matches `main`: a pull request that changes a level and its solution pushes the solution to `solutions-pr/<branch>`, which CI uses for that pull request only and which is merged into `solutions` when the pull request merges.

| Act | Adds |
|---|---|
| 1 | Kafka (3 brokers, 1 dedicated KRaft controller), PostgreSQL |
| 2 | Confluent Schema Registry |
| 3 | RustFS, Lakekeeper (Iceberg REST catalog), Kafka Connect (Iceberg sink, Debezium), Spark for one quest |
| 4 | Flink 2.3 session cluster with the SQL Gateway (plain Deployments; the Kubernetes operator would need Helm and cert-manager, which the Codespace does not have) |
| 5 | Prometheus, Grafana; Strimzi upgrades and security |

Kafka and PostgreSQL always run. Everything added after Act 1 starts only for the levels that need it: a level lists it in `level.yaml` (`needs: [schema-registry]`), and `quest` starts it before the run with `scripts/cluster.sh start <component>` (by hand: `make schema-registry`). `quest` names the running components a level does not need, and `make stop c=<component>` stops one. Act 1 uses about 7 GiB of the 16 GB Codespace (estimate: Kafka about 3.8 GiB, plus Strimzi, PostgreSQL, k3s, and VS Code); Schema Registry adds about 0.5 GiB. Measure with `kubectl top` on a real Codespace before Act 3 adds Connect, RustFS, and Lakekeeper (section 10).

### Making failures fair

CI found each of these by playing levels with known-good and known-bad code. Each one let a correct solution fail or a wrong one pass.

| Problem | What happened | Fix |
|---|---|---|
| Docker port proxy | It accepts connections while a broker is booting and drops them; Kafka clients read that as a TLS/SASL misconfiguration and stop retrying, so a correct producer lost events | k3d with `--network host`: a down broker refuses connections, like in a real cluster |
| Deleting a pod is not a crash | SIGTERM let Kafka hand off leadership in half a second, so a wrong producer config passed by luck | Crash = SIGKILL the broker JVM, confirm it died, then replace the pod (avoids CrashLoopBackOff on repeated crashes) |
| Restarted brokers are slow at first | The next quest saw p99 latency of 6-10 s from a broker still catching up on metadata as a new topic's leader | Before every quest, recreate a probe topic (so every broker leads a partition) and wait until `acks=all` writes are fast; after creating a topic, wait until every replica exists on disk |
| Concurrent schema creation | Several instances running `CREATE TABLE IF NOT EXISTS` at once fail in PostgreSQL | `studio.EnsureSchema` serializes it with an advisory lock |
| Transaction markers | A reader waiting for the last offset of a transactional topic waits forever (the last offset is a marker) | Stop at the end offsets or after a few idle seconds |
| Dual-role nodes | Freezing two of three brokers also froze two of three KRaft controllers; with no metadata quorum, no ISR change or leader election happened, so a weak replication config never lost data | One dedicated controller that no boss fight touches, plus three broker-only nodes |

### Codespaces limits (checked 2026-12)

| Item | Value | Consequence |
|---|---|---|
| Machine | 2 to 32 cores; 4 cores = 16 GB RAM | 4 cores by default |
| Free usage (personal) | Free: 120 core-hours + 15 GB-month storage per month; Pro: 180 + 20 | About 30 hours a month on 4 cores, so the guides are published outside the Codespace |
| Lifetime | Stops after 30 idle minutes (5 min to 4 h), at most 12 h; kept 30 days after stopping | `make up` restarts an existing cluster |
| External services | Tableflow, MSK, and similar need separate accounts | Exploration quests only |

### Stage 2: Arena (later)

Per-learner namespaces with a TTL on a shared Kubernetes cluster, a leaderboard, and a web UI, reusing `quest`, `loggen`, and the referee unchanged.

## 5. Event sources

- **`java/studio`**: what learner programs import (Java, see section 9). `GameServer.events()` reads the events quest's game servers write to a producer's stdin (quest keeps the ledger); `GameEvent`, `Database` (`open`, `ensureSchema`), `Schemas`, and `Fraud` (`fraudCheck`, a ~1 ms per-event cost, and `checkFraud`, which fails transiently for some events) serve consumer quests.
- **`loggen`**: a standalone generator for tutorials and future Acts. A seeded player state machine (login → lobby → match → purchase → logout), dials changeable over HTTP (`rate`, `duplicate_ratio`, `late_ratio`, `hot_key_ratio`, `poison_ratio`, `schema_version`, `paused`), and a ledger of acknowledged records. `-format avro` writes the Confluent wire format and registers each schema version under `<topic>-value` on first use (`internal/act2/schema`, schemas in `internal/act2/schema/avsc/`).

| Version | Adds | For |
|---|---|---|
| v1 | Avro with Schema Registry; schema v1 → v2 (compatible) → v3 (incompatible); poison records (broken magic byte, unknown schema ID, impossible value) | Act 2 |
| v2 | Player and item master data in PostgreSQL with updates and deletes, as a CDC source | Act 3 |
| v3 | Daily traffic curves, bursts, multiple generator instances | Acts 4-5 |
| v4 | Bots and payment abuse to detect | Act 4 |

## 6. Referee

- **Topic check:** reads a topic from the start (`read_committed`) and compares it with the ledger: lost, duplicated, unparseable, latency percentiles, and latency per partition and leader when a latency SLO fails.
- **Effects check:** works out what each player's row should be from the events in the topic (each `event_id` once) and compares it with PostgreSQL.
- **Inspection:** topic layout, configs, under-replicated partitions, and answers written in notes.
- **Lag:** committed offsets against end offsets, sampled every second.

## 7. Learning experience: understand it by writing it yourself

### Goal

Learners explain the core ideas **in their own words** and write the code **without AI**. The generation effect (answers you produce yourself stay longer) and retrieval practice (recalling is learning) are the reasons. Pasted code passes quests but does not teach why a rebalance happens.

### Three screens, one to work from

| Screen | Role | When |
|---|---|---|
| **Quest page** ([example](quests/L3-2.md)), or its short version `quest show` | One quest: when you pass, what to do in numbered steps, then the pictures, commands, and background | Every quest |
| **Code** | Starter code under `levels/<level>/`. A `TODO` marks a place and asks a question | While building |
| **Guide** (this site) | Ideas, "Why this way? / Other options", what changed since the book, official docs | One section at a time, when the quest page links to it |

A fact lives in one place. The quest pages and `quest show` are made from the files `quest check` uses (traffic, SLOs, `TODO` positions) and from the guide (pictures, commands), so they cannot drift from them, and a test checks that steps, `TODO`s, and guide headings agree. Every page has the same four parts in the same order: *You pass when*, *Do this*, *Details*, *Stuck?*. Targets are said in plain words first and as an SLI second.

Where the result depends on **which of several actors is first** (races, rebalances, commits and crashes, async work), prose is hard to follow. There the guide has a picture: one row per actor, time from left to right, numbered steps that a list below explains, and red where it goes wrong. Where the point is what is where or which way something goes (partitions, zones, schemas, files), a second kind of picture has one row per place or case. The pictures show the problem, not the solution of a quest. (Until 2026-12 the guide, `quest show`, and the `TODO`s each told part of the task, and learners had to keep all three open.)

After a failed check, `quest` names the step that is not done and where its code is. Boss fights only get the missed SLOs and why they matter: finding the cause is the exercise.

The guide lives outside the Codespace so reading does not use free core-hours.

### The loop of one level

1. **Read** the book chapter, then the guide section the quest page links to.
2. **Predict**: write what you expect in the level's `NOTES.md`. `quest check` will not run until you do.
3. **Observe** in the tutorial.
4. **Build**: one step at a time, starting at the `TODO`s.
5. **Check**: `quest check` grades against the SLOs.
6. **Boss fight**: the same, with failures.
7. **Reflect**: quiz answers and a retrospective.

### Scaffolding fades

| Stage | Given | Written by the learner |
|---|---|---|
| Act 1 | Working skeletons with `TODO`s | The missing parts |
| Acts 2-3 | Interfaces and acceptance criteria | Structure and implementation |
| Acts 4-5 | Requirements and SLOs | Everything |

### Hint ladder

`quest hint` opens one hint at a time, each costing points: **concept** (what to think about) → **docs** (where in the official docs, KIPs, or client API) → **pseudocode** (structure, never code), or, where many designs work, several **ideas** with what each costs → **contract**, a last resort where the starter leaves a lot open: what must be true whatever the design, plus the language features the task needs, so a learner can tell a Kafka gap from a Java gap. Reference solutions are on the `solutions` branch, to compare after passing. Hints and reviews live in `spoilers/<level>.yaml`, not in `level.yaml`, and `.vscode/settings.json` hides that folder: a learner who opens a level file should not read them by accident. It is not a lock (the terminal shows the folder); plain text keeps their diffs reviewable, which encoding them would not.

### Turning AI off

The dev container sets `chat.disableAIFeatures` and does not install Copilot. Learners can turn it back on, so it is a **declaration**, not enforcement: `quest pledge` records a no-AI run as a badge.

## 8. Decisions

| Decision | Choice | Alternatives and why not |
|---|---|---|
| Runtime | GitHub Codespaces | Local Docker (setup and OS differences lose learners before the first quest; too heavy for small laptops) / Gitpod, Coder (Codespaces is closest to the repository) / Killercoda, iximiuz Labs, Instruqt (guide and lab together, but platform lock-in and limits on long multi-container labs) / managed Kafka (you cannot crash a broker) |
| Cluster | k3s (k3d) + Strimzi | Docker Compose (port-proxy behavior made failures unfair; not how Kafka runs in production) / kind (similar; k3d is lighter) |
| Guide | Markdown in `docs/` published with MkDocs Material, plus the `quest` CLI | Markdown in the repo only (no progress, no checks) / a VS Code extension or CodeTour (costly to build, not readable on the web) / notebooks (poor fit for long-running Kafka processes) |
| Tool language | Go (franz-go) | Python (easier to read, but the generator could become the bottleneck) / Java (the ecosystem's standard, but harder to ship as one binary) |
| Learner language | Java (from 2026-12; see section 9) | Go (Acts 1-2 were built with it: one binary and fast, but learners translate the book's Java configs and learn one client's quirks) / both (two starters and two sets of CI variants per level) / Java only where it matters (learners would switch languages between levels) |
| Schema Registry | Confluent Schema Registry | Apicurio Registry 3 (Apache 2.0, can store in PostgreSQL, but defaults such as compatibility rules differ from the API the guides teach) / Karapace (Apache 2.0 and lightest, smallest ecosystem). All three implement the Confluent REST API and wire format, which is all learners touch, so levels would not change if we switched |
| Object storage (Act 3) | RustFS | MinIO (community edition no longer maintained since 2025-10) / Garage (lighter, but AGPL and a smaller S3 API) / SeaweedFS (too many components for a lab). See section 10 |
| Consumer grading store | PostgreSQL | An output topic (would hide the idempotent-sink lesson) / SQLite (not shared across processes) |
| Practice style | Fading scaffolding, hint ladder, AI off | An empty repository (early drop-off) / reading finished code (illusion of understanding) / AI allowed (quests pass, concepts do not stick) |

## 9. Learner code in Java (decided 2026-12)

Acts 1 and 2 were built with Go starters. Before anyone plays them, the code learners write moves to Java; the tools stay in Go.

### Why

- **The book and the field are JVM.** *Kafka: The Definitive Guide* shows Java, and its config names (`acks`, `enable.idempotence`, `isolation.level`) are the Java client's. With Go, learners translate every setting into another client's options.
- **Learners should meet Kafka, not one client's quirks.** L5 taught franz-go's lazy registration of transactional IDs; Java's `initTransactions()` does it at startup. A Go client is a fine tool but a detour for learning.
- **Later Acts are JVM anyway.** Kafka Connect plugins (Act 3), Kafka Streams and Flink (Act 4) are Java. One language from L1 to the final raid.
- **Now is the cheapest moment.** Eight small programs, no learners yet; every Act built in Go would add to the bill.

One language for every level, not Java "where it matters": switching languages between levels doubles the setup and the client APIs learners have to hold in their heads, and nearly every level has a Java-specific API worth learning (producer configs, transactions, serializers, share consumers).

### What stays in Go

`quest`, `loggen`, the simulator, the ledger, and the referee. Learners never edit them, and a single binary keeps Codespaces and CI lean. The game servers stay in Go too, so there is one simulation and one ledger.

### How a Java program plugs in

| Piece | Choice |
|---|---|
| JDK | 25 (LTS), Temurin, from the dev container's Java feature |
| Build | Gradle (wrapper in the repository), one multi-project build: each level program is a subproject (`levels/<level>/<program>/build.gradle.kts`), plus the shared `java/studio` library |
| Clients | `kafka-clients` matching the brokers (4.4.0 now), Confluent `kafka-avro-serializer` for L6-L8, PostgreSQL JDBC |
| Running | `quest` runs `./gradlew installDist` for the program, then starts `build/install/<program>/bin/<program>` with the same flags as today (`-brokers`, `-topic`, `-group`, `-instance`, ...) |
| Producer quests | The Go game server runs as its own process and writes events to the program's **stdin**, one `key<TAB>json` line each, and keeps the ledger. The program ships what it reads and exits when stdin closes. No simulation in Java to keep in step |
| `studio` for Java | Small: lab addresses (`DSN`, `REGISTRY_URL`), `fraudCheck` / `checkFraud` (same deterministic choice of failing events as Go, checked with shared test vectors), `ensureSchema` with the advisory lock, `gameEventSchema(v)` read from `internal/act2/schema/avsc/` (one copy of the schemas), and a JSON `GameEvent` record |
| Avro | `GenericRecord` with explicit reader schemas (Confluent's deserializer can take one), since every version is named `studio.GameEvent` and generated classes would clash |
| Share groups | `KafkaShareConsumer` with explicit acknowledgement (`ACCEPT`, `RELEASE`, `REJECT`) |
| Memory | Instances get `-Xmx128m` and a small GC (about 200 MB each): L8-3's twelve instances fit in about 2.4 GB of the 16 GB Codespace |
| CI | `actions/setup-java` (Temurin 25) and Gradle's cache; the level matrix and `solutions/<level>/expect.txt` stay as they are, with Java variants |

### Migration

One pull request per step, each verified in CI like any level change (starter fails, reference and wrong variants behave as `expect.txt` says):

1. This design.
2. Foundation: Gradle build, `java/studio`, the dev container, CI, `quest` building and running Java programs, the stdin game server. Converts **L2** to prove the producer path end to end.
3. L3, then L5, L6, L7, L8: starter, reference solution, wrong variants, hints, and guide snippets in Java. The Go starters and solutions of a level are removed when it converts; `pkg/studio` goes with the last one. (Done 2026-12: every level is Java, and `pkg/studio` is gone.)

Lessons found with Go are checked again in Java. Some disappear (L5's slow transactional start), some stay (L3's deadlock retry, L6's schema cache), and some may be new.

## 10. Act 3: the lakehouse (decided 2026-12)

Act 3 lands Kafka data in Apache Iceberg. The level plan is in the [level map](curriculum.md#act-3-into-the-lakehouse-kafka-to-iceberg-playable); this section records the lab pieces and why.

### Lab pieces

| Piece | Choice | Why |
|---|---|---|
| Object storage | RustFS (Apache 2.0) | MinIO stopped publishing community images in 2025-10 and archived its repository in 2026-04. RustFS is the closest replacement: one binary, S3 API and console on the same ports, 1.0 since 2026. Garage is lighter but AGPL and lacks parts of the S3 API that Act 5's tiered storage may need; SeaweedFS has too many moving parts for a lab |
| Iceberg catalog | Lakekeeper (REST catalog, Rust) | Small, Apache 2.0, stores its state in the lab's PostgreSQL. Apache Polaris is the alternative |
| Kafka Connect | One Strimzi `KafkaConnect` worker with the Iceberg sink (`org.apache.iceberg:iceberg-kafka-connect`, 1.12) and Debezium for PostgreSQL | Iceberg does not publish its connector runtime zip yet, but the connector jar is on Maven Central. The image is built from a Dockerfile and loaded with `k3d image import`, so neither the lab nor CI needs a registry. Two findings from building it: the plugin needs `iceberg-orc` even for Parquet tables (without it Iceberg registers no generic writers, and every commit is empty), and its control-topic consumers need `iceberg.kafka.group.protocol=consumer` (a classic consumer polled with `poll(0)` never finishes joining its group) The worker stays on Kafka 4.3.2 while the brokers run 4.4.0: Kafka 4.4 moved `AppInfoParser` to `...utils.internals`, and the Iceberg sink 1.12.0 fails with `NoClassDefFoundError` on a 4.4 worker (2026-12-18). |
| Learner queries | DuckDB CLI (2.0) with the iceberg extension, attached to the REST catalog (`make duckdb`, `scripts/lake.sql`) | Runs only when a learner runs it. Lakekeeper gives clients the in-cluster endpoint `http://rustfs:9000`, so tools on the Codespace read the files with their own keys at `localhost:30900` (`ACCESS_DELEGATION_MODE 'none'`) |
| Compaction | Both: a learner-written Java job on Iceberg's core API (`expireSnapshots`, `rewriteManifests`, and data compaction with `newRewrite`), then the same with Spark (`rewrite_data_files`) | Writing it once teaches manifests, snapshots, and commit conflicts; running Spark afterwards shows what teams use in production and what it costs |
| CDC into Iceberg | An append-only changelog table with a "latest row" view in L11; upserts with equality deletes in Act 4 | The changelog is the robust bronze pattern. The Apache Iceberg sink 1.12 has no upsert mode (checked while building L11), so upserts come with Flink, which writes them natively |
| Grading | The Go referee reads tables through the catalog with iceberg-go (v0.8: REST catalog, scans to Arrow) and compares them with the ledger or the source database | No JVM in the referee, same as Acts 1 and 2 |

### Memory

Act 1 uses about 7 GiB and Schema Registry 0.5 GiB. Act 3 adds Connect (about 1.5 GiB), RustFS (about 0.25 GiB), and Lakekeeper (about 0.15 GiB), started only through `needs:`, so about 9.5 GiB of the 16 GB Codespace. Spark (about 2 GiB) runs only during L10's comparison quest and stops afterwards. Measure with `kubectl top` on a real Codespace when the first Act 3 level lands.

### Order of work

1. Lab: RustFS, Lakekeeper, the Connect image and `KafkaConnect`, DuckDB in the dev container, `needs:` entries (`lakehouse`, `connect`), and `kill_connect` / `pause_connector` / `resume_connector` chaos. The lab workflow smoke-tests it end to end (`scripts/lab-smoke.sh`).
2. Referee: iceberg-go table reads and ledger comparison.
3. L9, L10, L11, one pull request each, verified like Act 2's levels.

## 11. Acts 4 and 5 and the raid: lab pieces (built 2026-12)

Each piece starts only through a level's `needs:` (`flink`, `monitoring`, `security`, `cruise-control`, `tiered-storage`, `dr`), with a `make` target of the same name. Most of these findings came from CI runs, which are the only place the whole lab runs.

| Piece | Choice | Findings |
|---|---|---|
| Flink (Act 4) | A Flink 2.3 session cluster: one pod with the JobManager and the SQL Gateway (NodePorts 30881 and 30883), one TaskManager. The image (`k8s/flink`) adds the Kafka connector, the Iceberg runtime, and the S3 plugin. Configuration comes through `FLINK_PROPERTIES` | Checkpoints go to RustFS. Iceberg upserts need a primary key and `write.upsert.enabled`, and commit only on checkpoints. JSON `TIMESTAMP_LTZ` needs ISO-8601 with `Z`. `result` is a reserved word. `ROW_NUMBER() … ORDER BY window_time = 1` keeps deduplication append-only. The JobManager needs about 900 MiB |
| Monitoring (L15) | Strimzi's Extra Metrics (the Kafka Exporter until 2026-12-24), plus a Service for it, Prometheus, and Grafana. quest copies the learner's rules in and reloads | Strimzi runs it without a Service (it expects a PodMonitor). Metrics lag 10-20 s, so incidents last 50 s and detection may take 60 s. `broker_down` freezes the broker (SIGSTOP) for the whole incident: a killed broker restarts within seconds, sometimes before anyone notices. Extra Metrics collects every 30 s and waits 60 s for a silent broker by default, and serves its last numbers until a collection succeeds. With 5 s for both, a frozen broker looked like stopped producers in L20-4; the lab sets 2 s |
| Security (L16) | A JSON patch (`k8s/security-patch.json`) adds SCRAM listeners (NodePorts 30096-30099, internal 9095), the simple authorizer, and the User Operator. The plain listeners stay open to `ANONYMOUS` as a super user, for quest and the rest of the lab | Quotas are enforced per broker, so a cluster-wide budget is the quota times the brokers a client's partitions lead on. The backfill is Kafka's Java perf producer: franz-go overshot a throttle threefold, and its default compression hid repeated bytes from the quota |
| Cruise Control (L17) | Strimzi's `cruiseControl`, sampling every 15 s into 30 s windows (its `metadata.max.age.ms` and the brokers' `cruise.control.metrics.reporter.metrics.reporting.interval.ms` at 10 s), `min.valid.partition.ratio` 0.5. Broker 4 gets a node ID in the pool and a NodePort (30089) | Cruise Control rejects a sampling interval shorter than its metadata refresh or the brokers' reporting interval (55 s and 60 s by default; the first lab ran 60 s windows). A window must also be longer than the 20 s that can lie between two samples' timestamps (15 s sampling of 10 s reports). With 15 s windows, a third of all start times left every other window empty for good, and Cruise Control never had a valid one (seen in CI on 2026-12-24, 55 minutes without a proposal). It knows a new broker only after its own metadata refresh and Strimzi's capacity file update, so quest refreshes the proposal until it does. Strimzi reports `NotReady Warning` (every true condition). Deleting a `KafkaRebalance` does not stop its execution, so quest stops it first. A move takes about 5 minutes (2-3 to propose, about 2 to finish), so L17 was the slowest level, about 30 minutes in CI. With 15 s sampling (2026-12-18) the job took 17.5 minutes instead of 21.6. What remains of a move: an execution of about 60 s, mostly Cruise Control moving its own sample topics (`strimzi.cruisecontrol.*`, 32 partitions each) five at a time every 5 s, then about 50 s until Strimzi marks the `KafkaRebalance` Ready. |
| Tiered storage (L18) | An image (`k8s/kafka-tiered`) of Strimzi's Kafka plus Aiven's tiered storage 1.2.1 (`core` and `s3`), bucket `tiered` in RustFS, retention checks every 10 s and copies every 5 s | Only closed segments move, so the lab rolls segments by time (`segment.ms`). quest grades the local share with ListOffsets `earliest-local` (`-4`, KIP-1005) |
| DR (L19) | A second Strimzi cluster, `dr`: one dual-role node with ephemeral storage, on localhost:30192 (`k8s/dr.yaml`). The learner's `KafkaMirrorMaker2` runs next to it | A fresh DR cluster has no `__consumer_offsets`, so deleting a group returns `COORDINATOR_NOT_AVAILABLE`. MirrorMaker 2 pods that are still shutting down recreate their topics, so quest waits for the pods before it resets topics. With identity naming and checkpoint offset sync, a failover locally reprocessed and skipped nothing L19-6 (active-active): with the default policy alone, the mirror into the studio restarted its task when the studio froze and copied 5 records twice; the reference adds exactly-once source support (KIP-618). |
| Zones (L4-5, added 2026-12-18) | Three Apache Kafka 4.4.0 nodes (StatefulSet, combined KRaft roles, emptyDir) in zone-a/b/c, on localhost:30292 (`k8s/zones.yaml`). The learner's `broker.properties` goes into a ConfigMap; a changed file restarts all three nodes. Started by the `zones` run itself, not by `needs:` (L4's other quests do not use it), and by `make zones` | Strimzi forbids `broker.rack` in its config and reads racks from Kubernetes node labels, and the lab's k3d has one node (host networking allows no more), so Strimzi cannot place brokers in different zones. A 256 MB heap ran out of memory at 3,000 events/s; 320 MB works. Locally, `client.rack` without the broker settings read 66% of bytes across zones, broker settings without `client.rack` 67%, and the reference 0% |
| The raid (L20) | No new lab piece: it reruns L5, L8, L14, and L15's code with Schema Registry, Flink, and monitoring together | Its reference variant copies those levels' final solutions in (`setup.sh`). A broker crash in L20-2 can also take live-ops' group coordinator, which stalls commits for about 18 s L20-3's 36-41 s worst alert delay comes from the broker crash: in the 2026-12-18 run the slowest alert's cheater became detectable at t+33.9 s, the broker crashed at t+40 s, and the alert came at t+73.9 s. Event-time windows wait for the slowest partition, and the crashed broker's partitions stall about 30 s (likely the consumers' 30 s `request.timeout.ms` against a broker that vanished without closing connections) on top of the 5 s slide and 2 s watermark. |

## Technology baseline (2026-12)

| Area | Choice | Notes |
|---|---|---|
| Kafka | Apache Kafka 4.4.0 on Strimzi 1.4.0, KRaft only | Upgraded 2026-12-18 from 4.3.2 on Strimzi 1.3.1, once Strimzi 1.4.0 (2026-12-14) supported 4.4.0. Strimzi 1.4 deprecated the Kafka Exporter, so L15 moved to `spec.extraMetrics`. That upgrade could become a later quest |
| Consumer groups | New protocol (KIP-848) taught alongside the classic one | GA in 4.0; franz-go: `kgo.ServerSideBalancer()` |
| Queue-style consumption | Share groups (KIP-932) | Production-ready in 4.2; DLQ for share groups (KIP-1191) in 4.4. franz-go consumes share groups since v1.21; no transactions yet |
| Object storage | Tiered storage (KIP-405) hands-on in L18 with Aiven's remote storage manager 1.2.1 (S3) on RustFS; diskless (KIP-1150) as exploration | KIP-1150 accepted 2026-03; implementation KIPs still under discussion |
| Schemas | Confluent Schema Registry (Confluent Community License); Avro in levels, Protobuf and JSON Schema compared in a tutorial | Avro maps to Iceberg most cleanly. Learner code: Confluent `kafka-avro-serializer`; tools: franz-go `pkg/sr` with `hamba/avro` |
| Lakehouse | Apache Iceberg 1.12 (v2 tables; v3 `variant` as an extra) + Lakekeeper 0.15 + RustFS 1.0 | Alternative catalog: Apache Polaris. MinIO's community edition is archived |
| Kafka → Iceberg | Kafka Connect Iceberg sink (Apache Iceberg project, `iceberg-kafka-connect` 1.12 from Maven Central) | The runtime zip is not published yet (apache/iceberg#14986). Compared with Confluent Tableflow, Redpanda Iceberg Topics, and Flink |
| Table maintenance | Iceberg Java core API (learners' job) and Spark `rewrite_data_files` | PyIceberg 0.12 has no data compaction yet |
| Stream processing | Apache Flink 2.3, mostly Flink SQL | Iceberg 1.12 supports Flink 2.2 and 2.3 |
| CDC | Debezium (PostgreSQL) | PostgreSQL already runs with `wal_level=logical` |
| Monitoring | Strimzi Extra Metrics, Prometheus 3.17, Grafana 13.3 | No Prometheus Operator: a plain Deployment, rules reloaded with `/-/reload` |
| Security | SASL/SCRAM-SHA-512, the simple authorizer, quotas, through Strimzi `KafkaUser` | mTLS and OAuth/OIDC are compared in L16's exploration |
| Rebalancing | Cruise Control through Strimzi `KafkaRebalance` | Modes `full`, `add-brokers`, `remove-brokers` |
| Mirroring | MirrorMaker 2 through Strimzi `KafkaMirrorMaker2` (`v1`: `target` and `mirrors`) | Cluster linking and stretched clusters are compared in L19's exploration |
| Query | DuckDB attached to the Iceberg REST catalog | The extension is experimental; versions pinned |
| Client for tools | franz-go | Pure Go; idempotent by default; transactions; Schema Registry (`pkg/sr`); share groups |
| Learner code | Java 25 (LTS), Gradle, `kafka-clients` 4.4.0, Confluent `kafka-avro-serializer` | `kafka-clients` follows the brokers |

### Sources

- Kafka 4.4.0: <https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/>
- Kafka 4.2 and share groups: <https://kafka.apache.org/42/getting-started/upgrade/>, <https://www.confluent.io/blog/apache-kafka-4-2-release/>
- Share groups in franz-go: <https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo>, <https://github.com/twmb/franz-go/blob/master/README.md>
- Java: <https://adoptium.net/temurin/releases/>, <https://kafka.apache.org/documentation/#api>, <https://docs.gradle.org/current/userguide/multi_project_builds.html>
- Schema registries: <https://docs.confluent.io/platform/current/installation/docker/image-reference.html>, <https://github.com/Apicurio/apicurio-registry>, <https://github.com/Aiven-Open/karapace>
- Strimzi releases: <https://github.com/strimzi/strimzi-kafka-operator/releases>
- KIP-1150: <https://aiven.io/blog/kip-1150-accepted-and-the-road-ahead>
- Iceberg 1.12 and the Kafka Connect sink: <https://iceberg.apache.org/blog/apache-iceberg-1.12.0-release/>, <https://github.com/apache/iceberg/issues/14986>
- MinIO's status and replacements: <https://pinggy.io/blog/minio_archived_self_hosted_s3_alternatives/>, <https://outplane.com/blog/minio-alternatives>
- iceberg-go: <https://go.iceberg.apache.org/api.html>
- Kafka to Iceberg: <https://rmoff.net/2025/08/18/kafka-to-iceberg-exploring-the-options/>, <https://amdatalakehouse.substack.com/p/the-state-of-streaming-to-apache>
- Schemas and the lakehouse: <https://datalakehousehub.com/blog/schema-registries-and-event-schemas/>, <https://iceberg.apache.org/spec/>
- Flink and Iceberg: <https://iceberg.apache.org/releases/>
- DuckDB and Iceberg catalogs: <https://duckdb.org/docs/current/core_extensions/iceberg/iceberg_rest_catalogs>
- Codespaces machines, billing, lifetime: <https://docs.github.com/en/rest/codespaces/machines>, <https://docs.github.com/billing/managing-billing-for-github-codespaces/about-billing-for-github-codespaces>, <https://docs.github.com/codespaces/about-codespaces/understanding-the-codespace-lifecycle>
- VS Code AI settings: <https://code.visualstudio.com/docs/agents/reference/ai-settings>
