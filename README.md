# Kafka Quest

Learn Apache Kafka by keeping a game studio's event pipeline alive.

You join **Partition Studio** as the on-call data engineer. Game servers emit millions of events: logins, matches, purchases. Your code ships them through Kafka while the game injects real failures: brokers crash, traffic spikes, schemas change, poison messages arrive. A referee compares what the game produced with what your pipeline delivered, and grades you against explicit [SLAs and SLOs](docs/slo.md).

- **Book + today's practice.** Levels follow *Kafka: The Definitive Guide* (2nd ed.) chapter by chapter, then add what changed since: KRaft, the new consumer group protocol, share groups, schema evolution, Iceberg, Flink, tiered storage.
- **You write the code, without AI.** Starter code in Java (and SQL, YAML, and Kubernetes resources in later Acts) with `TODO`s, hints that point to concepts and official docs, never to answers.
- **Real failures, real cluster.** Kafka runs on Kubernetes (k3s + Strimzi), and boss fights kill brokers while your code runs.

## Start

1. Open this repository in **GitHub Codespaces** (Code → Codespaces → Create). Pick the 4-core machine.
2. Wait for the setup to finish. The first start takes a few minutes while Kafka comes up.
3. In the terminal:

```bash
quest doctor          # is the lab healthy?
quest pledge          # optional: declare a no-AI run
quest status          # levels and progress
quest show            # what to do now: the quest you are on
```

`quest show` says what counts as passing and what to do, step by step, and links to the quest's web page: the same steps with pictures, commands, and background. Then run `quest check <quest>`; if it does not pass, it says what to look at next.

> Codespaces free tier: 120 core-hours per month, which is about 30 hours on a 4-core machine. Read the guides outside the Codespace and stop it when you are not running quests.

## Commands

| Command | What it does |
|---|---|
| `quest status` | Levels, quests, score |
| `quest show [id]` | A quest on one screen: when you pass, what to do, where your code is, and a link to the quest's web page. Without an ID, the quest you are on; `--full` adds the reading, the prediction's question, the SLA, and why each SLO has its target |
| `quest check <id>` | Build, run, inject failures, and grade |
| `quest hint <id>` | Reveal the next hint (costs points when you pass; later hints cost more) |
| `quest reset <level>` | Restore a level's starter code (`--notes` resets notes too) |
| `quest doctor` | Diagnose the lab environment |
| `quest pledge` | Declare a no-AI run (shown as a badge) |
| `quest save` | Commit your record (`record/`) to push to your own repository |
| `make up` / `make down` / `make status` | Start, delete, inspect the cluster |
| `make schema-registry`, `make lakehouse`, `make connect`, `make flink`, `make monitoring`, `make security`, `make cruise-control`, `make tiered-storage`, `make dr`, `make zones` | Start one lab component by hand, for a guide's tutorial (`quest check` starts what a level needs) |
| `make stop c=flink` | Stop one of `schema-registry`, `lakehouse`, `connect`, `flink`, `monitoring`, `dr`, `zones` and free its memory; `quest check` names the ones a level does not need |
| `make duckdb` / `make flink-sql` | Query the Iceberg tables / open the Flink SQL client |

## Grading and your record

Grading happens in your Codespace: `quest check` runs your code against the cluster and grades it on the spot. Nothing is sent anywhere, and you never need to push to get a score.

Your results live in `record/`: `progress.json` holds your best result per quest, and `history.jsonl` logs every check (with its SLIs), hint, and pledge, so you can see how you improved. The folder is git-ignored, so it never mixes with the course. To keep it beyond this Codespace (a Codespace is deleted after 30 days without use), save it and push it to your own repository:

```bash
quest save                                   # commits record/ only
gh repo fork --remote && git push -u origin HEAD   # first time, if you opened the course repository
git push                                     # afterwards
```

Commit your code and `NOTES.md` the usual way if you want to keep them too.

## Course updates

The course keeps getting new quests and fixes. Your record and scores survive updates, because quest IDs never change. To take one: commit your work, merge the course's `main` (`git fetch origin && git merge origin/main`, or `upstream` instead of `origin` in a fork), and `make build`. [Course updates](docs/updates.md) has the details and what each update asks of you.

## Levels

All 20 levels are playable.

| Act | Level | Book |
|---|---|---|
| 1 · On-call rookie | L1 First Events (topics, partitions, keys) | Ch. 1–2 |
| | L2 Event Night (producers) | Ch. 3 |
| | L3 The Dashboard Lies (consumers) | Ch. 4 |
| | L4 The Payment Topic (replication) | Ch. 6–7 |
| | L5 Exactly Once (transactions) | Ch. 8 |
| 2 · Data contracts | L6 Signing the Contract (Avro, Schema Registry) | Ch. 3 |
| | L7 Contract Breach (compatibility, upcasting) | Ch. 3 |
| | L8 Poison Pill (dead letters, retries, share groups) | Ch. 4 |
| 3 · Lakehouse | L9 Topics into Tables (Iceberg sink) | Ch. 9 |
| | L10 Small-File Hell (table maintenance) | — |
| | L11 Follow the Database (CDC with Debezium, outbox) | Ch. 9 |
| 4 · Real-time dashboard | L12 Time Is Not One Thing (event time, windows) | Ch. 14 |
| | L13 Guard the State (state, checkpoints, upserts) | Ch. 14 |
| | L14 Strange Players (live detection) | Ch. 14 |
| 5 · Platform owner | L15 Make It Visible (monitoring, alerts) | Ch. 13 |
| | L16 Protect the Neighbors (SCRAM, ACLs, quotas) | Ch. 11 |
| | L17 Scaling Out (Cruise Control rebalancing) | Ch. 12 |
| | L18 The Bottomless Log (tiered storage) | Ch. 6 |
| | L19 The Region Is Gone (MirrorMaker 2, DR) | Ch. 10 |
| Final raid | L20 The Raid (your own code under combined failures) | all |

**Guides:** <https://hyunwoozz.github.io/kafka_101/> (also in [`docs/`](docs/)). Design: [English](docs/design.md) · [한국어](docs/ko/design.md). Level map: [English](docs/curriculum.md) · [한국어](docs/ko/curriculum.md).

## How it works

```
quest ──(injects failures: kills broker pods)──┐
                                               ▼
game servers (quest) ──▶ your code ──▶ Kafka on k3s (Strimzi, 3 brokers)
      │ ledger: what was handed over                │
      └──────────────▶ referee ◀────────────────────┘
                          │
                   SLIs vs SLOs → score
```

CI does not grade learners. It plays levels to check that each one is fair: the starter code must fail, wrong variants must fail, and the reference solution must pass. It plays only the levels a change can affect ([CONTRIBUTING](CONTRIBUTING.md#ci)). Reference solutions live on the `solutions` branch. Look only after you pass.

## Running locally

The lab needs Linux and about 7 GB of free memory for Kafka and PostgreSQL. Later levels start more on demand (Schema Registry, RustFS and Lakekeeper, Kafka Connect, Flink, Prometheus and Grafana, Cruise Control, a second Kafka cluster), and `quest` starts only what a level needs, so a 4-core, 16 GB Codespace runs every level. On a Linux machine with Docker, `make up` works the same way.
