# Kafka Quest

Learn Apache Kafka by keeping a game studio's event pipeline alive.

You join **Partition Studio** as the on-call data engineer. Game servers emit millions of events: logins, matches, purchases. Your code ships them through Kafka while the game injects real failures: brokers crash, traffic spikes, schemas change, poison messages arrive. A referee compares what the game produced with what your pipeline delivered, and grades you against explicit [SLAs and SLOs](docs/slo.md).

- **Book + today's practice.** Levels follow *Kafka: The Definitive Guide* (2nd ed.) chapter by chapter, then add what changed since: KRaft, the new consumer group protocol, share groups, schema evolution, Iceberg, Flink.
- **You write the code, without AI.** Starter code with `TODO`s, hints that point to concepts and official docs, never to answers.
- **Real failures, real cluster.** Kafka runs on Kubernetes (k3s + Strimzi), and boss fights kill brokers while your code runs.

## Start

1. Open this repository in **GitHub Codespaces** (Code → Codespaces → Create). Pick the 4-core machine.
2. Wait for the setup to finish. The first start takes a few minutes while Kafka comes up.
3. In the terminal:

```bash
quest doctor          # is the lab healthy?
quest pledge          # optional: declare a no-AI run
quest status          # levels and progress
quest show L1-1       # goal, SLA, SLOs
```

Then read the level guide, write your prediction in the level's `NOTES.md`, do the work, and run `quest check <quest>`.

> Codespaces free tier: 120 core-hours per month, which is about 30 hours on a 4-core machine. Read the guides outside the Codespace and stop it when you are not running quests.

## Commands

| Command | What it does |
|---|---|
| `quest status` | Levels, quests, score |
| `quest show <id>` | Quest goal, SLA, and SLOs |
| `quest check <id>` | Build, run, inject failures, and grade |
| `quest hint <id>` | Reveal the next hint (−5 points when you pass) |
| `quest reset <level>` | Restore a level's starter code (`--notes` resets notes too) |
| `quest doctor` | Diagnose the lab environment |
| `quest pledge` | Declare a no-AI run (shown as a badge) |
| `quest save` | Commit your record (`record/`) to push to your own repository |
| `make up` / `make down` / `make status` | Start, delete, inspect the cluster |

## Grading and your record

Grading happens in your Codespace: `quest check` runs your code against the cluster and grades it on the spot. Nothing is sent anywhere, and you never need to push to get a score.

Your results live in `record/`: `progress.json` holds your best result per quest, and `history.jsonl` logs every check (with its SLIs), hint, and pledge, so you can see how you improved. The folder is git-ignored, so it never mixes with the course. To keep it beyond this Codespace (a Codespace is deleted after 30 days without use), save it and push it to your own repository:

```bash
quest save                                   # commits record/ only
gh repo fork --remote && git push -u origin HEAD   # first time, if you opened the course repository
git push                                     # afterwards
```

Commit your code and `NOTES.md` the usual way if you want to keep them too.

## Levels

| Act | Level | Book | Status |
|---|---|---|---|
| 1 · On-call rookie | L1 First Events (topics, partitions, keys) | Ch. 1–2 | ✅ playable |
| | L2 Event Night (producers) | Ch. 3 | ✅ playable |
| | L3 The Dashboard Lies (consumers) | Ch. 4 | ✅ playable |
| | L4 The Payment Topic (replication) | Ch. 6–7 | ✅ playable |
| | L5 Exactly Once (transactions) | Ch. 8 | ✅ playable |
| 2 · Data contracts | Schema Registry, schema evolution, DLQ, share groups | — | planned |
| 3 · Lakehouse | Kafka Connect, Iceberg, CDC with Debezium | Ch. 9 | planned |
| 4 · Real-time dashboard | Flink SQL, state, checkpoints | Ch. 14 | planned |
| 5 · Platform owner | Monitoring, security, tiered storage, DR | Ch. 10–13 | planned |

**Guides:** <https://hyunwoozz.github.io/kafka_101/> (also in [`docs/`](docs/)). Design: [English](docs/design.md) · [한국어](docs/ko/design.md). Level map: [English](docs/curriculum.md) · [한국어](docs/ko/curriculum.md).

## How it works

```
quest ──(injects failures: kills broker pods)──┐
                                               ▼
game server (studio) ──▶ your code ──▶ Kafka on k3s (Strimzi, 3 brokers)
      │ ledger: what was handed over                │
      └──────────────▶ referee ◀────────────────────┘
                          │
                   SLIs vs SLOs → score
```

CI does not grade learners. It plays every level to check that the level is fair: the starter code must fail and the reference solution must pass. Reference solutions live on the `solutions` branch. Look only after you pass.

## Running locally

The lab needs Linux and about 5 GB of free memory for Kafka and PostgreSQL, more in later Acts. Codespaces is the supported environment. On a Linux machine with Docker, `make up` works the same way.
