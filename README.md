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
quest pledge          # optional: declare a no-AI run
quest status          # levels and progress
quest show L2-2       # goal, SLA, SLOs
```

Then read the level guide, write your prediction in the level's `NOTES.md`, change the code, and run `quest check L2-2`.

> Codespaces free tier: 120 core-hours per month, which is about 30 hours on a 4-core machine. Read the guides outside the Codespace and stop it when you are not running quests.

## Commands

| Command | What it does |
|---|---|
| `quest status` | Levels, quests, score |
| `quest show <id>` | Quest goal, SLA, and SLOs |
| `quest check <id>` | Build, run, inject failures, and grade |
| `quest hint <id>` | Reveal the next hint (−5 points when you pass) |
| `quest pledge` | Declare a no-AI run (shown as a badge) |
| `make up` / `make down` / `make status` | Start, delete, inspect the Kafka cluster |

## Levels

| Act | Level | Book | Status |
|---|---|---|---|
| 1 · On-call rookie | L2 Event Night (producers) | Ch. 3 | ✅ playable |
| | L1, L3–L5 (basics, consumers, replication, exactly-once) | Ch. 1–8 | planned |
| 2 · Data contracts | Schema Registry, schema evolution, DLQ, share groups | — | planned |
| 3 · Lakehouse | Kafka Connect, Iceberg, CDC with Debezium | Ch. 9 | planned |
| 4 · Real-time dashboard | Flink SQL, state, checkpoints | Ch. 14 | planned |
| 5 · Platform owner | Monitoring, security, tiered storage, DR | Ch. 10–13 | planned |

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

Every level is played automatically in CI: the starter code must fail and the reference solution must pass. Reference solutions live on the `solutions` branch. Look only after you pass.

## Running locally

The lab needs Linux and about 5 GB of free memory for Kafka alone, more in later Acts. Codespaces is the supported environment. On a Linux machine with Docker, `make up` works the same way.
