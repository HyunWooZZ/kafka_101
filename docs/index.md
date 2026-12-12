# Kafka Quest

Learn Apache Kafka by keeping a game studio's event pipeline alive.

You join **Partition Studio** as the on-call data engineer. Game servers emit a steady stream of events: logins, matches, purchases. Your code ships, consumes, and transforms them through Kafka while the game injects real failures: brokers crash or freeze, consumer pods die, instances stall and wake up as zombies. A referee compares what the game produced with what your pipeline delivered, and grades you against explicit [SLAs and SLOs](slo.md).

- **The book, then today's practice.** Levels follow *Kafka: The Definitive Guide* (2nd ed.) chapter by chapter, and each one adds what changed since the book.
- **You write the code, without AI.** Starter code with `TODO`s that ask questions, and hints that point to concepts and official docs, never to answers.
- **Real failures on a real cluster.** Kafka runs on Kubernetes (k3s + Strimzi). Boss fights crash and freeze brokers and consumers while your code runs.

## Start

1. Open the [repository](https://github.com/HyunWooZZ/kafka_101) in **GitHub Codespaces** (Code → Codespaces → Create) and pick the 4-core machine.
2. Wait for setup to finish. The first start takes a few minutes while Kafka comes up.
3. In the terminal:

```bash
quest doctor          # is the lab healthy?
quest pledge          # optional: declare a no-AI run
quest status          # levels and progress
quest show L1-1       # goal, SLA, SLOs
```

Then read the level's guide here, write your prediction in the level's `NOTES.md`, do the work, and run `quest check <quest>`.

!!! tip "Save your Codespaces hours"
    The free tier gives about 30 hours a month on a 4-core machine. Read the guides here, outside the Codespace, and stop it when you are not running quests.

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

| Level | Book | Status |
|---|---|---|
| [L1 First Events](levels/L1-first-events.md) | Ch. 1-2 | ✅ |
| [L2 Event Night](levels/L2-event-night.md) | Ch. 3 | ✅ |
| [L3 The Dashboard Lies](levels/L3-the-dashboard-lies.md) | Ch. 4 | ✅ |
| [L4 The Payment Topic](levels/L4-the-payment-topic.md) | Ch. 6-7 | ✅ |
| [L5 Exactly Once](levels/L5-exactly-once.md) | Ch. 8 | ✅ |
| [L6 Signing the Contract](levels/L6-signing-the-contract.md) | Ch. 3 (serializers) | ✅ |
| [L7 Contract Breach](levels/L7-contract-breach.md) | Ch. 3 + compatibility in CI | ✅ |
| [L8 Poison Pill](levels/L8-poison-pill.md) | Ch. 4 + share groups | ✅ |
| Acts 3-5: lakehouse, stream processing, operations | Ch. 9-14 | [planned](curriculum.md) |

How it is built: [Design](design.md). 한국어: [레벨 맵](ko/curriculum.md) · [설계](ko/design.md)
