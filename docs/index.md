# Kafka Quest

Learn Apache Kafka by keeping a game studio's event pipeline alive.

You join **Partition Studio** as the on-call data engineer. Game servers emit a steady stream of events: logins, matches, purchases. Your code ships, consumes, and transforms them through Kafka while the game injects real failures: brokers crash or freeze, consumer pods die, instances stall and wake up as zombies. A referee compares what the game produced with what your pipeline delivered, and grades you against explicit [SLAs and SLOs](slo.md).

- **The book, then today's practice.** Levels follow *Kafka: The Definitive Guide* (2nd ed.) chapter by chapter, and each one adds what changed since the book.
- **You write the code, without AI.** Starter code in Java (and SQL, YAML, and Kubernetes resources in later Acts) with `TODO`s that ask questions, and hints that point to concepts and official docs, never to answers.
- **Real failures on a real cluster.** Kafka runs on Kubernetes (k3s + Strimzi). Boss fights crash and freeze brokers and consumers while your code runs.

## Start

1. Open the [repository](https://github.com/HyunWooZZ/kafka_101) in **GitHub Codespaces** (Code → Codespaces → Create) and pick the 4-core machine.
2. Wait for setup to finish. The first start takes a few minutes while Kafka comes up.
3. In the terminal:

```bash
quest doctor          # is the lab healthy?
quest pledge          # optional: declare a no-AI run
quest status          # levels and progress
quest show            # what to do now: the quest you are on
```

`quest show` says what counts as passing and what to do, step by step, and links to the quest's web page: the same steps with pictures, commands, and background. Then run `quest check <quest>`; if it does not pass, it says what to look at next.

!!! tip "Save your Codespaces hours"
    The free tier gives about 30 hours a month on a 4-core machine. Read the guides here, outside the Codespace, and stop it when you are not running quests.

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

The course keeps getting new quests and fixes. Your record and scores survive updates, because quest IDs never change. To take one: commit your work, merge the course's `main` (`git fetch origin && git merge origin/main`, or `upstream` instead of `origin` in a fork), and `make build`. [Course updates](updates.md) has the details and what each update asks of you.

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
| [L9 Topics into Tables](levels/L9-topics-into-tables.md) | Ch. 9 + Apache Iceberg | ✅ |
| [L10 Small-File Hell](levels/L10-small-file-hell.md) | Iceberg table maintenance | ✅ |
| [L11 Follow the Database](levels/L11-follow-the-database.md) | Ch. 9 + Debezium CDC | ✅ |
| [L12 Time Is Not One Thing](levels/L12-time-is-not-one-thing.md) | Ch. 14 + Flink SQL | ✅ |
| [L13 Guard the State](levels/L13-guard-the-state.md) | Ch. 14 + checkpoints, Iceberg upserts | ✅ |
| [L14 Strange Players](levels/L14-strange-players.md) | Ch. 14 + live detection | ✅ |
| [L15 Make It Visible](levels/L15-make-it-visible.md) | Ch. 13 | ✅ |
| [L16 Protect the Neighbors](levels/L16-protect-the-neighbors.md) | Ch. 11 | ✅ |
| [L17 Scaling Out](levels/L17-scaling-out.md) | Ch. 12 + Cruise Control | ✅ |
| [L18 The Bottomless Log](levels/L18-the-bottomless-log.md) | KIP-405 tiered storage | ✅ |
| [L19 The Region Is Gone](levels/L19-the-region-is-gone.md) | Ch. 10 | ✅ |
| [L20 The Raid](levels/L20-the-raid.md) | All of it | ✅ |

How it is built: [Design](design.md). 한국어: [레벨 맵](ko/curriculum.md) · [설계](ko/design.md)
