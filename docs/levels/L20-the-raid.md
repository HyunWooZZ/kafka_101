# L20 · The Raid

> 📖 Read first: your own `NOTES.md` from L5, L8, L14, and L15, and the retrospectives you wrote there<br>
> 🎯 Quests: [L20-1](../quests/L20-1.md) 💀 · [L20-2](../quests/L20-2.md) 💀 · [L20-3](../quests/L20-3.md) 💀 · [L20-4](../quests/L20-4.md) 💀 · [L20-5](../quests/L20-5.md) 🗺️<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Partition Studio launches its new season tonight. Marketing promised a million players and the platform you built since L1 carries all of it: the processor that counts purchases exactly once, live-ops' consumer that shrugs off poison, the Flink job that flags cheaters, and the alert rules that wake the on-call engineer.

Launch nights do not fail one thing at a time. The raid replays your own code from earlier levels with more traffic and several failures at once, then asks for the documents a platform team leaves behind.

## How the raid works

There is no new starter code. Each boss runs a file you already wrote:

| Quest | Your code | What is new |
|---|---|---|
| 💀 L20-1 | `levels/L5-exactly-once/processor` | 1.5× the volume. A frozen instance, a crashed instance, and a partition leader's broker dying mid-transaction |
| 💀 L20-2 | `levels/L8-poison-pill/consumer` | 1.5× the volume. Poison, a flaky fraud service, a crashed instance, and a broker crash |
| 💀 L20-3 | `levels/L14-strange-players/sql/detect.sql` | A longer night: abusers surge, a broker crashes, then twice the bots |
| 💀 L20-4 | `levels/L15-make-it-visible/alerts/rules.yaml` | All five incidents in a new order |
| 🗺️ L20-5 | `NOTES.md` | Architecture, an ADR, and a postmortem |

If a boss fails, fix the file in its original level and replay that level's boss first: it is the faster loop.

The raid needs Schema Registry, Flink, and monitoring at the same time. Close anything else you started (`make down` and `make up` gives a clean cluster).

## Templates for L20-5

**Architecture.** Draw the flow (text is fine): game servers → `game.events` → processor / live-ops / Flink → `game.purchases`, PostgreSQL, `alerts.players`, Iceberg. For each component, write who owns it, what it guarantees (at-least-once, exactly-once), and what happens when it fails.

**ADR** ([Michael Nygard's format](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)):

```markdown
# ADR-001: <decision>
Status: accepted
Context: <the forces at play>
Options: <two or three, with trade-offs>
Decision: <what we chose>
Consequences: <what gets easier, what gets harder>
```

**Postmortem** (blameless):

```markdown
# <quest>: <one-line summary>
Impact: <which SLOs were missed, by how much>
Timeline: <t+0s ..., with what quest printed>
Contributing causes: <not "who", but "what made it possible">
What went well:
Actions: <change, owner, due>
```

## Why this way? / Other options

- **Game days and chaos engineering:** teams run raids like this on staging, and on production with limits, with tools such as Chaos Mesh or Litmus on Kubernetes. The point is the same: find the failure combination before the players do.
- **SLOs as the contract:** every boss here grades SLOs, not features. Error budgets turn them into decisions: when the budget is spent, reliability work comes before new features.

## What changed since the book

The book teaches each part of Kafka on its own. Running a platform in 2026 means all of them at once, plus operators, streaming SQL, object storage, and observability. This course is built around that.
