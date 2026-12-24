# SLA, SLO, SLI: how every quest is graded

Read this before your first quest. Every mission and boss fight in Kafka Quest is graded the way production data systems are judged: against explicit promises, with numbers measured from the outside.

## Three words, three different things

| Term | What it is | Who sets it | Example from L2 |
|---|---|---|---|
| **SLI** (Service Level Indicator) | A number you **measure** | The referee measures it | `lost_events`: events handed to the shipper that never reached Kafka |
| **SLO** (Service Level Objective) | The **target** for an SLI, internal to your team | Your team | `lost_events <= 0`, `latency_p99_ms <= 1000` |
| **SLA** (Service Level Agreement) | The **promise** to another team or customer, with consequences when broken | Agreed with the consumer of your data | "Every event reaches Kafka exactly once, within 30 seconds, even with one broker down" |

The order matters: the **SLA** is what someone else depends on. **SLOs** are the internal targets that keep you safely inside the SLA. **SLIs** tell you whether you are meeting them.

## Why SLOs are stricter than the SLA

In L2 the SLA allows 30 seconds of delay, but on a normal day the SLO is 1 second at p99. The gap is your **error budget**: the room you have left for bad days (a broker crash, a deploy, a traffic spike) before you break the promise. A pipeline that already takes 25 seconds on a quiet day has no budget left for anything going wrong.

## How a quest uses them

`quest show <id>` prints the quest's SLOs before you start (`--full` adds the level's SLA and why each SLO has its target). `quest check <id>` prints a table like this when your program finishes:

```
   SLI               measured  SLO          result
   completed         1         >= 1         ✅
   lost_events       0 events  <= 0 events  ✅
   duplicate_events  0 events  <= 0 events  ✅
   latency_p99_ms    35 ms     <= 1000 ms   ✅
```

A quest passes only when every SLO is met. `completed` is always included: your program must exit cleanly within the time limit.

## Where the numbers come from

You never grade yourself. The **ledger** records everything the game server handed to your program. After your program exits, the **referee** reads what actually reached Kafka and compares:

- **lost_events**: in the ledger, missing from the topic
- **duplicate_events**: extra copies of the same `event_id` in the topic
- **latency_p50_ms / p99_ms / max_ms**: from the event's `event_time` to the moment Kafka stored it (the topic uses `LogAppendTime`, so Kafka's clock decides, not your program's)
- **delivered_ratio**: share of ledger events that reached the topic

## Why this way? / Other options

- **Why measure from outside?** Your program's own logs say what it *thinks* happened. A shipper that drops records without noticing would report success. Real data teams use the same idea: reconciliation against the source, not trust in the pipeline's logs.
- **Why zero for loss and duplicates?** For payment events, correctness is binary: one missing purchase is a settlement error. Many real SLOs are ratios instead (for example 99.9% of events delivered within 5 minutes), which makes sense for analytics or clickstream data where a tiny loss is acceptable and cheaper than perfection.
- **Why p99 and max instead of the average?** An average hides the outage. If one broker is down for 10 seconds, the average barely moves while p99 and max show exactly what the affected users experienced.

## Further reading

- Google SRE Book, ["Service Level Objectives"](https://sre.google/sre-book/service-level-objectives/)
- Google SRE Workbook, ["Implementing SLOs"](https://sre.google/workbook/implementing-slos/)
