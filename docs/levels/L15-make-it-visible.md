# L15 · Make It Visible

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 13, "Monitoring Kafka", then Prometheus's [alerting rules](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/)<br>
> 🎯 Quests: [L15-1](../quests/L15-1.md) 🟢 · [L15-2](../quests/L15-2.md) 🔵 · [L15-3](../quests/L15-3.md) 🗺️ · [L15-4](../quests/L15-4.md) 💀 · [L15-5](../quests/L15-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Act 5 makes you the platform owner. The pipelines from Acts 1-4 run; now somebody has to know when they don't. Until today, the studio learned about incidents from players on social media.

You get Prometheus and Grafana, and the job of writing the alert rules the on-call engineer will be paged by. quest causes real incidents while the game runs and grades your rules on three things: every incident pages, with the right name, within a minute; and nothing else pages.

## The lab: monitoring

`make monitoring` (quest starts it for Act 5 levels) adds:

- **Strimzi's Extra Metrics**, a Deployment next to the brokers that turns cluster state into metrics (every 2 s in the lab). The brokers do not restart.
- **Prometheus** at <http://localhost:30990>, which scrapes it every 2 s and evaluates rules every 5 s. Alerts are at `/alerts`, rules at `/rules`.
- **Grafana** at <http://localhost:30300>, with Prometheus as its data source and no login.

quest copies your rules file into Prometheus and reloads it, so a rule that does not parse fails the quest with Prometheus's own error message.

## Core ideas

### 1. Metrics from the cluster's state

Extra Metrics' metrics include:

| Metric | What it measures |
|---|---|
| `kafka_brokers` | Brokers in the cluster metadata |
| `kafka_topic_partition_current_offset` | Log end offset per partition. `rate()` of it is throughput |
| `kafka_topic_partition_under_replicated_partition` | 1 while a partition lacks in-sync replicas |
| `kafka_consumergroup_current_offset` | Committed offset per group and partition |
| `kafka_consumergroup_lag` | Log end minus committed offset |
| `kafka_consumergroup_members` | Members of a group |
| `sova_last_successful_collection_timestamp_seconds` | When Extra Metrics last read all of this from the cluster |

### 2. Alert on symptoms, in the SLA's units

"Lag above 10,000 records" means seconds at peak and hours at night. **Lag in time** (records behind divided by the produce rate) matches the SLA's language: live-ops is 30 s behind.

![10,000 records behind are 3 seconds at peak and almost 3 hours at night. 30 seconds behind are 90,000 records at peak and 30 at night, and both mean that the SLA is reached.](../figures/l15-lag-time.svg)

1. At peak, 10,000 records are 3 seconds of work. The alert wakes somebody although nothing is wrong.
2. At night one record comes every second. When 10,000 are waiting, the dashboard has been behind for almost 3 hours.
3. 30 seconds behind are the SLA's limit at any hour, whatever number of records that is.

### 3. Rules, `for`, and delay

A rule fires when its expression has been true for `for:`. Detection time adds up: the scrape interval, Extra Metrics' own collection interval, the `rate()` window, and `for:`. Short settings flap on noise; long ones miss the SLA. Two rules of thumb: a `rate()` window of at least four scrape intervals, and no trust in a single sample. A failed scrape makes a series disappear and starts `for:` again, which `min_over_time(...[30s])` bridges.

![Timeline from incident to page: the collector's next round, the next scrape, the rate window, and the for clause follow each other. A failed scrape makes the for clause start from zero.](../figures/l15-delay.svg)

1. The incident starts. Nothing in the monitoring knows it yet.
2. The collector reads the cluster in its next round.
3. Prometheus stores the numbers with its next scrape.
4. `rate()` needs some samples before it shows the change. Then the expression must stay true for the whole of `for:`. Only now does somebody get a page.
5. If one scrape fails on the way, the series is gone for a moment, and `for:` starts from zero.

### 4. Old numbers look like no traffic

A metric is a copy, and the copy can be old. When a broker stops answering, collecting fails for some seconds, and Extra Metrics goes on serving its last numbers: every offset stands still, so `rate()` falls to 0, exactly as if the producers had stopped. Either look at a window longer than such a gap, or ask whether the numbers are fresh:

```promql
time() - sova_last_successful_collection_timestamp_seconds
```

Every monitoring stack needs an answer to this question, whatever its collector is called. If you make a rule keep quiet while the numbers are old, add one that pages when they stay old, or a broken collector silences everything.

![Timeline: a broker freezes, the producers go on, and Extra Metrics repeats its last number, 30. The rate falls to 0 and looks like stopped producers. When the broker answers again, the numbers and the rate recover.](../figures/l15-stale.svg)

1. A broker freezes, and collecting fails. Extra Metrics goes on serving its last number, 30.
2. `rate()` over a number that does not change is 0. That looks like stopped producers, and the producers are fine.
3. The broker answers again, the numbers jump to where they really are, and the rate is back.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L15-1 Find the signals

Run `quest check L15-2` once, then try these in Prometheus (Graph tab) or Grafana (Explore):

```promql
kafka_brokers
sum by (partition) (rate(kafka_topic_partition_current_offset{topic="game.events"}[20s]))
sum(kafka_consumergroup_lag{consumergroup="live-ops"})
sum(kafka_consumergroup_lag{consumergroup="live-ops"}) / sum(rate(kafka_topic_partition_current_offset{topic="game.events"}[30s]))
kafka_consumergroup_members
```

### 🗺️ L15-3 KIP-714 client metrics

Since Kafka 3.7, brokers can collect clients' own metrics (KIP-714): a broker-side `ClientTelemetry` plugin receives metrics that clients push in OpenTelemetry format, for the clients a subscription selects (`kafka-client-metrics.sh`). Producer send latency, consumer poll intervals, and client errors become visible without instrumenting every application. Write in `NOTES.md` which of the incidents it would show sooner or better.

## Inspect and change settings

Prometheus shows what it loaded and what it thinks, at `localhost:30990`:

```bash
curl -s http://localhost:30990/api/v1/status/config | jq -r .data.yaml | head -20   # scrape interval, targets
curl -s http://localhost:30990/api/v1/targets | jq '.data.activeTargets[] | {job: .labels.job, health}'
curl -s http://localhost:30990/api/v1/rules | jq '.data.groups[].rules[] | {name, health, state}'
curl -s http://localhost:30990/api/v1/alerts | jq '.data.alerts[] | {name: .labels.alertname, state, activeAt}'
```

A rule that does not parse fails the reload, and Prometheus keeps the old rules: check `health` and `lastError` after every change.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Broker JMX metrics** (request latency, queue time, ISR changes, controller state) come from the JMX Prometheus exporter that Strimzi configures with `metricsConfig`. The lab skips it so that the brokers do not restart.
- **Lag in time** is built into Burrow, Kafka UI tools, and managed services. Kafka 4.x consumers expose `records-lag` and fetch latency through client metrics.
- **Alertmanager** routes, groups, and silences what Prometheus fires. A real setup sends pages there; quest reads Prometheus's alerts directly.

## What changed since the book

The book's chapter 13 centers on JMX metrics and lag checkers such as Burrow. Since then, Prometheus and Grafana became the default stack, operators like Strimzi wire exporters for you, and KIP-714 brought client metrics to the broker.

**Extra Metrics or Kafka Exporter?** Most dashboards you will meet were built on the open-source Kafka Exporter. Strimzi 1.4 (December 2026) deprecated it for Extra Metrics, which keeps the metric names, so rules move over unchanged. Two differences: its regular expressions must match a whole topic or group name, and a partition a group never committed reports a lag of `-1`.

## Official docs

- Prometheus alerting rules: <https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/>
- PromQL functions (`rate`, aggregation): <https://prometheus.io/docs/prometheus/latest/querying/functions/>
- Strimzi Extra Metrics: <https://strimzi.io/docs/operators/latest/deploying> (search for "Extra Metrics")
- Kafka monitoring: <https://kafka.apache.org/documentation/#monitoring>
- KIP-714: <https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability>
