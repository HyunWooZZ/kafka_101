# L15 · Make It Visible

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 13, "Monitoring Kafka", then Prometheus's [alerting rules](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/)
> 🎯 Quests: L15-1 🟢 · L15-2 🔵 · L15-3 🗺️ · L15-4 💀 · L15-5 🧠
> 📜 SLA and SLOs: see `quest show L15-2` and [how grading works](../slo.md)

## The story

Act 5 makes you the platform owner. The pipelines from Acts 1-4 run; now somebody has to know when they don't. Until today, the studio learned about incidents from players on social media.

You get Prometheus and Grafana, and the job of writing the alert rules the on-call engineer will be paged by. quest causes real incidents while the game runs and grades your rules on three things: every incident pages, with the right name, within a minute; and nothing else pages.

## The lab: monitoring

`make monitoring` (quest starts it for Act 5 levels) adds:

- **Strimzi's Kafka Exporter**, a Deployment next to the brokers that turns cluster state into metrics. The brokers do not restart.
- **Prometheus** at <http://localhost:30990>, which scrapes the exporter every 5 s and evaluates rules every 5 s. Alerts are at `/alerts`, rules at `/rules`.
- **Grafana** at <http://localhost:30300>, with Prometheus as its data source and no login.

quest copies your rules file into Prometheus and reloads it, so a rule that does not parse fails the quest with Prometheus's own error message.

## Core ideas

### 1. Metrics from the cluster's state

The exporter's metrics include:

| Metric | What it measures |
|---|---|
| `kafka_brokers` | Brokers in the cluster metadata |
| `kafka_topic_partition_current_offset` | Log end offset per partition. `rate()` of it is throughput |
| `kafka_topic_partition_under_replicated_partition` | 1 while a partition lacks in-sync replicas |
| `kafka_consumergroup_current_offset` | Committed offset per group and partition |
| `kafka_consumergroup_lag` | Log end minus committed offset |
| `kafka_consumergroup_members` | Members of a group |

### 2. Alert on symptoms, in the SLA's units

"Lag above 10,000 records" means seconds at peak and hours at night. **Lag in time** (records behind divided by the produce rate) matches the SLA's language: live-ops is 30 s behind.

### 3. Rules, `for`, and delay

A rule fires when its expression has been true for `for:`. Detection time adds up: the scrape interval, the exporter's own refresh, the `rate()` window, and `for:`. Short settings flap on noise; long ones miss the SLA.

## Quests

### 🟢 L15-1 Find the signals

Run `quest check L15-2` once, then try these in Prometheus (Graph tab) or Grafana (Explore):

```promql
kafka_brokers
sum by (partition) (rate(kafka_topic_partition_current_offset{topic="game.events"}[15s]))
sum(kafka_consumergroup_lag{consumergroup="live-ops"})
sum(kafka_consumergroup_lag{consumergroup="live-ops"}) / sum(rate(kafka_topic_partition_current_offset{topic="game.events"}[30s]))
kafka_consumergroup_members
```

### 🔵 L15-2 Page on what matters

Fix `alerts/rules.yaml`. quest sends 500 events/s and runs the consumer group `live-ops` on `game.events`. It then causes three incidents, 50 s each: live-ops stops reading (`consumer_stalled`), the game servers go silent (`producers_stopped`), and a broker stops answering (`broker_down`: frozen, so the controller fences it until the incident ends). Each needs an alert with the label `incident: <name>` that fires during the incident or up to 60 s after it.

### 🗺️ L15-3 KIP-714 client metrics

Since Kafka 3.7, brokers can collect clients' own metrics (KIP-714): a broker-side `ClientTelemetry` plugin receives metrics that clients push in OpenTelemetry format, for the clients a subscription selects (`kafka-client-metrics.sh`). Producer send latency, consumer poll intervals, and client errors become visible without instrumenting every application. Write in `NOTES.md` which of the incidents it would show sooner or better.

### 💀 L15-4 Five incidents, no false pages

All five now: live-ops disappears (`consumer_gone`), three players flood a few partitions (`hot_partition`), then the three from L15-2. A rule that pages `consumer_stalled` when live-ops is gone is a false page.

### 🧠 L15-5 Interview prep

Answer the quiz in `NOTES.md`, then read the next section.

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

- **Broker JMX metrics** (request latency, queue time, ISR changes, controller state) come from the JMX Prometheus exporter that Strimzi configures with `metricsConfig`. The lab skips it so that the brokers do not restart.
- **Lag in time** is built into Burrow, Kafka UI tools, and managed services. Kafka 4.x consumers expose `records-lag` and fetch latency through client metrics.
- **Alertmanager** routes, groups, and silences what Prometheus fires. A real setup sends pages there; quest reads Prometheus's alerts directly.

## What changed since the book

The book's chapter 13 centers on JMX metrics and lag checkers such as Burrow. Since then, Prometheus and Grafana became the default stack, operators like Strimzi wire exporters for you, and KIP-714 brought client metrics to the broker.

## Official docs

- Prometheus alerting rules: <https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/>
- PromQL functions (`rate`, aggregation): <https://prometheus.io/docs/prometheus/latest/querying/functions/>
- Strimzi Kafka Exporter: <https://strimzi.io/docs/operators/latest/deploying#assembly-kafka-exporter-str>
- Kafka monitoring: <https://kafka.apache.org/documentation/#monitoring>
- KIP-714: <https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability>
