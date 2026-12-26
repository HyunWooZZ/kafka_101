# L16 · Protect the Neighbors

> 📖 Read first: *Kafka: The Definitive Guide* (2nd ed.), chapter 11, "Securing Kafka", and the quotas section of chapter 3, then Strimzi's [user authentication and authorization](https://strimzi.io/docs/operators/latest/deploying#assembly-securing-access-str)<br>
> 🎯 Quests: [L16-1](../quests/L16-1.md) 🟢 · [L16-2](../quests/L16-2.md) 🔵 · [L16-3](../quests/L16-3.md) 🗺️ · [L16-4](../quests/L16-4.md) 💀 · [L16-5](../quests/L16-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The cluster started as one team's tool. Now live-ops, analytics, and the shop all use it, and anyone can read and write anything. Last week an analytics backfill wrote at full speed for an hour, and the live dashboards fell minutes behind.

The platform owner gives every team its own login, the permissions its job needs and no more, and a fair share of the brokers.

## The lab: security

`make security` (quest starts it for this level) changes the Kafka cluster once; the brokers restart for it:

- **SCRAM listeners:** `localhost:30096` from this machine, and `studio-kafka-bootstrap:9095` inside the cluster.
- **The simple authorizer:** with it on, a principal may do only what an ACL allows.
- **Strimzi's User Operator**, which turns `KafkaUser` resources into SCRAM credentials (in a Secret named after the user), ACLs, and quotas.

The plain listeners (`localhost:30092`, `:9092`) stay open to `ANONYMOUS` as a super user, so quest and the rest of the lab keep working. A real cluster would close them.

## Core ideas

### 1. Authentication: who is this?

SASL/SCRAM-SHA-512 proves a password without sending it. The broker maps the login to the principal `User:<name>`.

### 2. Authorization: what may they do?

An ACL allows (or denies) a principal an operation on a resource. Resources are topics, groups, the cluster, and transactional IDs, matched by literal name or by prefix. A consumer in a group needs Read on the topic **and** on the group.

![live-ops reads events only with Read on the topic and on its group. With the topic alone it is refused. The prefix analytics. covers analytics.daily and analytics.new, but not game.events.](../figures/l16-acl.svg)

1. live-ops has Read on the topic and on its group, and its consumer works.
2. With the topic alone, the consumer cannot join its group and is refused. The error names the group, not the topic.
3. A prefix rule covers every topic whose name begins with it, also one that is created tomorrow.
4. What no rule allows is refused.

### 3. Quotas: how much?

Quotas limit a user's (or client ID's) produce and fetch bytes per second, and request time, per broker. The broker does not reject: it delays its responses until the client's rate fits, and well-behaved clients wait. A burst of about ten seconds' worth is allowed at the start. Because each broker enforces the quota on its own, a client that writes to partitions led by three brokers gets three times the quota.

![One client writes to three brokers, and each allows 2 MB/s. Together the client gets 6 MB/s, three times the quota.](../figures/l16-quota.svg)

1. Broker 0 allows 2 MB/s. When the client is faster, the broker answers later, and the client slows down.
2. Broker 1 does the same with its own 2 MB/s. It does not know what the other brokers allow.
3. The client writes to partitions on all three brokers and gets 6 MB/s in total.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest: commands, longer reading, and tables.

### 🟢 L16-1 Who are you?

```bash
make security
kubectl -n kafka apply -f levels/L16-protect-the-neighbors/users/
kubectl -n kafka get kafkauser
kubectl -n kafka get secret live-ops -o jsonpath='{.data.password}' | base64 -d; echo
```

Connect as live-ops from inside a broker pod:

```bash
kubectl -n kafka exec -it studio-broker-0 -- bash
cat > /tmp/live-ops.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="live-ops" password="<password>";
EOF
bin/kafka-console-consumer.sh --bootstrap-server localhost:9095 --command-config /tmp/live-ops.properties \
  --topic game.events --group live-ops --max-messages 3
```

### 🗺️ L16-3 Beyond SCRAM

- **mTLS:** clients present certificates (Strimzi's `type: tls`). Strong and passwordless, but needs a PKI and rotation.
- **OAuth 2.0 / OIDC** (`SASL/OAUTHBEARER`): clients use tokens from the company's identity provider. Strimzi supports it, including Keycloak-based authorization.
- **Authorizers:** the built-in ACL authorizer, Keycloak authorization services, or an external policy engine such as Open Policy Agent.

### 💀 L16-4 The backfill

The backfill job is Kafka's own `kafka-producer-perf-test` with the analytics login. Try it yourself in the broker pod with `/tmp/analytics.properties` (like L16-1's `/tmp/live-ops.properties`):

```bash
bin/kafka-producer-perf-test.sh --topic analytics.backfill --num-records 1600 --record-size 65536 \
  --throughput -1 --bootstrap-server localhost:9095 --command-config /tmp/analytics.properties
```

## Inspect and change settings

Strimzi writes each `KafkaUser` into the cluster as SCRAM credentials, ACLs, and quotas. Compare the resource with what the brokers enforce:

```bash
kubectl -n kafka get kafkauser analytics -o json | jq '.spec, .status'
kubectl -n kafka exec studio-broker-0 -- bin/kafka-acls.sh --bootstrap-server localhost:9092 --list --principal User:analytics
kubectl -n kafka exec studio-broker-0 -- bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type users --entity-name analytics --describe
```

Change users by editing their files and applying them (`kubectl -n kafka apply -f levels/L16-protect-the-neighbors/users/`). The User Operator owns these users: an ACL or quota you change by hand with `kafka-acls.sh` or `kafka-configs.sh` is put back at its next reconciliation.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

- **Why not deny by default with `allow.everyone.if.no.acl.found`?** That setting opens every resource without ACLs to everyone: convenient for migrations and dangerous after them.
- **Client-ID quotas** limit an application instead of a user, and default quotas give every user a baseline without listing them.
- **Request-time quotas** (`requestPercentage`) protect brokers from expensive requests that are small in bytes.
- **Clients and throttling:** the Java clients wait out a throttle exactly. Check that every client library you allow does too; some keep pipelining and use more than their share for a while.

## What changed since the book

The book covers SASL, ACLs with ZooKeeper, and quotas. Since then, KRaft clusters keep SCRAM credentials, ACLs, and quotas in the metadata log, ZooKeeper is gone (Kafka 4.0), operators like Strimzi manage users as resources, and OAuth/OIDC became a common choice for large organizations.

## Official docs

- Kafka security: <https://kafka.apache.org/documentation/#security>
- Kafka quotas: <https://kafka.apache.org/documentation/#design_quotas>
- Strimzi KafkaUser: <https://strimzi.io/docs/operators/latest/configuring#type-KafkaUser-reference>
- Strimzi listener authentication: <https://strimzi.io/docs/operators/latest/deploying#con-securing-client-authentication-str>
