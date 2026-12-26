// Reference solution for L6-3 (The contract changes mid-match). Learners see
// this only after passing, to compare approaches; there is more than one
// correct answer.
package consumer;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.Database;
import studio.Flags;
import studio.Fraud;
import studio.GameEvent;
import studio.Lab;
import studio.Schemas;

public class LiveOpsConsumer {
    // An event as schema v2 describes it, reduced to what the tables need.
    record Event(String eventId, String eventType, String playerId, long amount, String result, String platform) {}

    static final String APPLIED_SCHEMA = "CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)";

    // Each statement records the event as applied and adds its effect in one
    // step, so applying the same event twice changes nothing (see L3).
    static final String APPLY_PURCHASE = """
            WITH new AS (INSERT INTO applied_events (event_id) VALUES (?) ON CONFLICT DO NOTHING RETURNING event_id)
            INSERT INTO player_stats (player_id, purchases, spent) SELECT ?, 1, ? FROM new
            ON CONFLICT (player_id) DO UPDATE
            SET purchases = player_stats.purchases + 1, spent = player_stats.spent + EXCLUDED.spent""";
    static final String APPLY_MATCH_END = """
            WITH new AS (INSERT INTO applied_events (event_id) VALUES (?) ON CONFLICT DO NOTHING RETURNING event_id)
            INSERT INTO player_stats (player_id, matches, wins) SELECT ?, 1, ? FROM new
            ON CONFLICT (player_id) DO UPDATE
            SET matches = player_stats.matches + 1, wins = player_stats.wins + EXCLUDED.wins""";
    static final String APPLY_PLATFORM = """
            INSERT INTO player_platform (player_id, platform) VALUES (?, ?)
            ON CONFLICT (player_id) DO UPDATE SET platform = EXCLUDED.platform""";

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events");
        String group = flags.string("group", "live-ops");
        String dsn = flags.string("db", Lab.DSN);
        long instance = flags.integer("instance", 0);
        String registry = flags.string("registry", Lab.REGISTRY_URL);

        try (var db = Database.open(dsn); avro) {
            Database.ensureSchema(db, APPLIED_SCHEMA);

            // Confluent's deserializer, used directly on the record bytes. Its
            // registry client caches every schema it fetched by ID: an ID always
            // means the same schema, so once warm it reads on through a
            // registry outage, and only a new ID needs the registry.
            avro.configure(Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registry), false);

            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, group + "-" + instance);

            try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(List.of(topic));
                stopOnShutdown(consumer);
                System.err.printf("instance %d joined group %s%n", instance, group);
                try {
                    while (true) {
                        ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                        for (TopicPartition tp : records.partitions()) {
                            // An exception here ends the program without committing.
                            handle(db, topic, records.records(tp));
                        }
                        commit(consumer);
                    }
                } catch (WakeupException e) {
                    // Shutting down.
                }
            }
        }
    }

    static final KafkaAvroDeserializer avro = new KafkaAvroDeserializer();
    // Open once SIGTERM arrives, so that waiting for the registry ends too.
    static final CountDownLatch stopping = new CountDownLatch(1);
    // Our reader schema: Avro resolution reads v1 records into v2's shape and
    // fills platform from v2's default, "unknown".
    static final Schema READER = Schemas.gameEvent(2);

    // decode turns a record value into an event. While the registry is down it
    // keeps retrying: skipping the record would lose it, and exiting would only
    // hand the partition to an instance with the same problem. A shutdown ends
    // the wait the way it ends a poll, with a WakeupException.
    static Event decode(String topic, byte[] value) throws InterruptedException {
        for (long backoff = 100; ; backoff = Math.min(2 * backoff, 2000)) {
            try {
                return toEvent((GenericRecord) avro.deserialize(topic, value, READER));
            } catch (RetriableException | SerializationException e) {
                if (!registryUnavailable(e)) {
                    throw e; // a broken record; L8 sends those to a dead-letter topic
                }
                System.err.printf("schema registry unavailable (%s); retrying in %d ms%n", e.getMessage(), backoff);
                if (stopping.await(backoff, TimeUnit.MILLISECONDS)) {
                    throw new WakeupException();
                }
            }
        }
    }

    // A registry that does not answer is an IOException. One that answers 503,
    // because it is still starting, is a RestClientException or one of Kafka's
    // retriable exceptions. The deserializer may wrap any of them, so look at
    // every cause. A 404 is an answer: that schema does not exist.
    static boolean registryUnavailable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof IOException || t instanceof RetriableException
                    || t instanceof RestClientException r && (r.getStatus() >= 500 || r.getStatus() == 429)) {
                return true;
            }
        }
        return false;
    }

    static Event toEvent(GenericRecord r) {
        return new Event(str(r, "event_id"), str(r, "event_type"), str(r, "player_id"),
                (Long) r.get("amount"), str(r, "result"), str(r, "platform"));
    }

    // str reads a string field; Avro strings are CharSequences (Utf8). A field
    // the record's schema does not have reads as "".
    static String str(GenericRecord r, String field) {
        if (r.getSchema().getField(field) == null) {
            return "";
        }
        Object v = r.get(field);
        return v == null ? null : v.toString();
    }

    // handle decodes and checks one partition's batch, then applies it. In that
    // order, because decoding can wait out a registry outage and every check is
    // a call to another service: no database connection is held meanwhile.
    static void handle(DataSource db, String topic, List<ConsumerRecord<byte[], byte[]>> records) throws Exception {
        List<Event> events = new ArrayList<>(records.size());
        for (ConsumerRecord<byte[], byte[]> r : records) {
            Event ev;
            try {
                ev = decode(topic, r.value());
            } catch (SerializationException e) {
                // Not expected in this quest: stop without committing.
                throw new IllegalStateException("cannot decode record " + r.partition() + "/" + r.offset(), e);
            }
            Fraud.fraudCheck(ev.eventId());
            events.add(ev);
        }
        apply(db, events);
    }

    // apply applies events in one transaction.
    static void apply(DataSource db, List<Event> events) throws SQLException {
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement purchase = c.prepareStatement(APPLY_PURCHASE);
                    PreparedStatement matchEnd = c.prepareStatement(APPLY_MATCH_END);
                    PreparedStatement platform = c.prepareStatement(APPLY_PLATFORM)) {
                for (Event ev : events) {
                    switch (ev.eventType()) {
                        case GameEvent.PURCHASE -> {
                            purchase.setString(1, ev.eventId());
                            purchase.setString(2, ev.playerId());
                            purchase.setLong(3, ev.amount());
                            purchase.addBatch();
                        }
                        case GameEvent.MATCH_END -> {
                            matchEnd.setString(1, ev.eventId());
                            matchEnd.setString(2, ev.playerId());
                            matchEnd.setInt(3, "win".equals(ev.result()) ? 1 : 0);
                            matchEnd.addBatch();
                        }
                        default -> {}
                    }
                    platform.setString(1, ev.playerId());
                    platform.setString(2, ev.platform());
                    platform.addBatch();
                }
                purchase.executeBatch();
                matchEnd.executeBatch();
                platform.executeBatch();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }

    static void commit(KafkaConsumer<?, ?> consumer) {
        try {
            consumer.commitSync();
        } catch (CommitFailedException | RebalanceInProgressException e) {
            // The partitions moved on, for example because a registry outage
            // outlasted max.poll.interval.ms. Their next owner replays these
            // records, and applying them again changes nothing (see L3).
            System.err.println("commit: " + e.getMessage());
        }
    }

    // quest sends SIGTERM when the run is over, the way Kubernetes does before
    // it removes a pod. This hook makes a waiting poll throw WakeupException.
    static void stopOnShutdown(KafkaConsumer<?, ?> consumer) {
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopping.countDown();
            consumer.wakeup();
            try {
                main.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
}
