// LiveOpsConsumer keeps the live-ops dashboard's tables up to date from
// game.events.
//
// This is a simpler cousin of your L3 consumer: each event is applied once
// (applied_events), and offsets are committed only after the batch is
// applied. What changed is the input: game.events is Avro now (L6-2), and
// the game servers are about to move from schema v1 to v2, which adds the
// player's platform.
//
// Tables (quest creates them for every run):
//
//   player_stats    (player_id PK, purchases, spent, matches, wins)
//   player_platform (player_id PK, platform)  -- "unknown" until a v2 event says otherwise
//
// `quest check L6-3` runs 3 instances of this program and grades the tables.
//
// Rules: keep the flag names; keep Fraud.fraudCheck for every event.
package consumer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.Database;
import studio.Flags;
import studio.Fraud;
import studio.GameEvent;
import studio.Lab;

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

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events");
        String group = flags.string("group", "live-ops");
        String dsn = flags.string("db", Lab.DSN);
        long instance = flags.integer("instance", 0);
        String registry = flags.string("registry", Lab.REGISTRY_URL);

        try (var db = Database.open(dsn)) {
            Database.ensureSchema(db, APPLIED_SCHEMA);

            // TODO(L6-3): set up what decode needs. What do you learn about schema
            // IDs, and where do you keep it?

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

    // decode turns a record value into an event.
    static Event decode(String topic, byte[] value) throws Exception {
        // TODO(L6-3): the values are Avro now. Which schema was this record
        // written with, how does it get schema v2's shape, and what should
        // happen while the registry is down?
        // Tools: Schemas.gameEvent(2), KafkaAvroDeserializer.deserialize(topic, bytes, readerSchema).
        GameEvent ev = GameEvent.parse(value);
        return new Event(ev.eventId(), ev.eventType(), ev.playerId(), ev.amount(), ev.result(), null);
    }

    // handle decodes and checks one partition's batch, then applies it. In that
    // order, so no database connection is held while a record is decoded or
    // checked: both can wait for another service.
    static void handle(DataSource db, String topic, List<ConsumerRecord<byte[], byte[]>> records) throws SQLException {
        List<Event> events = new ArrayList<>(records.size());
        int skipped = 0;
        for (ConsumerRecord<byte[], byte[]> r : records) {
            Event ev;
            try {
                ev = decode(topic, r.value());
            } catch (Exception e) {
                if (skipped++ == 0) {
                    System.err.printf("skipping undecodable record at %d/%d: %s%n", r.partition(), r.offset(), e);
                }
                continue;
            }
            Fraud.fraudCheck(ev.eventId());
            events.add(ev);
        }
        if (skipped > 1) {
            System.err.printf("skipped %d undecodable records in partition %d%n", skipped, records.get(0).partition());
        }
        apply(db, events);
    }

    // apply applies events in one transaction.
    static void apply(DataSource db, List<Event> events) throws SQLException {
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement purchase = c.prepareStatement(APPLY_PURCHASE);
                    PreparedStatement matchEnd = c.prepareStatement(APPLY_MATCH_END)) {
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
                    // TODO(L6-3): keep player_platform up to date. What should a v1
                    // event (written before platform existed) store?
                }
                purchase.executeBatch();
                matchEnd.executeBatch();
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
            // The partitions moved on before the commit, or are about to. Their
            // next owner replays these records, and applying them again changes
            // nothing (see L3).
            System.err.println("commit: " + e.getMessage());
        }
    }

    // quest sends SIGTERM when the run is over, the way Kubernetes does before
    // it removes a pod. This hook makes a waiting poll throw WakeupException.
    static void stopOnShutdown(KafkaConsumer<?, ?> consumer) {
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                main.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
}
