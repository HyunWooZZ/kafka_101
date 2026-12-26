// LiveOpsConsumer keeps the live-ops dashboard's player_stats up to date
// from game.events (Avro, schema v2).
//
// This is your L6 consumer (the decoder is in Decoder.java). It applies each
// event once and commits only what it applied. What it cannot do yet is
// survive a bad record: any error stops the instance.
//
// quest passes -dlq (the dead-letter topic) and creates game.events.retry
// for you. `quest check L8-2` runs 3 instances; `quest check L8-3` runs 12,
// once with -group-protocol classic and once with -group-protocol share.
// `quest check L8-5` runs the share group with -dlq none: the broker writes
// the dead letters (settings in ../broker-dlq).
//
// Rules: keep the flag names; call Fraud.checkFraud for every event.
package consumer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.Database;
import studio.Flags;
import studio.Fraud;
import studio.GameEvent;
import studio.Lab;

public class LiveOpsConsumer {
    static final String APPLIED_SCHEMA = "CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)";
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
        String group = flags.string("group", "live-ops"); // consumer group (or share group)
        String dsn = flags.string("db", Lab.DSN);
        long instance = flags.integer("instance", 0);
        String registry = flags.string("registry", Lab.REGISTRY_URL);
        String dlq = flags.string("dlq", "game.events.dlq"); // dead-letter topic
        String protocol = flags.string("group-protocol", "classic"); // classic, consumer (KIP-848), or share (KIP-932)

        try (var db = Database.open(dsn); Decoder decoder = new Decoder(registry)) {
            Database.ensureSchema(db, APPLIED_SCHEMA);
            // TODO(L8-2): where do bad records go, where do records wait for another
            // try, and who tries again?
            System.err.println("dead-letter topic (unused so far): " + dlq);

            if (protocol.equals("share")) {
                // TODO(L8-3): consume as a share group instead (KafkaShareConsumer).
                // What replaces committing offsets, for a good record, a poison one,
                // and one that failed only for now?
                //
                // TODO(L8-5): with -dlq none there is no topic for you to write to.
                // What must still happen to a poison record, and to one that has
                // run out of tries?
                throw new UnsupportedOperationException("share groups are not implemented yet (TODO(L8-3))");
            }

            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, group + "-" + instance);
            if (protocol.equals("consumer")) {
                props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
            }

            try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(List.of(topic));
                stopOnShutdown(consumer, decoder);
                System.err.printf("instance %d joined group %s%n", instance, group);
                try {
                    while (true) {
                        ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                        for (TopicPartition tp : records.partitions()) {
                            // An exception here ends the program without committing.
                            handle(db, decoder, records.records(tp));
                        }
                        // TODO(L8-2): what does this call do if the partitions have
                        // moved to another instance by now?
                        consumer.commitSync();
                    }
                } catch (WakeupException e) {
                    // Shutting down.
                }
            }
        }
    }

    // handle decodes and checks one partition's batch, then applies it. In that
    // order, so no database connection is held while a record is decoded or
    // checked: both can wait for another service.
    static void handle(DataSource db, Decoder decoder, List<ConsumerRecord<byte[], byte[]>> records) throws Exception {
        List<Decoder.Event> events = new ArrayList<>(records.size());
        for (ConsumerRecord<byte[], byte[]> r : records) {
            // TODO(L8-2): which errors will never go away
            // (Decoder.PoisonException?), and what should happen to this
            // record instead?
            Decoder.Event ev = decoder.decode(r.topic(), r.value());
            // TODO(L8-2): some values are impossible (a purchase with a negative
            // amount). Should they count?
            //
            // TODO(L8-2): checkFraud throws Fraud.TryAgainException for a while
            // for some events; the same call will pass later. How do you try
            // again later without making the whole partition wait?
            Fraud.checkFraud(ev.eventId(), ev.eventTime());
            events.add(ev);
        }
        apply(db, events);
    }

    // apply applies events in one transaction.
    static void apply(DataSource db, List<Decoder.Event> events) throws SQLException {
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement purchase = c.prepareStatement(APPLY_PURCHASE);
                    PreparedStatement matchEnd = c.prepareStatement(APPLY_MATCH_END)) {
                for (Decoder.Event ev : events) {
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

    // quest sends SIGTERM when the run is over, the way Kubernetes does before
    // it removes a pod. This hook makes a waiting poll or decode throw
    // WakeupException.
    static void stopOnShutdown(KafkaConsumer<?, ?> consumer, Decoder decoder) {
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            decoder.stop();
            consumer.wakeup();
            try {
                main.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
}
