// Reference solution for L3 (The Dashboard Lies). Learners see this only
// after passing, to compare approaches; there is more than one correct answer.
package consumer;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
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

public class DashboardConsumer {
    static final String APPLIED_SCHEMA = "CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)";

    // Each statement records the event as applied and adds its effect, in one
    // step: if the event_id is already there, the CTE inserts nothing and so
    // does the outer INSERT. Running it twice for the same event changes nothing.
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
    // The status follows the player's latest event, whatever order events
    // arrive in: an update happens only for an event newer than the stored
    // one. That also makes it idempotent, so it needs no applied_events row.
    static final String APPLY_STATUS = """
            INSERT INTO player_status (player_id, status, last_event_id, last_event_time) VALUES (?, ?, ?, ?)
            ON CONFLICT (player_id) DO UPDATE
            SET status = EXCLUDED.status, last_event_id = EXCLUDED.last_event_id, last_event_time = EXCLUDED.last_event_time
            WHERE (player_status.last_event_time, player_status.last_event_id) < (EXCLUDED.last_event_time, EXCLUDED.last_event_id)""";

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events");
        String group = flags.string("group", "dashboard");
        String dsn = flags.string("db", Lab.DSN);
        long instance = flags.integer("instance", 0);
        String protocol = flags.string("group-protocol", "classic");

        try (var db = Database.open(dsn);
                ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Database.ensureSchema(db, APPLIED_SCHEMA);

            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            // Commit only what has been applied (see the end of the poll loop).
            // Rebalances happen only inside poll(), so partitions cannot move
            // away while a poll's records are being processed.
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            // One poll returns at most max.poll.records records (500 by default),
            // often all from one partition, and partitions in the same poll are
            // what run in parallel. Take everything the client has buffered.
            props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10_000);
            // But keep each partition's share of a poll small (about 400 records):
            // the poll takes as long as its biggest partition, the other workers
            // wait for it, and so does a rebalance.
            props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 128 * 1024);
            // Static membership: a restarted pod with the same ID gets its
            // partitions back without a rebalance.
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, group + "-" + instance);
            // Notice new partitions within 5 s (the default is 5 minutes).
            props.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5000);
            if (protocol.equals("consumer")) {
                // KIP-848: the broker's group coordinator assigns partitions. It
                // sees new partitions itself, and the session timeout is a broker
                // setting (group.consumer.session.timeout.ms).
                props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
            } else {
                // A member that never comes back is noticed within 10 s instead
                // of the default 45 s.
                props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
            }

            // Closed whatever happens below, the last commit included.
            try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(List.of(topic));
                stopOnShutdown(consumer);
                System.err.printf("instance %d joined group %s (%s protocol)%n", instance, group, protocol);

                // applied is false while a poll's records are not all in the
                // database; never commit then.
                boolean applied = true;
                try {
                    while (true) {
                        ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                        applied = false;
                        // Partitions in parallel, records within a partition in order.
                        List<Future<?>> done = new ArrayList<>();
                        for (TopicPartition tp : records.partitions()) {
                            List<ConsumerRecord<byte[], byte[]>> batch = records.records(tp);
                            done.add(workers.submit(() -> {
                                handlePartition(db, batch);
                                return null;
                            }));
                        }
                        for (Future<?> f : done) {
                            f.get(); // throws if the partition could not be applied
                        }
                        applied = true;
                        commit(consumer);
                    }
                } catch (WakeupException e) {
                    // Shutting down.
                } catch (ExecutionException e) {
                    // Do not commit past records that were not applied. Exiting
                    // hands these partitions to a member that will retry them.
                    System.err.println("apply failed, not committing: " + e.getCause());
                    throw e;
                } finally {
                    if (applied) {
                        // SIGTERM may have arrived during a commit: the work is done,
                        // and committing it saves the next owner from redoing it.
                        commit(consumer);
                    }
                }
            }
        }
    }

    static void commit(KafkaConsumer<?, ?> consumer) {
        try {
            consumer.commitSync();
        } catch (CommitFailedException | RebalanceInProgressException e) {
            // The partitions moved on before the commit, or are about to. Their
            // next owner replays these records, and applying them again changes
            // nothing.
            System.err.println("commit: " + e.getMessage());
        }
    }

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

    // handlePartition checks every record of one partition's batch in order
    // and applies them all in one transaction.
    static void handlePartition(DataSource db, List<ConsumerRecord<byte[], byte[]>> records) throws SQLException {
        List<GameEvent> events = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> r : records) {
            try {
                GameEvent ev = GameEvent.parse(r.value());
                Fraud.fraudCheck(ev);
                events.add(ev);
            } catch (IOException e) {
                System.err.printf("skipping undecodable record at %d/%d%n", r.partition(), r.offset());
            }
        }
        if (events.isEmpty()) {
            return;
        }
        // Once a topic grows, a moved player's events sit in two partitions, and
        // two partitions' transactions can lock the same rows in opposite
        // orders. PostgreSQL then aborts one of them as a deadlock (SQLSTATE
        // 40P01); it is safe to retry.
        for (int attempt = 1; ; attempt++) {
            try {
                write(db, events);
                return;
            } catch (SQLException e) {
                if (attempt == 5 || !isDeadlock(e)) {
                    throw e;
                }
                try {
                    Thread.sleep(attempt * 50L);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    // A failed JDBC batch reports the statement's error as the next exception.
    static boolean isDeadlock(SQLException e) {
        for (SQLException x = e; x != null; x = x.getNextException()) {
            if ("40P01".equals(x.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    static void write(DataSource db, List<GameEvent> events) throws SQLException {
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement status = c.prepareStatement(APPLY_STATUS);
                    PreparedStatement purchase = c.prepareStatement(APPLY_PURCHASE);
                    PreparedStatement matchEnd = c.prepareStatement(APPLY_MATCH_END)) {
                for (GameEvent ev : events) {
                    status.setString(1, ev.playerId());
                    status.setString(2, ev.statusAfter());
                    status.setString(3, ev.eventId());
                    status.setObject(4, ev.eventTime());
                    status.addBatch();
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
                status.executeBatch();
                purchase.executeBatch();
                matchEnd.executeBatch();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }
}
