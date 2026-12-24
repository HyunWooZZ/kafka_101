// Reference solution for L3-7. Learners see this only after passing, to
// compare approaches; there is more than one correct answer.
// SeasonReport counts every purchase and finished match of the season into
// player_stats, after asking the fraud service about each one.
//
// It worked all season. Then the fraud service moved to another region: a
// check takes 20 ms instead of 1. Since then the report never finishes. The
// pods are up, the database is idle most of the time, and the log repeats
// itself. The previous owner's note reads:
//
//   "max.poll.interval.ms is 6 s so that a stuck pod is replaced quickly.
//    We needed that in March. Do not touch."
//
// quest runs three copies in one group (quest check L3-7). Counting is right:
// every event is applied once, however often it is read.
//
// Rules: keep Fraud.fraudCheck for every event and the flag names.
package report;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.Database;
import studio.Flags;
import studio.Fraud;
import studio.GameEvent;
import studio.Lab;

public class SeasonReport {
    static final String COUNTED_SCHEMA = "CREATE TABLE IF NOT EXISTS counted_events (event_id text PRIMARY KEY)";
    static final String COUNT = """
            WITH new AS (INSERT INTO counted_events (event_id) VALUES (?) ON CONFLICT DO NOTHING RETURNING event_id)
            INSERT INTO player_stats (player_id, purchases, spent, matches, wins) SELECT ?, ?, ?, ?, ? FROM new
            ON CONFLICT (player_id) DO UPDATE
            SET purchases = player_stats.purchases + EXCLUDED.purchases, spent = player_stats.spent + EXCLUDED.spent,
                matches = player_stats.matches + EXCLUDED.matches, wins = player_stats.wins + EXCLUDED.wins""";

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        long instance = flags.integer("instance", 0);
        String group = flags.string("group", "season-report");

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, flags.string("brokers", "localhost:30093"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // A member that does not poll for 6 s is out: that is how the group gets
        // rid of an instance whose check never returns. Keep the promise by
        // taking less at a time: 100 records at 20 ms are 2 s of work. (A real
        // call to another service also gets a timeout of its own: the group
        // gives away a stuck instance's partitions, but nothing frees the
        // instance.)
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 6000);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        try (var db = Database.open(flags.string("db", Lab.DSN)); KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            Database.ensureSchema(db, COUNTED_SCHEMA);
            consumer.subscribe(List.of(flags.string("topic", "game.events")));
            stopOnShutdown(consumer);
            System.err.printf("instance %d joined group %s%n", instance, group);
            try {
                while (true) {
                    ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                    List<GameEvent> checked = new ArrayList<>();
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        GameEvent ev = parse(r);
                        if (ev != null) {
                            Fraud.fraudCheck(ev);
                            checked.add(ev);
                        }
                    }
                    count(db, checked);
                    try {
                        consumer.commitSync();
                    } catch (CommitFailedException | RebalanceInProgressException e) {
                        System.err.printf("instance %d: could not commit %d records: %s%n", instance, records.count(), e.getMessage());
                    }
                }
            } catch (WakeupException e) {
                // Shutting down.
            }
        }
    }

    static GameEvent parse(ConsumerRecord<byte[], byte[]> r) {
        try {
            return GameEvent.parse(r.value());
        } catch (IOException e) {
            System.err.printf("skipping undecodable record at %d/%d%n", r.partition(), r.offset());
            return null;
        }
    }

    // count adds the events to player_stats in one transaction, each one only
    // if no instance counted it before.
    static void count(DataSource db, List<GameEvent> events) throws SQLException {
        // Always in the same order, so that two instances counting the same
        // players wait for each other instead of deadlocking.
        List<GameEvent> sorted = events.stream()
                .filter(ev -> ev.eventType().equals(GameEvent.PURCHASE) || ev.eventType().equals(GameEvent.MATCH_END))
                .sorted(Comparator.comparing(GameEvent::playerId).thenComparing(GameEvent::eventId))
                .toList();
        if (sorted.isEmpty()) {
            return;
        }
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement st = c.prepareStatement(COUNT)) {
                for (GameEvent ev : sorted) {
                    boolean purchase = ev.eventType().equals(GameEvent.PURCHASE);
                    st.setString(1, ev.eventId());
                    st.setString(2, ev.playerId());
                    st.setInt(3, purchase ? 1 : 0);
                    st.setLong(4, purchase ? ev.amount() : 0);
                    st.setInt(5, purchase ? 0 : 1);
                    st.setInt(6, !purchase && "win".equals(ev.result()) ? 1 : 0);
                    st.addBatch();
                }
                st.executeBatch();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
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
