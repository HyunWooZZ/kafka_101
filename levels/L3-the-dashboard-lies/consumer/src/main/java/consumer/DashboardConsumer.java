// DashboardConsumer keeps the live-ops dashboard up to date: it reads
// game.events, adds each purchase and finished match to the player_stats
// table, and keeps each player's current status (offline, lobby, in_match)
// in player_status.
//
// Same previous owner as the shipper in L2. The live-ops team says the
// dashboard is wrong: some players show purchases they made once counted
// twice, and during busy hours the numbers fall minutes behind. The note in
// the repository reads:
//
//   "One consumer per pod, autocommit on. Works on my machine."
//
// quest runs several copies of this program at once (like the pods of a
// Deployment), each with a different -instance number, all in the same group.
// You do not need to run it yourself: `quest check L3-2` does.
//
// Rules: keep Fraud.fraudCheck for every event, keep the player_stats and
// player_status columns as they are, and do not change the flag names. If you
// need tables of your own, create them at startup with Database.ensureSchema.
//
// Everything else is yours to change. The code below is a starting point, not
// a frame to fill in: split methods, add classes, or replace the loop. There
// are many good designs. Each TODO says which part of the code it is about.
package consumer;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.Database;
import studio.Flags;
import studio.Fraud;
import studio.GameEvent;
import studio.Lab;

public class DashboardConsumer {
    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events");
        String group = flags.string("group", "dashboard");
        String dsn = flags.string("db", Lab.DSN);
        long instance = flags.integer("instance", 0); // which copy of the program this is (0, 1, 2, ...)
        String protocol = flags.string("group-protocol", "classic"); // classic or consumer (KIP-848)

        try (var db = Database.open(dsn)) {
            // Consumer configs: https://kafka.apache.org/documentation/#consumerconfigs
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            // TODO(L3-4a), consumer settings: Operations may add partitions to the topic while this
            // program runs. Question: how does a client find out that a topic has
            // new partitions, and how long can that take by default?

            // TODO(L3-5): quest passes -group-protocol consumer to try the new
            // consumer group protocol (KIP-848). It is parsed but not used yet.

            KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props);
            consumer.subscribe(List.of(topic));
            stopOnShutdown(consumer);
            System.err.printf("instance %d joined group %s (%s protocol)%n", instance, group, protocol);

            try {
                // TODO(L3-2a), this loop: it handles one record at a time, and every
                // record costs about a millisecond in fraudCheck, plus the database
                // writes. The game servers send 3,000 events per second to two
                // instances. How many can this loop handle?
                // Question: which records may be processed at the same time, and which
                // must stay in order?
                while (true) {
                    ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        GameEvent ev;
                        try {
                            ev = GameEvent.parse(r.value());
                        } catch (IOException e) {
                            System.err.printf("skipping undecodable record at %d/%d%n", r.partition(), r.offset());
                            continue;
                        }
                        Fraud.fraudCheck(ev);
                        try {
                            apply(db, ev);
                        } catch (SQLException e) {
                            System.err.printf("apply %s: %s%n", ev.eventId(), e.getMessage());
                        }
                    }
                    // TODO(L3-3), commits and settings: Offsets are committed in the background every few
                    // seconds (autocommit). Question: if this instance is killed right
                    // now, which records will the next owner of its partitions read
                    // again, and which will it never read?
                }
            } catch (WakeupException e) {
                // Shutting down.
            } finally {
                consumer.close();
            }
        }
    }

    // quest sends SIGTERM when the run is over, the way Kubernetes does before
    // it removes a pod. The JVM then runs shutdown hooks: this one makes a
    // waiting poll throw WakeupException and lets main finish its cleanup.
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

    // apply adds one event's effect to player_stats and player_status.
    //
    // TODO(L3-2b), the two player_stats statements (player_status is L3-4b's
    // problem): the game servers deliver at least once, so the same event_id can
    // arrive twice, and these statements add to the totals every time. Question:
    // what makes counting an event idempotent, and what must happen atomically
    // with the update?
    static void apply(DataSource db, GameEvent ev) throws SQLException {
        try (Connection c = db.getConnection()) {
            // TODO(L3-4b), only this player_status statement: the last write wins
            // here, whatever order events arrive in.
            // Question: can an older event of a player be applied after a newer one?
            // Within one partition no, but what if the player's events are spread
            // over two partitions?
            try (PreparedStatement st = c.prepareStatement("""
                    INSERT INTO player_status (player_id, status, last_event_id, last_event_time)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (player_id) DO UPDATE
                    SET status = EXCLUDED.status, last_event_id = EXCLUDED.last_event_id,
                        last_event_time = EXCLUDED.last_event_time""")) {
                st.setString(1, ev.playerId());
                st.setString(2, ev.statusAfter());
                st.setString(3, ev.eventId());
                st.setObject(4, ev.eventTime());
                st.executeUpdate();
            }
            switch (ev.eventType()) {
                case GameEvent.PURCHASE -> {
                    try (PreparedStatement st = c.prepareStatement("""
                            INSERT INTO player_stats (player_id, purchases, spent) VALUES (?, 1, ?)
                            ON CONFLICT (player_id) DO UPDATE
                            SET purchases = player_stats.purchases + 1, spent = player_stats.spent + EXCLUDED.spent""")) {
                        st.setString(1, ev.playerId());
                        st.setLong(2, ev.amount());
                        st.executeUpdate();
                    }
                }
                case GameEvent.MATCH_END -> {
                    try (PreparedStatement st = c.prepareStatement("""
                            INSERT INTO player_stats (player_id, matches, wins) VALUES (?, 1, ?)
                            ON CONFLICT (player_id) DO UPDATE
                            SET matches = player_stats.matches + 1, wins = player_stats.wins + EXCLUDED.wins""")) {
                        st.setString(1, ev.playerId());
                        st.setInt(2, "win".equals(ev.result()) ? 1 : 0);
                        st.executeUpdate();
                    }
                }
                default -> {}
            }
        }
    }
}
