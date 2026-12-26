package purchases;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import studio.Database;
import studio.Flags;
import studio.GameEvent;
import studio.GameServer;
import studio.Lab;

/**
 * The purchase service: for every purchase event from the game servers, it
 * charges the player, saves the order in PostgreSQL, and tells the rest of
 * the studio on game.purchases.
 *
 * quest runs it as: -db postgres://... -brokers localhost:30092 and feeds
 * game events on stdin. The tables orders and outbox already exist.
 */
public class PurchaseService {
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, flags.string("brokers", "localhost:30092"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        try (HikariDataSource db = Database.open(flags.string("db", Lab.DSN));
                KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (GameServer.Event e : GameServer.events()) {
                GameEvent ev = GameEvent.parse(e.value().getBytes(StandardCharsets.UTF_8));
                if (!GameEvent.PURCHASE.equals(ev.eventType())) {
                    continue;
                }
                String purchase = JSON.writeValueAsString(Map.of(
                        "event_id", ev.eventId(),
                        "player_id", ev.playerId(),
                        "item_id", ev.itemId(),
                        "amount", ev.amount()));

                // TODO(L11-3): two systems, two writes, and the event goes out
                // before the payment is decided. Which single write can hold both
                // the order and its event, and who publishes it then? (The table
                // outbox has the columns aggregatetype, aggregateid, type, payload.)
                producer.send(new ProducerRecord<>("game.purchases", ev.playerId(), purchase));

                try (Connection c = db.getConnection()) {
                    c.setAutoCommit(false);
                    try (PreparedStatement order = c.prepareStatement(
                            "INSERT INTO orders (order_id, player_id, item_id, amount) VALUES (?, ?, ?, ?)")) {
                        order.setString(1, ev.eventId());
                        order.setString(2, ev.playerId());
                        order.setString(3, ev.itemId());
                        order.setLong(4, ev.amount());
                        order.executeUpdate();
                    }
                    try {
                        // TODO(L11-3): what does the open transaction hold while the
                        // payment provider takes its time?
                        Payments.charge(ev.eventId());
                        c.commit();
                    } catch (Payments.DeclinedException declined) {
                        c.rollback();
                    }
                }
            }
        }
    }
}
