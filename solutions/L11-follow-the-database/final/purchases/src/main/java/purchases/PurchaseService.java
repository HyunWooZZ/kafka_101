// Reference solution for L11-3. Learners see this only after passing, to
// compare approaches; there is more than one correct answer.
package purchases;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Map;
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
        try (HikariDataSource db = Database.open(flags.string("db", Lab.DSN))) {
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

                // One transaction: the order, the payment, and the event commit
                // together or not at all. Debezium publishes the outbox row
                // only once it is committed.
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
                        Payments.charge(ev.eventId());
                    } catch (Payments.DeclinedException declined) {
                        c.rollback();
                        continue;
                    }
                    try (PreparedStatement outbox = c.prepareStatement(
                            "INSERT INTO outbox (aggregatetype, aggregateid, type, payload) VALUES ('purchase', ?, 'PurchaseCompleted', ?)")) {
                        outbox.setString(1, ev.playerId());
                        outbox.setString(2, purchase);
                        outbox.executeUpdate();
                    }
                    c.commit();
                }
            }
        }
    }
}
