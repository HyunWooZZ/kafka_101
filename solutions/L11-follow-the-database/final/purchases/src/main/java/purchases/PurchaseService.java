// Reference solution for L11-3. Learners see this only after passing, to
// compare approaches; there is more than one correct answer.
package purchases;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Map;
import javax.sql.DataSource;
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

                // Charge before the transaction starts: a slow payment provider
                // must not keep a database connection and its locks waiting. The
                // event ID identifies the payment, so if the service dies before
                // the order is saved, a real provider answers the repeated
                // charge with the first one's result.
                try {
                    Payments.charge(ev.eventId());
                } catch (Payments.DeclinedException declined) {
                    continue; // never sold: no order, no event
                }
                save(db, ev, purchase);
            }
        }
    }

    // save writes the order and its event in one transaction: both or neither.
    // Debezium publishes the outbox row only once it is committed. A purchase
    // that arrives twice finds its order and adds nothing, so it is announced
    // once.
    static void save(DataSource db, GameEvent ev, String purchase) throws SQLException {
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement order = c.prepareStatement(
                            "INSERT INTO orders (order_id, player_id, item_id, amount) VALUES (?, ?, ?, ?) ON CONFLICT (order_id) DO NOTHING");
                    PreparedStatement outbox = c.prepareStatement(
                            "INSERT INTO outbox (aggregatetype, aggregateid, type, payload) VALUES ('purchase', ?, 'PurchaseCompleted', ?)")) {
                order.setString(1, ev.eventId());
                order.setString(2, ev.playerId());
                order.setString(3, ev.itemId());
                order.setLong(4, ev.amount());
                if (order.executeUpdate() == 1) {
                    outbox.setString(1, ev.playerId());
                    outbox.setString(2, purchase);
                    outbox.executeUpdate();
                }
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }
}
