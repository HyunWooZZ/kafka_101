package studio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import org.junit.jupiter.api.Test;

class GameEventTest {
    @Test
    void parsesWhatTheGameServersWrite() throws Exception {
        // As Go's encoding/json writes a sim.Event, with an unknown field added.
        String json = """
                {"event_id":"7-0000000001","schema_version":1,"event_type":"purchase","player_id":"p-00042",\
                "server_id":"s-3","session_id":"p-00042-1","event_time":"2026-12-12T11:03:12.964999912+09:00",\
                "item_id":"i-7","amount":499,"future_field":true}""";
        GameEvent ev = GameEvent.parse(json.getBytes(StandardCharsets.UTF_8));
        assertEquals("7-0000000001", ev.eventId());
        assertEquals(GameEvent.PURCHASE, ev.eventType());
        assertEquals("p-00042", ev.playerId());
        assertEquals(499, ev.amount());
        assertEquals(OffsetDateTime.parse("2026-12-12T11:03:12.964999912+09:00"), ev.eventTime());
        assertNull(ev.matchId());
        assertEquals(GameEvent.STATUS_LOBBY, ev.statusAfter());
    }

    @Test
    void statusAfter() throws Exception {
        assertEquals(GameEvent.STATUS_OFFLINE, of("logout").statusAfter());
        assertEquals(GameEvent.STATUS_IN_MATCH, of("match_start").statusAfter());
        assertEquals(GameEvent.STATUS_LOBBY, of("match_end").statusAfter());
        assertEquals(GameEvent.STATUS_LOBBY, of("login").statusAfter());
    }

    @Test
    void fraudCost() {
        assertEquals(Duration.ofMillis(1), Fraud.cost(null));
        assertEquals(Duration.ofMillis(4), Fraud.cost("4"));
        assertEquals(Duration.ZERO, Fraud.cost("0"));
    }

    private static GameEvent of(String type) throws Exception {
        return GameEvent.parse(("{\"event_type\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8));
    }
}
