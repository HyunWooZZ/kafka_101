package studio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class GameServerTest {
    @Test
    void readsEventsAfterSayingReady() {
        String input = "p-1\t{\"event_id\":\"a\"}\np-2\t{\"note\":\"x\\ty\"}\n";
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Iterable<GameServer.Event> events = GameServer.events(
                new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)), new PrintStream(out, true));
        assertEquals("", out.toString(), "ready before anyone reads");

        List<GameServer.Event> got = new ArrayList<>();
        events.forEach(got::add);

        assertEquals(GameServer.READY + System.lineSeparator(), out.toString());
        assertEquals(List.of(
                new GameServer.Event("p-1", "{\"event_id\":\"a\"}"),
                new GameServer.Event("p-2", "{\"note\":\"x\\ty\"}")), got);
    }

    @Test
    void rejectsLinesWithoutKey() {
        assertThrows(IllegalArgumentException.class, () -> GameServer.parse("{}"));
    }
}
