package studio;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;

/**
 * Partition Studio's game servers, as a producer program sees them.
 *
 * <p>quest runs the game servers and writes their events to your program's
 * standard input, one {@code key<TAB>json} line each, and records every event
 * it hands over in a ledger. When the night is over it closes standard input,
 * and {@link #events()} ends.
 */
public final class GameServer {
    /** The line that tells quest to start the game: printed on the first read. */
    static final String READY = "kafka-quest: ready for events";

    /** One game event ready to ship: key is the player ID, value is JSON. */
    public record Event(String key, String value) {}

    private GameServer() {}

    /**
     * Yields events until the game servers stop. The game starts when you
     * begin iterating, so set up your producer first. If you read slower
     * than the game runs, the game servers wait for you instead of dropping
     * events.
     */
    public static Iterable<Event> events() {
        return events(System.in, System.out);
    }

    static Iterable<Event> events(InputStream in, PrintStream out) {
        return () -> {
            out.println(READY);
            out.flush();
            BufferedReader lines = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            Iterator<String> it = lines.lines().iterator();
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public Event next() {
                    return parse(it.next());
                }
            };
        };
    }

    static Event parse(String line) {
        int tab = line.indexOf('\t');
        if (tab < 0) {
            throw new IllegalArgumentException("not a game event (want key<TAB>json): " + line);
        }
        return new Event(line.substring(0, tab), line.substring(tab + 1));
    }
}
