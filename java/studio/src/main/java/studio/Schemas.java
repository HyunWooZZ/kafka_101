package studio;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import org.apache.avro.Schema;

/** The Avro schemas of game.events. */
public final class Schemas {
    private Schemas() {}

    /**
     * The schema of game events at version v: 1, 2 (adds platform, default
     * "unknown"), or 3 (price replaces amount). The files are in
     * internal/act2/schema/avsc/.
     */
    public static Schema gameEvent(int v) {
        try (InputStream in = Schemas.class.getResourceAsStream("avsc/game_event_v" + v + ".avsc")) {
            if (in == null) {
                throw new IllegalArgumentException("no game event schema version " + v);
            }
            return new Schema.Parser().parse(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
