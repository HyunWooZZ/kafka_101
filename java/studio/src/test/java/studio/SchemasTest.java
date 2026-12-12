package studio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class SchemasTest {
    @Test
    void loadsEveryVersion() {
        assertNull(Schemas.gameEvent(1).getField("platform"));
        assertEquals("unknown", Schemas.gameEvent(2).getField("platform").defaultVal());
        assertNotNull(Schemas.gameEvent(3).getField("price"));
        assertEquals("studio.GameEvent", Schemas.gameEvent(3).getFullName());
        assertThrows(IllegalArgumentException.class, () -> Schemas.gameEvent(4));
    }
}
