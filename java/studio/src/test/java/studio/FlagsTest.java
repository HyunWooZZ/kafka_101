package studio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class FlagsTest {
    @Test
    void parsesGoStyleFlags() {
        Flags f = Flags.parse(new String[] {"-brokers", "a:1,b:2", "--topic", "t", "-instance=3"});
        assertEquals("a:1,b:2", f.string("brokers", "x"));
        assertEquals("t", f.string("topic", "x"));
        assertEquals(3, f.integer("instance", 0));
        assertEquals("fallback", f.string("group", "fallback"));
    }

    @Test
    void rejectsMissingValue() {
        assertThrows(IllegalArgumentException.class, () -> Flags.parse(new String[] {"-topic"}));
    }
}
