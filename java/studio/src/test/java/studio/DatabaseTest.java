package studio;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class DatabaseTest {
    @Test
    void turnsTheLabDsnIntoJdbc() {
        var config = Database.config(Lab.DSN);
        assertEquals("jdbc:postgresql://localhost:30432/studio", config.getJdbcUrl());
        assertEquals("studio", config.getUsername());
        assertEquals("studio", config.getPassword());
    }
}
