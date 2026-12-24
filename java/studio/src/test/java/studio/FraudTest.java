package studio;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FraudTest {
    // FNV-1a of each ID modulo a million, computed with Go's hash/fnv.
    @Test
    void picksTheSameEventsAsGo() {
        String[] ids = {"51-0000000001", "51-0000000002", "51-0000000003", "51-0000000012", "51-0000000047", "51-0000000095", "51-0000000117"};
        long[] want = {19133, 134500, 762711, 1689, 1191, 644, 6585};
        for (int i = 0; i < ids.length; i++) {
            assertEquals(want[i], Long.remainderUnsigned(Fraud.fnv1a64(ids[i]), 1_000_000), ids[i]);
        }
        assertFalse(Fraud.affected("51-0000000001", 0.01));
        assertTrue(Fraud.affected("51-0000000012", 0.01));
        assertFalse(Fraud.affected("51-0000000012", 0));
    }

    @Test
    void settings() {
        assertEquals(Duration.ofMillis(1), Fraud.cost(null));
        assertEquals(Duration.ofMillis(4), Fraud.cost("4"));
        assertEquals(Duration.ZERO, Fraud.cost("0"));
        assertEquals(0, Fraud.ratio(null));
        assertEquals(0.01, Fraud.ratio("0.01"));
    }

    @Test
    void hangsWhileTheFileExists(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("hang-1");
        Fraud.hangWhile(null);
        Fraud.hangWhile(file);
        Files.createFile(file);
        Thread call = Thread.ofVirtual().start(() -> {
            try {
                Fraud.hangWhile(file);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertFalse(call.join(Duration.ofMillis(300)));
        Files.delete(file);
        assertTrue(call.join(Duration.ofSeconds(5)));
    }

    @Test
    void unaffectedEventsPassWithTheDefaultRatio() {
        assertDoesNotThrow(() -> Fraud.checkFraud("51-0000000012", Instant.now()));
    }
}
