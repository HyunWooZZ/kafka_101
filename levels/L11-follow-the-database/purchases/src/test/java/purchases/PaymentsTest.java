package purchases;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

// The same vectors as quest's internal/act3 TestDeclined.
class PaymentsTest {
    @Test
    void sameChoiceAsQuest() {
        assertEquals(689, Long.remainderUnsigned(Payments.fnv1a64("51-0000000012"), 1000));
        assertEquals(true, Payments.declined("1-0000000001", 0.1));
        assertEquals(false, Payments.declined("51-0000000012", 0.1));
        assertEquals(false, Payments.declined("7-0000000042", 0.1));
    }
}
