package purchases;

import java.nio.charset.StandardCharsets;

/**
 * The payment provider, given. It declines a fixed share of payments
 * (quest sets KAFKA_QUEST_DECLINE_RATIO); a declined purchase was never sold
 * and must not reach game.purchases.
 */
final class Payments {
    /** Thrown when the provider declines a payment. */
    static final class DeclinedException extends Exception {
        DeclinedException(String eventId) {
            super("payment declined for " + eventId);
        }
    }

    static final String ENV_DECLINE_RATIO = "KAFKA_QUEST_DECLINE_RATIO";
    private static final double RATIO = parseRatio(System.getenv(ENV_DECLINE_RATIO));

    private Payments() {}

    /** Charges the player for a purchase, or throws if the provider declines it. */
    static void charge(String eventId) throws DeclinedException {
        if (declined(eventId, RATIO)) {
            throw new DeclinedException(eventId);
        }
    }

    // The same choice as quest's act3.Declined: FNV-1a 64 of the event ID.
    static boolean declined(String eventId, double ratio) {
        return Long.remainderUnsigned(fnv1a64(eventId), 1000) < ratio * 1000;
    }

    static long fnv1a64(String s) {
        long h = 0xcbf29ce484222325L;
        for (byte b : s.getBytes(StandardCharsets.UTF_8)) {
            h ^= b & 0xff;
            h *= 0x100000001b3L;
        }
        return h;
    }

    private static double parseRatio(String v) {
        return v == null || v.isEmpty() ? 0 : Double.parseDouble(v);
    }
}
