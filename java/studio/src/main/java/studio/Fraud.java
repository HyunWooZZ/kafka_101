package studio;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;

/** The studio's fraud service, which every event must go through before it counts. */
public final class Fraud {
    // Set by quest for quests that need a different fraud service; programs do not read them.
    static final String ENV_CHECK_MS = "STUDIO_FRAUD_CHECK_MS";
    static final String ENV_FAILURE_RATIO = "STUDIO_FRAUD_FAILURE_RATIO";
    static final String ENV_HANG_FILE = "STUDIO_FRAUD_HANG_FILE";

    /** How long checkFraud keeps failing for an affected event, from its event_time. */
    static final Duration OUTAGE = Duration.ofSeconds(10);

    private static final Duration COST = cost(System.getenv(ENV_CHECK_MS));
    private static final double FAILURE_RATIO = ratio(System.getenv(ENV_FAILURE_RATIO));
    // While this file exists, no call of this instance returns.
    private static final Path HANG_FILE = System.getenv(ENV_HANG_FILE) == null ? null : Path.of(System.getenv(ENV_HANG_FILE));

    private Fraud() {}

    /** The fraud service could not decide right now. The same call succeeds later; retrying at once does not help. */
    public static final class TryAgainException extends Exception {
        private static final long serialVersionUID = 1L;

        TryAgainException() {
            super("fraud service busy, try again later");
        }
    }

    static Duration cost(String env) {
        try {
            int ms = Integer.parseInt(env);
            if (ms >= 0) {
                return Duration.ofMillis(ms);
            }
        } catch (NumberFormatException e) {
            // unset or not a number: the default
        }
        return Duration.ofMillis(1);
    }

    static double ratio(String env) {
        try {
            return Double.parseDouble(env);
        } catch (NullPointerException | NumberFormatException e) {
            return 0;
        }
    }

    /**
     * Stands in for a call every event must go through before it counts (in a
     * real studio, an anti-cheat or payment-risk service). It takes about a
     * millisecond. Do not remove it: the quests measure whether your consumer
     * keeps up with it in place.
     */
    public static void fraudCheck(GameEvent ev) {
        fraudCheck(ev.eventId());
    }

    /** {@link #fraudCheck(GameEvent)} for programs that keep only the event ID. */
    public static void fraudCheck(String eventId) {
        try {
            Thread.sleep(COST);
            hangWhile(HANG_FILE);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static void hangWhile(Path file) throws InterruptedException {
        while (file != null && Files.exists(file)) {
            Thread.sleep(100);
        }
    }

    /**
     * fraudCheck as the service really behaves from L8 on: for a small share
     * of events it throws TryAgainException until ten seconds after the event
     * happened (its event_time). Which events are affected, and until when,
     * depends only on the event, so every instance gives the same answer.
     */
    public static void checkFraud(String eventId, Instant eventTime) throws TryAgainException {
        fraudCheck(eventId);
        if (affected(eventId, FAILURE_RATIO) && Duration.between(eventTime, Instant.now()).compareTo(OUTAGE) < 0) {
            throw new TryAgainException();
        }
    }

    // affected picks the same events as the Go tools did: FNV-1a (64 bit) of
    // the event ID, modulo a million, below ratio.
    static boolean affected(String eventId, double ratio) {
        if (ratio <= 0) {
            return false;
        }
        return Long.remainderUnsigned(fnv1a64(eventId), 1_000_000) / 1_000_000.0 < ratio;
    }

    static long fnv1a64(String s) {
        long h = 0xcbf29ce484222325L;
        for (byte b : s.getBytes(StandardCharsets.UTF_8)) {
            h ^= b & 0xff;
            h *= 0x100000001b3L;
        }
        return h;
    }
}
