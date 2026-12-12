package studio;

import java.time.Duration;

/** The studio's fraud service, which every event must go through before it counts. */
public final class Fraud {
    /** Set by quest for quests that need a different fraud service; programs do not read it. */
    static final String ENV_CHECK_MS = "STUDIO_FRAUD_CHECK_MS";

    private static final Duration COST = cost(System.getenv(ENV_CHECK_MS));

    private Fraud() {}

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
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
