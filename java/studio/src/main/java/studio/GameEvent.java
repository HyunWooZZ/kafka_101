package studio;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.time.OffsetDateTime;

/**
 * The JSON value of every record in game.events. Fields a schema version
 * does not have are null (or 0 for amount).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record GameEvent(
        @JsonProperty("event_id") String eventId,
        @JsonProperty("schema_version") int schemaVersion,
        @JsonProperty("event_type") String eventType,
        @JsonProperty("player_id") String playerId,
        @JsonProperty("server_id") String serverId,
        @JsonProperty("session_id") String sessionId,
        @JsonProperty("event_time") OffsetDateTime eventTime,
        @JsonProperty("match_id") String matchId,
        @JsonProperty("result") String result,
        @JsonProperty("item_id") String itemId,
        @JsonProperty("amount") long amount,
        @JsonProperty("platform") String platform) {

    // Event types.
    public static final String LOGIN = "login";
    public static final String MATCH_START = "match_start";
    public static final String MATCH_END = "match_end";
    public static final String PURCHASE = "purchase";
    public static final String LOGOUT = "logout";

    // Player statuses for the player_status table.
    public static final String STATUS_OFFLINE = "offline";
    public static final String STATUS_LOBBY = "lobby";
    public static final String STATUS_IN_MATCH = "in_match";

    private static final ObjectMapper JSON = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(DeserializationFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE);

    /** Parses a record value from game.events. */
    public static GameEvent parse(byte[] value) throws IOException {
        return JSON.readValue(value, GameEvent.class);
    }

    /**
     * The player's status right after this event: offline after logout,
     * in_match after match_start, lobby after anything else.
     */
    public String statusAfter() {
        return switch (eventType) {
            case LOGOUT -> STATUS_OFFLINE;
            case MATCH_START -> STATUS_IN_MATCH;
            default -> STATUS_LOBBY;
        };
    }
}
