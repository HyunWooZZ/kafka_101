package consumer;

// This file is given: it is the L6 decoder. You do not need to change it.

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.WakeupException;
import studio.Schemas;

/**
 * Reads the Confluent wire format into schema v2's shape. Confluent's
 * deserializer caches schemas by ID; while the registry is unreachable,
 * decode waits and tries again, until stop is called: then it throws
 * WakeupException, as a waiting poll does after wakeup.
 */
final class Decoder implements AutoCloseable {
    /** A game event as schema v2 describes it, reduced to what the tables need. */
    record Event(String eventId, String eventType, String playerId, long amount, String result, Instant eventTime) {}

    /** A record that no retry can fix: broken bytes, an unknown schema, a schema v2 cannot read. */
    static final class PoisonException extends Exception {
        private static final long serialVersionUID = 1L;

        PoisonException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private static final Schema READER = Schemas.gameEvent(2);
    private final KafkaAvroDeserializer avro = new KafkaAvroDeserializer();
    private final CountDownLatch stopping = new CountDownLatch(1);

    Decoder(String registry) {
        avro.configure(Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registry), false);
    }

    Event decode(String topic, byte[] value) throws PoisonException, InterruptedException {
        for (long backoff = 100; ; backoff = Math.min(2 * backoff, 2000)) {
            try {
                GenericRecord r = (GenericRecord) avro.deserialize(topic, value, READER);
                return new Event(str(r, "event_id"), str(r, "event_type"), str(r, "player_id"),
                        (Long) r.get("amount"), str(r, "result"), Instant.ofEpochMilli((Long) r.get("event_time")));
            } catch (RetriableException | SerializationException e) {
                if (!registryUnavailable(e)) {
                    throw new PoisonException(e.getMessage() + causes(e), e);
                }
                System.err.printf("schema registry unavailable (%s); retrying in %d ms%n", e.getMessage(), backoff);
                if (stopping.await(backoff, TimeUnit.MILLISECONDS)) {
                    throw new WakeupException();
                }
            }
        }
    }

    /** Ends a wait for the registry, now and from here on. Any thread may call it. */
    void stop() {
        stopping.countDown();
    }

    /** Closes the registry client. */
    @Override
    public void close() {
        avro.close();
    }

    // A registry that does not answer is an IOException. One that answers 503,
    // because it is still starting, is a RestClientException or one of Kafka's
    // retriable exceptions. The deserializer may wrap any of them, so look at
    // every cause. A 404 is an answer: that schema does not exist.
    private static boolean registryUnavailable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof IOException || t instanceof RetriableException
                    || t instanceof RestClientException r && (r.getStatus() >= 500 || r.getStatus() == 429)) {
                return true;
            }
        }
        return false;
    }

    private static String causes(Throwable e) {
        StringBuilder b = new StringBuilder();
        for (Throwable t = e.getCause(); t != null; t = t.getCause()) {
            b.append(": ").append(t.getMessage());
        }
        return b.toString();
    }

    private static String str(GenericRecord r, String field) {
        Object v = r.get(field);
        return v == null ? null : v.toString();
    }
}
