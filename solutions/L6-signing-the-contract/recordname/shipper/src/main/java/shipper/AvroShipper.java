// Wrong variant for CI: registers under the record name (studio.GameEvent)
// instead of game.events-value, so readers and compatibility checks that
// follow TopicNameStrategy never find the schema.
package shipper;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.RecordNameStrategy;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import studio.Flags;
import studio.GameEvent;
import studio.GameServer;
import studio.Lab;
import studio.Schemas;

public class AvroShipper {
    public static void main(String[] args) throws IOException {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:9092");
        String topic = flags.string("topic", "game.events");
        String registry = flags.string("registry", Lab.REGISTRY_URL);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        // KafkaAvroSerializer writes the Confluent wire format: magic byte 0,
        // the 4-byte schema ID, then the Avro body. On the first record it
        // registers the schema (auto.register.schemas, on by default) under
        // the subject game.events-value (TopicNameStrategy, the default), and
        // caches the ID it gets back; registering a schema that is already
        // there returns the existing ID.
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registry);
        props.put(AbstractKafkaSchemaSerDeConfig.VALUE_SUBJECT_NAME_STRATEGY, RecordNameStrategy.class);

        AtomicLong failed = new AtomicLong();
        try (Producer<String, Object> producer = new KafkaProducer<>(props)) {
            for (GameServer.Event ev : GameServer.events()) {
                producer.send(new ProducerRecord<>(topic, ev.key(), value(ev.value())), (metadata, exception) -> {
                    if (exception != null) {
                        failed.incrementAndGet();
                        System.err.println("send failed: " + exception);
                    }
                });
            }
        }
        if (failed.get() > 0) {
            System.err.println(failed.get() + " records failed to reach Kafka");
            System.exit(1);
        }
    }

    // value turns the game server's JSON into the record value to ship.
    static Object value(String json) throws IOException {
        return toAvro(GameEvent.parse(json.getBytes(StandardCharsets.UTF_8)), V1);
    }

    static final Schema V1 = Schemas.gameEvent(1);

    // toAvro builds a game event in the shape of schema version 1
    // (Schemas.gameEvent(1)). event_time is a timestamp-millis: epoch
    // milliseconds. Unions such as ["null", "string"] take null or a value.
    static GenericRecord toAvro(GameEvent ev, Schema schema) {
        GenericRecord r = new GenericData.Record(schema);
        r.put("event_id", ev.eventId());
        r.put("event_type", ev.eventType());
        r.put("player_id", ev.playerId());
        r.put("server_id", ev.serverId());
        r.put("session_id", ev.sessionId());
        r.put("event_time", ev.eventTime().toInstant().toEpochMilli());
        r.put("match_id", ev.matchId());
        r.put("result", ev.result());
        r.put("item_id", ev.itemId());
        r.put("amount", ev.amount());
        return r;
    }
}
