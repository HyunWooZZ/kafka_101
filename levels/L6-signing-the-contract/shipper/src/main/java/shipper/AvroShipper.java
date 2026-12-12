// AvroShipper takes the events a game server emits and sends them to Kafka.
//
// This is your L2 shipper, with L2's fixes in place. Finance and analytics
// now read game.events too, and they want a contract instead of "it's JSON,
// look at a few records": every record must be Avro, with its schema
// registered in Schema Registry under game.events-value.
//
// The game server still hands you JSON. Convert each event and ship it in the
// Confluent wire format. `quest check L6-2` builds, runs, and grades it.
//
// Rules: do not change the studio package (the game server) or the flag names.
package shipper;

import java.io.IOException;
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
        // TODO(L6-2): Ship Avro in the Confluent wire format instead of JSON.
        // Questions: what are the 5 bytes in front of the Avro body, and who
        // writes them? Before the first record, the registry must know the
        // schema: under which subject (TopicNameStrategy), and what does every
        // record carry instead of the schema itself?
        // Tools: Schemas.gameEvent(1), toAvro below, and Confluent's
        // KafkaAvroSerializer (https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/serdes-avro.html).
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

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
        // TODO(L6-2): return the event as an Avro record instead of JSON.
        return json;
    }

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
