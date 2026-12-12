// Partial fix for L2: closing without dropping records and error handling
// only, the previous owner's producer settings unchanged. Used by CI to check
// the boss fight still fails.
package shipper;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import studio.Flags;
import studio.GameServer;

public class Shipper {
    static final AtomicLong failed = new AtomicLong();

    public static void main(String[] args) {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:9092");
        String topic = flags.string("topic", "game.events");

        // The previous owner's producer settings.
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1500);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 2000);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 500);

        Producer<String, String> producer = new KafkaProducer<>(props);
        for (GameServer.Event ev : GameServer.events()) {
            ship(producer, topic, ev);
        }
        producer.flush();
        producer.close();

        if (failed.get() > 0) {
            System.err.println(failed.get() + " records failed to reach Kafka");
            System.exit(1);
        }
    }

    // ship sends one event to Kafka. send is asynchronous; the outcome arrives in the callback.
    static void ship(Producer<String, String> producer, String topic, GameServer.Event ev) {
        producer.send(new ProducerRecord<>(topic, ev.key(), ev.value()), (metadata, exception) -> {
            if (exception != null) {
                failed.incrementAndGet();
                System.err.println("send failed: " + exception);
            }
        });
    }
}
