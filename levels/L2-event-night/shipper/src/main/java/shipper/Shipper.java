// Shipper takes the events a game server emits and sends them to Kafka.
//
// You inherited this code. After the last Event Night, the live-ops team
// reported missing purchase events. The previous owner left one note before
// leaving the company:
//
//   "Had to be fast, so I turned acks and timeouts down and made batches big.
//    Losing a few now and then is unavoidable."
//
// Your job is to fix this file until it meets the L2 SLOs.
// You do not need to run it yourself: `quest check L2-2` builds, runs, and grades it.
// quest plays the game servers: they write events to standard input, one
// key<TAB>json line each, and GameServer.events() reads them. Print your own
// messages with System.err.
//
// Rules: do not change the studio package (the game server) or the flag names.
package shipper;

import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import studio.Flags;
import studio.GameServer;

public class Shipper {
    public static void main(String[] args) {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:9092");
        String topic = flags.string("topic", "game.events");

        // The previous owner's producer settings.
        // After reading chapter 3, ask of each one: "with this value, what happens when a broker dies?"
        // Producer configs: https://kafka.apache.org/documentation/#producerconfigs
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

        // TODO(L2-2): at the moment send returns, where is the record? And what
        // happens to it here?
        producer.close(Duration.ZERO); // do not hang on shutdown
    }

    // ship sends one event to Kafka. send is asynchronous; the outcome arrives in the callback.
    static void ship(Producer<String, String> producer, String topic, GameServer.Event ev) {
        producer.send(new ProducerRecord<>(topic, ev.key(), ev.value()), (metadata, exception) -> {
            // TODO(L2-2): failed sends go unnoticed. How should one be surfaced, and
            // how should the program exit?
        });
    }
}
