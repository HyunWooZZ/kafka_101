// Reference solution for L2 (Event Night). Learners see this only after
// passing, to compare approaches; there is more than one correct answer.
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
    public static void main(String[] args) {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:9092");
        String topic = flags.string("topic", "game.events");

        // acks=all and idempotence are the producer's defaults since Kafka 3.0,
        // so the fix is mostly removing the previous owner's overrides:
        //   - acks=all: a record is acknowledged only once every in-sync replica
        //     has it, so losing the leader does not lose acknowledged records
        //     (together with min.insync.replicas=2 on the topic).
        //   - idempotence: retries after a lost response are deduplicated by the
        //     broker using the producer ID and sequence numbers.
        //   - no short delivery.timeout.ms: records keep retrying through leader
        //     election (default 2 minutes) instead of giving up after 2 s.
        // Batching stays: linger only trades a little latency for throughput,
        // and 500 ms is well inside the latency SLO.
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 500);

        // Callbacks run on the producer's I/O thread, hence the atomic counter.
        AtomicLong failed = new AtomicLong();
        // close() waits until every buffered record is acknowledged or has
        // failed; close(Duration.ZERO) drops what is left in the buffer.
        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            for (GameServer.Event ev : GameServer.events()) {
                producer.send(new ProducerRecord<>(topic, ev.key(), ev.value()), (metadata, exception) -> {
                    if (exception != null) {
                        failed.incrementAndGet();
                        System.err.println("send failed: " + exception);
                    }
                });
            }
        }

        // A non-zero exit is how a scheduler learns that this run lost data.
        if (failed.get() > 0) {
            System.err.println(failed.get() + " records failed to reach Kafka");
            System.exit(1);
        }
    }
}
