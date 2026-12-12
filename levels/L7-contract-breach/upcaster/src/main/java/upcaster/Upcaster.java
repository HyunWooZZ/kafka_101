// Upcaster moves game.events (schema v2) into game.events.v3 (schema v3), so
// readers can switch to v3 at their own pace while game servers keep writing v2.
//
// The transactional loop is your L5 processor: each batch's output records
// and input offsets commit together. What it does not do yet is the actual
// upcast: it copies the v2 records as they are.
//
// `quest check L7-3` runs 2 instances and crashes one of them.
//
// Rules: keep the flag names.
package upcaster;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.Flags;
import studio.Lab;

public class Upcaster {
    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events"); // schema v2
        String output = flags.string("output", "game.events.v3"); // schema v3
        String group = flags.string("group", "upcaster");
        long instance = flags.integer("instance", 0);
        String registry = flags.string("registry", Lab.REGISTRY_URL);
        String id = group + "-" + instance;

        Properties cprops = new Properties();
        cprops.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        cprops.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        cprops.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cprops.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cprops.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cprops.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cprops.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cprops.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
        cprops.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, id);

        Properties pprops = new Properties();
        pprops.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        pprops.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        pprops.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, id);
        // TODO(L7-3): Get ready to upcast: read v2 records (as in L6) and write
        // v3 ones (Schemas.gameEvent(3)). Questions: under which subject does
        // v3 belong? Why not under game.events-value?
        pprops.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(cprops);
                KafkaProducer<byte[], Object> producer = new KafkaProducer<>(pprops)) {
            producer.initTransactions();
            consumer.subscribe(List.of(topic));
            stopOnShutdown(consumer);
            System.err.printf("instance %d joined group %s%n", instance, group);

            while (true) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    continue;
                }
                producer.beginTransaction();
                try {
                    Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>();
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        producer.send(new ProducerRecord<>(output, r.key(), upcast(topic, r.value())));
                        next.put(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1));
                    }
                    producer.sendOffsetsToTransaction(next, consumer.groupMetadata());
                    producer.commitTransaction();
                } catch (ProducerFencedException e) {
                    throw e;
                } catch (KafkaException e) {
                    System.err.println("transaction aborted, reading again from committed offsets: " + e);
                    producer.abortTransaction();
                    rewind(consumer);
                }
            }
        } catch (WakeupException e) {
            // Shutting down.
        }
    }

    // upcast turns a v2 record value into a v3 one.
    static Object upcast(String topic, byte[] v2) throws Exception {
        // TODO(L7-3): Decode v2, build v3 (an Avro record for the v3
        // serializer). Questions: amount is in cents; what is amount_micros?
        // Which events get a price, and what do the others get?
        return v2;
    }

    static void rewind(KafkaConsumer<byte[], byte[]> consumer) {
        var assigned = consumer.assignment();
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(assigned);
        for (TopicPartition tp : assigned) {
            OffsetAndMetadata c = committed.get(tp);
            if (c == null) {
                consumer.seekToBeginning(List.of(tp));
            } else {
                consumer.seek(tp, c.offset());
            }
        }
    }

    static void stopOnShutdown(KafkaConsumer<?, ?> consumer) {
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                main.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
}
