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

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.IOException;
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
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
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
        // TODO(L7-3): get ready to read v2 records (as in L6) and write v3 ones
        // (Schemas.gameEvent(3)). Under which subject does v3 belong, and why
        // not under game.events-value?
        pprops.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(cprops);
                KafkaProducer<byte[], Object> producer = new KafkaProducer<>(pprops)) {
            producer.initTransactions();
            consumer.subscribe(List.of(topic));
            stopOnShutdown(consumer);
            System.err.printf("instance %d joined group %s%n", instance, group);

            long backoff = 100; // ms to wait after an aborted transaction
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
                    commit(producer);
                    backoff = 100;
                } catch (ProducerFencedException e) {
                    // This producer can never be used again.
                    throw e;
                } catch (KafkaException e) {
                    if (e instanceof SerializationException && !registryUnavailable(e)) {
                        // A record that cannot be converted: reading it again
                        // changes nothing, so stop instead of aborting and
                        // rewinding forever (L8 sends such records to a
                        // dead-letter topic). Closing the producer aborts the
                        // open transaction.
                        throw e;
                    }
                    System.err.println("transaction aborted, reading again from committed offsets: " + e);
                    producer.abortTransaction();
                    rewind(consumer);
                    // An error that lasts would otherwise repeat this at full speed.
                    Thread.sleep(backoff);
                    backoff = Math.min(2 * backoff, 2000);
                }
            }
        } catch (WakeupException e) {
            // Shutting down.
        }
    }

    // upcast turns a v2 record value into a v3 one.
    static Object upcast(String topic, byte[] v2) throws Exception {
        // TODO(L7-3): return the event as v3. amount is in cents; what is
        // amount_micros? Which events get a price, and what do the others get?
        return v2;
    }

    // A registry that does not answer, or answers 5xx or 429, is an outage. The
    // serializers may wrap the error, so look at every cause (see L6).
    static boolean registryUnavailable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof IOException || t instanceof RetriableException
                    || t instanceof RestClientException r && (r.getStatus() >= 500 || r.getStatus() == 429)) {
                return true;
            }
        }
        return false;
    }

    // A commit that times out does not say whether the transaction was
    // committed. Aborting is not allowed then, because the commit may already
    // have happened: the one safe step is the same call again, which reports
    // how it really ended.
    static void commit(KafkaProducer<?, ?> producer) {
        while (true) {
            try {
                producer.commitTransaction();
                return;
            } catch (TimeoutException e) {
                System.err.println("commit timed out, asking again: " + e.getMessage());
            }
        }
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
