// Reference solution for L5 (Exactly Once). Learners see this only after
// passing, to compare approaches; there is more than one correct answer.
package processor;

import java.io.IOException;
import java.time.Duration;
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
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.Flags;
import studio.GameEvent;

public class PurchaseProcessor {
    public static void main(String[] args) throws InterruptedException {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events");
        String output = flags.string("output", "game.purchases");
        String group = flags.string("group", "purchases");
        long instance = flags.integer("instance", 0);
        String id = group + "-" + instance;

        Properties cprops = new Properties();
        cprops.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        cprops.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        cprops.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cprops.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cprops.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Offsets are committed by the transaction, not by the consumer.
        cprops.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Read only committed input. With read_committed the consumer also asks
        // for stable offsets (KIP-447): it waits for the previous owner's
        // pending transactional offset commits before fetching.
        cprops.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        // A frozen member loses its partitions within 10 s, inside the SLA.
        cprops.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
        // Static membership (as in L3): a crashed instance that restarts takes
        // its old place in the group without waiting for its session to expire.
        cprops.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, id);

        Properties pprops = new Properties();
        pprops.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        pprops.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        pprops.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        // Unique per instance and stable across its restarts. Since KIP-447,
        // zombies are fenced through the group generation sent with
        // sendOffsetsToTransaction, so one ID per instance is enough.
        pprops.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, id);

        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(cprops);
                KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(pprops)) {
            // Registers the transactional ID. If a previous run of this instance
            // crashed mid-transaction, this aborts its open transaction now
            // instead of letting it block the partitions' offsets until it times out.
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
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        if (isPurchase(r)) {
                            producer.send(new ProducerRecord<>(output, r.key(), r.value()));
                        }
                    }
                    // The input offsets join the transaction: the outputs and the
                    // offsets are committed together, or not at all. The group
                    // metadata carries our generation, so a zombie's commit fails.
                    producer.sendOffsetsToTransaction(records.nextOffsets(), consumer.groupMetadata());
                    commit(producer);
                    backoff = 100;
                } catch (ProducerFencedException e) {
                    // Another producer with our transactional ID took over; this
                    // one can never be used again.
                    throw e;
                } catch (KafkaException e) {
                    // A failed send, or a rebalance mid-transaction (for example,
                    // we were the frozen zombie). Abort: the outputs become
                    // invisible to read_committed readers. Then go back to the
                    // committed offsets, so whoever owns these partitions now
                    // reads them again. If the producer is beyond saving (it lost
                    // its authorization, say), the abort fails too and ends the
                    // program.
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

    // A record that cannot be read is left out, and the log says which one: it
    // may have been a purchase. L8 sends such records to a dead-letter topic.
    static boolean isPurchase(ConsumerRecord<byte[], byte[]> r) {
        try {
            return GameEvent.PURCHASE.equals(GameEvent.parse(r.value()).eventType());
        } catch (IOException e) {
            System.err.printf("skipping undecodable record at %d/%d: %s%n", r.partition(), r.offset(), e.getMessage());
            return false;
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
