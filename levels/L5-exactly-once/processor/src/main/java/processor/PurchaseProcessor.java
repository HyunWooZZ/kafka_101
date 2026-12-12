// PurchaseProcessor reads game.events and writes every purchase to
// game.purchases, which the finance pipeline sums into revenue.
//
// It works, most of the time. But after every deploy or crash, finance finds
// purchases counted twice in game.purchases, and the revenue report is too
// high. The previous owner's note:
//
//   "Restarts cause a few dupes. Finance can dedupe downstream."
//
// Finance says they cannot: they want each purchase in game.purchases exactly
// once, and they read it with isolation.level=read_committed.
//
// quest runs several copies of this program at once, each with a different
// -instance number, all in the same group. You do not need to run it
// yourself: `quest check L5-2` does.
//
// Rules: write each purchase's original record value unchanged, keep the flag
// names, and do not write anything except purchases to the output topic.
package processor;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.Flags;
import studio.GameEvent;

public class PurchaseProcessor {
    public static void main(String[] args) {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events");
        String output = flags.string("output", "game.purchases");
        String group = flags.string("group", "purchases");
        long instance = flags.integer("instance", 0); // which copy of the program this is (0, 1, 2, ...)

        // Transactions: https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html
        // (the "transactional producer" section) and sendOffsetsToTransaction.
        Properties cprops = new Properties();
        cprops.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        cprops.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        cprops.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cprops.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cprops.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Properties pprops = new Properties();
        pprops.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        pprops.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        pprops.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(cprops);
                KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(pprops)) {
            consumer.subscribe(List.of(topic));
            stopOnShutdown(consumer);
            System.err.printf("instance %d joined group %s%n", instance, group);

            while (true) {
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofSeconds(1))) {
                    if (!isPurchase(r.value())) {
                        continue;
                    }
                    producer.send(new ProducerRecord<>(output, r.key(), r.value()), (metadata, exception) -> {
                        if (exception != null) {
                            System.err.println("produce: " + exception);
                        }
                    });
                }
                // TODO(L5-2): Input offsets are committed in the background
                // (autocommit), and output records are sent in the background too.
                // The two are not tied together. Question: after a crash, which
                // purchases are written again, and which are never written?
                //
                // TODO(L5-3): An instance can also stall (a long GC pause) instead of
                // dying. The group gives its partitions to another instance, and then
                // the stalled one wakes up and carries on. Question: what stops the
                // zombie's writes from counting?
            }
        } catch (WakeupException e) {
            // Shutting down.
        }
    }

    static boolean isPurchase(byte[] value) {
        try {
            return GameEvent.PURCHASE.equals(GameEvent.parse(value).eventType());
        } catch (IOException e) {
            return false;
        }
    }

    // quest sends SIGTERM when the run is over, the way Kubernetes does before
    // it removes a pod. The JVM then runs shutdown hooks: this one makes a
    // waiting poll throw WakeupException and lets main finish its cleanup.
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
