// Reference solution for L7-3 (We need v3 anyway). Learners see this only
// after passing, to compare approaches; there is more than one correct
// answer.
package upcaster;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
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
import studio.GameEvent;
import studio.Lab;
import studio.Schemas;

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
        pprops.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        pprops.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registry);
        // The serializer only looks schemas up. By default it would register
        // whatever schema a record happens to carry, so any producer could
        // change the contract without a review.
        pprops.put(AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS, false);
        registerContract(registry, output + "-value");
        // Read v2 as in L6: schemas cached by ID, resolved against our reader schema.
        avro.configure(Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registry), false);

        try (avro;
                KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(cprops);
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
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        producer.send(new ProducerRecord<>(output, r.key(), upcast(topic, r.value())));
                    }
                    producer.sendOffsetsToTransaction(records.nextOffsets(), consumer.groupMetadata());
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

    static final KafkaAvroDeserializer avro = new KafkaAvroDeserializer();
    static final Schema V2 = Schemas.gameEvent(2);
    static final Schema V3 = Schemas.gameEvent(3);
    // price is ["null", Price]: the second branch is the record.
    static final Schema PRICE = V3.getField("price").schema().getTypes().get(1);
    // amount is in cents, amount_micros in millionths of a dollar.
    static final long MICROS_PER_CENT = 10_000;

    // upcast turns a v2 record value into a v3 one.
    static Object upcast(String topic, byte[] v2) {
        GenericRecord in = (GenericRecord) avro.deserialize(topic, v2, V2);
        GenericRecord out = new GenericData.Record(V3);
        for (String f : List.of("event_id", "event_type", "player_id", "server_id", "session_id",
                "event_time", "match_id", "result", "item_id", "platform")) {
            out.put(f, in.get(f));
        }
        if (GameEvent.PURCHASE.equals(in.get("event_type").toString())) {
            GenericRecord price = new GenericData.Record(PRICE);
            price.put("amount_micros", (Long) in.get("amount") * MICROS_PER_CENT);
            price.put("currency", "USD");
            out.put("price", price);
        }
        return out;
    }

    // v3 is a new contract for a new topic, so it gets a subject of its own
    // (TopicNameStrategy), and game.events-value keeps its compatibility rules
    // for the producers that still write v2. Registering it is a deploy step: it
    // happens once, before any traffic, and an incompatible schema stops the
    // deploy, not a running pipeline. The lab has no pipeline, so the program
    // does it at startup; in production, CI does (L7-2).
    static void registerContract(String registry, String subject) throws Exception {
        try (SchemaRegistryClient client = new CachedSchemaRegistryClient(registry, 10)) {
            client.register(subject, new AvroSchema(V3));
        }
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
