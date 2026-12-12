// Reference solution for L8 (Poison Pill). Learners see this only after
// passing, to compare approaches; there is more than one correct answer.
package consumer;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.Database;
import studio.Flags;
import studio.Fraud;
import studio.GameEvent;
import studio.Lab;

public class LiveOpsConsumer {
    static final String APPLIED_SCHEMA = "CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)";
    static final String APPLY_PURCHASE = """
            WITH new AS (INSERT INTO applied_events (event_id) VALUES (?) ON CONFLICT DO NOTHING RETURNING event_id)
            INSERT INTO player_stats (player_id, purchases, spent) SELECT ?, 1, ? FROM new
            ON CONFLICT (player_id) DO UPDATE
            SET purchases = player_stats.purchases + 1, spent = player_stats.spent + EXCLUDED.spent""";
    static final String APPLY_MATCH_END = """
            WITH new AS (INSERT INTO applied_events (event_id) VALUES (?) ON CONFLICT DO NOTHING RETURNING event_id)
            INSERT INTO player_stats (player_id, matches, wins) SELECT ?, 1, ? FROM new
            ON CONFLICT (player_id) DO UPDATE
            SET matches = player_stats.matches + 1, wins = player_stats.wins + EXCLUDED.wins""";

    static final String RETRY_TOPIC = "game.events.retry";
    // A record still failing after this many tries goes to the DLQ instead
    // of circling forever.
    static final int MAX_ATTEMPTS = 8;

    /** What to do with one record. */
    enum Outcome { APPLY, DEAD, LATER }

    record Classified(Decoder.Event event, Outcome outcome, String reason) {}

    final DataSource db;
    final Decoder decoder;
    final KafkaProducer<byte[], byte[]> out; // dead letters and retries
    final String dlq;

    LiveOpsConsumer(DataSource db, Decoder decoder, KafkaProducer<byte[], byte[]> out, String dlq) {
        this.db = db;
        this.decoder = decoder;
        this.out = out;
        this.dlq = dlq;
    }

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String brokers = flags.string("brokers", "localhost:30093");
        String topic = flags.string("topic", "game.events");
        String group = flags.string("group", "live-ops");
        String dsn = flags.string("db", Lab.DSN);
        long instance = flags.integer("instance", 0);
        String registry = flags.string("registry", Lab.REGISTRY_URL);
        String dlq = flags.string("dlq", "game.events.dlq");
        String protocol = flags.string("group-protocol", "classic");

        Properties pprops = new Properties();
        pprops.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        pprops.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        pprops.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        try (var db = Database.open(dsn); KafkaProducer<byte[], byte[]> out = new KafkaProducer<>(pprops)) {
            Database.ensureSchema(db, APPLIED_SCHEMA);
            LiveOpsConsumer app = new LiveOpsConsumer(db, new Decoder(registry), out, dlq);

            if (protocol.equals("share")) {
                System.err.printf("instance %d joined share group %s%n", instance, group);
                app.share(brokers, topic, group);
                return;
            }

            // The retry path is its own consumer group, so waiting for a
            // retry's due time never holds up the main topic.
            KafkaConsumer<byte[], byte[]> main = consumer(brokers, group, group + "-" + instance, protocol);
            KafkaConsumer<byte[], byte[]> retries = consumer(brokers, group + "-retry", group + "-retry-" + instance, protocol);
            Thread mainThread = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                main.wakeup();
                retries.wakeup();
                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));

            Exception[] retryFailure = new Exception[1];
            Thread retryThread = Thread.ofPlatform().name("retry").start(() -> {
                try {
                    consume(retries, RETRY_TOPIC, records -> {
                        for (ConsumerRecord<byte[], byte[]> r : records) {
                            app.handleRetry(r);
                        }
                    });
                } catch (Exception e) {
                    retryFailure[0] = e;
                    main.wakeup(); // stop the main path too: exit and let the group recover
                }
            });
            System.err.printf("instance %d joined group %s%n", instance, group);
            try {
                consume(main, topic, app::handle);
            } finally {
                retries.wakeup();
                retryThread.join();
            }
            if (retryFailure[0] != null) {
                throw retryFailure[0];
            }
        }
    }

    static KafkaConsumer<byte[], byte[]> consumer(String brokers, String group, String instanceId, String protocol) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);
        if (protocol.equals("consumer")) {
            props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
        }
        return new KafkaConsumer<>(props);
    }

    interface Handler {
        void handle(List<ConsumerRecord<byte[], byte[]>> records) throws Exception;
    }

    // consume runs a consumer group on topic, committing after each poll whose
    // records were all handled, until the consumer is woken up.
    static void consume(KafkaConsumer<byte[], byte[]> consumer, String topic, Handler handler) throws Exception {
        try (consumer) {
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                for (TopicPartition tp : records.partitions()) {
                    handler.handle(records.records(tp));
                }
                consumer.commitSync();
            }
        } catch (WakeupException e) {
            // Shutting down.
        }
    }

    // classify decodes a record and decides what happens to it.
    Classified classify(ConsumerRecord<byte[], byte[]> r) throws InterruptedException {
        Decoder.Event ev;
        try {
            ev = decoder.decode(r.topic(), r.value());
        } catch (Decoder.PoisonException e) {
            return new Classified(null, Outcome.DEAD, e.getMessage());
        }
        if (GameEvent.PURCHASE.equals(ev.eventType()) && ev.amount() < 0) {
            return new Classified(ev, Outcome.DEAD, "purchase with a negative amount (" + ev.amount() + ")");
        }
        try {
            Fraud.checkFraud(ev.eventId(), ev.eventTime());
        } catch (Fraud.TryAgainException e) {
            return new Classified(ev, Outcome.LATER, e.getMessage());
        }
        return new Classified(ev, Outcome.APPLY, "");
    }

    // deadLetter is the record as it arrived, plus why and where from.
    ProducerRecord<byte[], byte[]> deadLetter(ConsumerRecord<byte[], byte[]> r, String reason) {
        Headers h = sourceHeaders(r);
        h.add("error", reason.getBytes(StandardCharsets.UTF_8));
        return new ProducerRecord<>(dlq, null, r.key(), r.value(), h);
    }

    // retry parks the record in the retry topic until notBefore.
    static ProducerRecord<byte[], byte[]> retry(ConsumerRecord<byte[], byte[]> r, int attempt, Instant notBefore) {
        Headers h = sourceHeaders(r);
        h.add("attempt", Integer.toString(attempt).getBytes(StandardCharsets.UTF_8));
        h.add("not-before", Long.toString(notBefore.toEpochMilli()).getBytes(StandardCharsets.UTF_8));
        return new ProducerRecord<>(RETRY_TOPIC, null, r.key(), r.value(), h);
    }

    // sourceHeaders keeps where a record first came from, across retries.
    static Headers sourceHeaders(ConsumerRecord<byte[], byte[]> r) {
        Header source = r.headers().lastHeader("source");
        byte[] value = source != null ? source.value()
                : (r.topic() + "/" + r.partition() + "/" + r.offset()).getBytes(StandardCharsets.UTF_8);
        return new RecordHeaders().add("source", value);
    }

    static String header(ConsumerRecord<byte[], byte[]> r, String key) {
        Header h = r.headers().lastHeader(key);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    // park produces records and waits until Kafka has every one of them. Only
    // then may the input offsets be committed: otherwise a crash loses them.
    void park(List<ProducerRecord<byte[], byte[]>> records) throws Exception {
        List<Future<?>> acks = new ArrayList<>();
        for (ProducerRecord<byte[], byte[]> r : records) {
            acks.add(out.send(r));
        }
        for (Future<?> ack : acks) {
            ack.get();
        }
    }

    // applyEffects applies events in one transaction; each event counts once.
    void applyEffects(List<Decoder.Event> events) throws SQLException {
        if (events.isEmpty()) {
            return;
        }
        // Rows are locked in player order, so two transactions rarely wait
        // for each other. Share-group members apply records of the same
        // player at the same time, so a deadlock can still happen: it is
        // transient, and the transaction is simply tried again.
        List<Decoder.Event> sorted = new ArrayList<>(events);
        sorted.sort(java.util.Comparator.comparing(Decoder.Event::playerId));
        for (int attempt = 1; ; attempt++) {
            try {
                applyOnce(sorted);
                return;
            } catch (SQLException e) {
                boolean transientError = "40P01".equals(e.getSQLState()) || "40001".equals(e.getSQLState())
                        || (e.getNextException() != null && "40P01".equals(e.getNextException().getSQLState()));
                if (!transientError || attempt == 5) {
                    throw e;
                }
                try {
                    Thread.sleep(50L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    private void applyOnce(List<Decoder.Event> events) throws SQLException {
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement purchase = c.prepareStatement(APPLY_PURCHASE);
                    PreparedStatement matchEnd = c.prepareStatement(APPLY_MATCH_END)) {
                for (Decoder.Event ev : events) {
                    switch (ev.eventType()) {
                        case GameEvent.PURCHASE -> {
                            purchase.setString(1, ev.eventId());
                            purchase.setString(2, ev.playerId());
                            purchase.setLong(3, ev.amount());
                            purchase.addBatch();
                        }
                        case GameEvent.MATCH_END -> {
                            matchEnd.setString(1, ev.eventId());
                            matchEnd.setString(2, ev.playerId());
                            matchEnd.setInt(3, "win".equals(ev.result()) ? 1 : 0);
                            matchEnd.addBatch();
                        }
                        default -> {}
                    }
                }
                purchase.executeBatch();
                matchEnd.executeBatch();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }

    // handle processes one partition's batch from the main topic.
    void handle(List<ConsumerRecord<byte[], byte[]>> records) throws Exception {
        List<Decoder.Event> events = new ArrayList<>();
        List<ProducerRecord<byte[], byte[]>> parked = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> r : records) {
            Classified c = classify(r);
            switch (c.outcome()) {
                case DEAD -> parked.add(deadLetter(r, c.reason()));
                case LATER -> parked.add(retry(r, 1, Instant.now().plusSeconds(2)));
                case APPLY -> events.add(c.event());
            }
        }
        park(parked);
        applyEffects(events);
    }

    // handleRetry processes one record from the retry topic, waiting until it
    // is due. Retries are rare, so one at a time is fine.
    void handleRetry(ConsumerRecord<byte[], byte[]> r) throws Exception {
        int attempt = Integer.parseInt(header(r, "attempt"));
        long due = Long.parseLong(header(r, "not-before"));
        long wait = due - System.currentTimeMillis();
        if (wait > 0) {
            Thread.sleep(wait);
        }
        Classified c = classify(r);
        if (c.outcome() == Outcome.DEAD || (c.outcome() == Outcome.LATER && attempt >= MAX_ATTEMPTS)) {
            park(List.of(deadLetter(r, c.reason() + " (after " + attempt + " attempts)")));
        } else if (c.outcome() == Outcome.LATER) {
            // Back off: 2, 4, 8 s, then every 8 s.
            long delay = Math.min(1L << attempt, 8);
            park(List.of(retry(r, attempt + 1, Instant.now().plusSeconds(delay))));
        } else {
            applyEffects(List.of(c.event()));
        }
    }

    // share consumes topic as a share group: records instead of partitions,
    // each acknowledged on its own.
    void share(String brokers, String topic, String group) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        // Every record must be acknowledged on its own before the next poll.
        props.put(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit");

        try (KafkaShareConsumer<byte[], byte[]> consumer = new KafkaShareConsumer<>(props)) {
            Thread mainThread = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumer.wakeup();
                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = consumer.poll(Duration.ofSeconds(1));
                } catch (WakeupException e) {
                    return;
                }
                List<Decoder.Event> events = new ArrayList<>();
                List<ConsumerRecord<byte[], byte[]>> good = new ArrayList<>();
                List<ConsumerRecord<byte[], byte[]>> bad = new ArrayList<>();
                List<ConsumerRecord<byte[], byte[]>> again = new ArrayList<>();
                List<ProducerRecord<byte[], byte[]>> parked = new ArrayList<>();
                try {
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        Classified c = classify(r);
                        switch (c.outcome()) {
                            case DEAD -> {
                                // Kafka 4.4 can dead-letter rejected records itself (KIP-1191).
                                parked.add(deadLetter(r, c.reason()));
                                bad.add(r);
                            }
                            // Redelivered later, to any member; after the
                            // delivery-count limit the broker gives up on it.
                            case LATER -> again.add(r);
                            case APPLY -> {
                                events.add(c.event());
                                good.add(r);
                            }
                        }
                    }
                    park(parked);
                    applyEffects(events);
                } catch (Exception e) {
                    // Nothing is lost: every record we hold goes back to the broker.
                    for (ConsumerRecord<byte[], byte[]> r : records) {
                        consumer.acknowledge(r, AcknowledgeType.RELEASE);
                    }
                    consumer.commitSync();
                    throw e;
                }
                good.forEach(r -> consumer.acknowledge(r, AcknowledgeType.ACCEPT));
                bad.forEach(r -> consumer.acknowledge(r, AcknowledgeType.REJECT));
                again.forEach(r -> consumer.acknowledge(r, AcknowledgeType.RELEASE));
                consumer.commitSync();
            }
        }
    }
}
