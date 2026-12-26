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
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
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

        try (var db = Database.open(dsn);
                Decoder decoder = new Decoder(registry);
                KafkaProducer<byte[], byte[]> out = new KafkaProducer<>(pprops)) {
            Database.ensureSchema(db, APPLIED_SCHEMA);
            LiveOpsConsumer app = new LiveOpsConsumer(db, decoder, out, dlq);

            // The retry path is its own consumer group, so waiting for a
            // retry's due time never holds up the main topic. It stays a
            // consumer group in share mode too.
            KafkaConsumer<byte[], byte[]> retries = consumer(brokers, group + "-retry", group + "-retry-" + instance, protocol);
            Loop retryLoop = () -> consume(retries, RETRY_TOPIC, app::handleRetries);
            if (protocol.equals("share")) {
                KafkaShareConsumer<byte[], byte[]> main = shareConsumer(brokers, group);
                System.err.printf("instance %d joined share group %s%n", instance, group);
                runBoth(() -> app.share(main, topic), retryLoop, () -> {
                    decoder.stop(); // or a registry outage would hold up the shutdown
                    main.wakeup();
                    retries.wakeup();
                });
            } else {
                KafkaConsumer<byte[], byte[]> main = consumer(brokers, group, group + "-" + instance, protocol);
                System.err.printf("instance %d joined group %s%n", instance, group);
                runBoth(() -> consume(main, topic, app::handle), retryLoop, () -> {
                    decoder.stop(); // or a registry outage would hold up the shutdown
                    main.wakeup();
                    retries.wakeup();
                });
            }
        }
    }

    interface Loop {
        void run() throws Exception;
    }

    // runBoth runs the main loop and the retry loop, a thread each, until SIGTERM
    // or until one of them fails. A failure stops the other loop as well and ends
    // the program: half a consumer would look healthy while records pile up.
    static void runBoth(Loop main, Loop retry, Runnable wakeup) throws Exception {
        Thread caller = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            wakeup.run();
            try {
                caller.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        try (ExecutorService threads = Executors.newFixedThreadPool(2)) {
            ExecutorCompletionService<Void> loops = new ExecutorCompletionService<>(threads);
            for (Loop loop : List.of(main, retry)) {
                loops.submit(() -> {
                    loop.run();
                    return null;
                });
            }
            try {
                loops.take().get(); // the first loop to end; throws if it failed
            } finally {
                wakeup.run();
            }
            loops.take().get();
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
                commit(consumer);
            }
        } catch (WakeupException e) {
            // Shutting down.
        }
    }

    static void commit(KafkaConsumer<?, ?> consumer) {
        try {
            consumer.commitSync();
        } catch (CommitFailedException | RebalanceInProgressException e) {
            // The partitions moved on before the commit, or are about to. Their
            // next owner replays these records: effects count once, and a second
            // copy of a dead letter is harmless.
            System.err.println("commit: " + e.getMessage());
        }
    }

    // brokerDeadLetters says whether the broker writes the dead letters (L8-5,
    // KIP-1191). It does so only for records a share group rejects.
    boolean brokerDeadLetters() {
        return dlq.equals("none");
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
        sorted.sort(Comparator.comparing(Decoder.Event::playerId));
        for (int attempt = 1; ; attempt++) {
            try {
                applyOnce(sorted);
                return;
            } catch (SQLException e) {
                if (attempt == 5 || !isTransient(e)) {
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

    // Deadlocks (40P01) and serialization failures (40001) are gone when the
    // transaction is tried again. A failed JDBC batch reports the statement's
    // error as the next exception.
    static boolean isTransient(SQLException e) {
        for (SQLException x = e; x != null; x = x.getNextException()) {
            if ("40P01".equals(x.getSQLState()) || "40001".equals(x.getSQLState())) {
                return true;
            }
        }
        return false;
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

    // handle processes one batch from the main topic, and returns the records it
    // dead-lettered. When it returns, every record is taken care of: applied, or
    // parked in a topic that has acknowledged it.
    Set<ConsumerRecord<byte[], byte[]>> handle(List<ConsumerRecord<byte[], byte[]>> records) throws Exception {
        List<Decoder.Event> events = new ArrayList<>();
        List<ProducerRecord<byte[], byte[]>> parked = new ArrayList<>();
        Set<ConsumerRecord<byte[], byte[]>> dead = new HashSet<>();
        for (ConsumerRecord<byte[], byte[]> r : records) {
            Classified c = classify(r);
            switch (c.outcome()) {
                case DEAD -> {
                    if (brokerDeadLetters()) {
                        // Rejecting the record is enough, but the broker does
                        // not know the reason: keep it in the log.
                        System.err.printf("rejecting %s/%d/%d: %s%n", r.topic(), r.partition(), r.offset(), c.reason());
                    } else {
                        parked.add(deadLetter(r, c.reason()));
                    }
                    dead.add(r);
                }
                case LATER -> parked.add(retry(r, 1, Instant.now().plusSeconds(2)));
                case APPLY -> events.add(c.event());
            }
        }
        park(parked);
        applyEffects(events);
        return dead;
    }

    // Retries are rare, so one at a time is fine.
    void handleRetries(List<ConsumerRecord<byte[], byte[]>> records) throws Exception {
        for (ConsumerRecord<byte[], byte[]> r : records) {
            handleRetry(r);
        }
    }

    // handleRetry processes one record from the retry topic, waiting until it is
    // due. Sleeping in the poll loop is safe only because the longest delay (8 s)
    // is far below max.poll.interval.ms (5 minutes); for longer delays, pause()
    // the partition and keep polling.
    void handleRetry(ConsumerRecord<byte[], byte[]> r) throws Exception {
        int attempt = Integer.parseInt(header(r, "attempt"));
        long due = Long.parseLong(header(r, "not-before"));
        long wait = due - System.currentTimeMillis();
        if (wait > 0) {
            Thread.sleep(wait);
        }
        Classified c = classify(r);
        if (c.outcome() == Outcome.APPLY) {
            applyEffects(List.of(c.event()));
            return;
        }
        String reason = c.reason() + " (after " + attempt + " attempts)";
        boolean givenUp = c.outcome() == Outcome.DEAD || attempt >= MAX_ATTEMPTS;
        if (givenUp && !brokerDeadLetters()) {
            park(List.of(deadLetter(r, reason)));
            return;
        }
        if (givenUp) {
            // This loop is a consumer group: it cannot reject a record, and has
            // no dead-letter topic of its own. The record stays in the retry
            // topic, where it is safe, and the log says so.
            System.err.printf("still retrying %s: %s%n", header(r, "source"), reason);
        }
        // Back off: 2, 4, 8 s, then every 8 s.
        long delay = 1L << Math.min(attempt, 3);
        park(List.of(retry(r, attempt + 1, Instant.now().plusSeconds(delay))));
    }

    static KafkaShareConsumer<byte[], byte[]> shareConsumer(String brokers, String group) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        // Every record must be acknowledged on its own before the next poll.
        props.put(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit");
        return new KafkaShareConsumer<>(props);
    }

    // share consumes topic as a share group: records instead of partitions,
    // each acknowledged on its own.
    void share(KafkaShareConsumer<byte[], byte[]> consumer, String topic) throws Exception {
        try (consumer) {
            consumer.subscribe(List.of(topic));
            while (true) {
                List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
                consumer.poll(Duration.ofSeconds(1)).forEach(records::add);
                Set<ConsumerRecord<byte[], byte[]>> dead;
                try {
                    dead = handle(records);
                } catch (Exception e) {
                    // Nothing is lost: every record we hold goes back to the broker.
                    records.forEach(r -> consumer.acknowledge(r, AcknowledgeType.RELEASE));
                    acknowledge(consumer);
                    throw e;
                }
                // A record that failed only for now is accepted too: it waits in
                // the retry topic. RELEASE would bring it back at once, and after
                // five deliveries (group.share.delivery.count.limit) the broker
                // drops it, long before a ten-second outage is over.
                for (ConsumerRecord<byte[], byte[]> r : records) {
                    consumer.acknowledge(r, dead.contains(r) ? AcknowledgeType.REJECT : AcknowledgeType.ACCEPT);
                }
                acknowledge(consumer);
            }
        } catch (WakeupException e) {
            // Shutting down.
        }
    }

    // commitSync reports a failed acknowledgement in its result instead of
    // throwing, for example when the lock on the records ran out. The broker then
    // delivers them again, and applying them again changes nothing.
    static void acknowledge(KafkaShareConsumer<?, ?> consumer) {
        consumer.commitSync().forEach((tp, error) ->
                error.ifPresent(e -> System.err.println("acknowledge " + tp + ": " + e.getMessage())));
    }
}
