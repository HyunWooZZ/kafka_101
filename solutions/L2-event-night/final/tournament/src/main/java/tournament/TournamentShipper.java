// Reference solution for L2-5. Learners see this only after passing, to
// compare approaches; there is more than one correct answer.
// TournamentShipper ships the events of a tournament night. Three star
// players and their training bots play nonstop: they make four of five events.
//
// The producer settings are right (L2-2). Operations has already doubled the
// partitions and added a broker, and one partition is still far busier than
// the others: its consumer is an hour behind while the rest are idle.
//
// The only team that reads this topic pairs each match_start with its
// match_end, and needs a match's events in order. Nobody here needs more.
//
// Rules: read events with GameServer.events(), keep the flag names, and do
// not change the events themselves.
package tournament;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import studio.Flags;
import studio.GameEvent;
import studio.GameServer;

public class TournamentShipper {
    public static void main(String[] args) {
        Flags flags = Flags.parse(args);
        String topic = flags.string("topic", "game.events");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, flags.string("brokers", "localhost:30093"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);

        AtomicLong failed = new AtomicLong();
        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            for (GameServer.Event ev : GameServer.events()) {
                producer.send(new ProducerRecord<>(topic, keyOf(ev), ev.value()), (metadata, e) -> {
                    if (e != null) {
                        failed.incrementAndGet();
                        System.err.println("send failed: " + e.getMessage());
                    }
                });
            }
        } // close waits for every record in flight
        if (failed.get() > 0) {
            System.exit(1);
        }
    }

    // keyOf picks the session: a match lies inside one, so its events stay
    // together and in order, and even a star player's sessions are short and
    // many. (The match ID with the session as a fallback works as well.)
    static String keyOf(GameServer.Event ev) {
        try {
            return GameEvent.parse(ev.value().getBytes(StandardCharsets.UTF_8)).sessionId();
        } catch (IOException e) {
            return ev.key();
        }
    }
}
