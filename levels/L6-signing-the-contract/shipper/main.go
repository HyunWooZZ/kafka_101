// shipper takes the events a game server emits and sends them to Kafka.
//
// This is your L2 shipper, with L2's fixes in place. Finance and analytics
// now read game.events too, and they want a contract instead of "it's JSON,
// look at a few records": every record must be Avro, with its schema
// registered in Schema Registry under game.events-value.
//
// The game server still hands you JSON. Convert each event and ship it in the
// Confluent wire format. `quest check L6-2` builds, runs, and grades it.
//
// Rules: do not change the studio package (the game server) or the flag names.
package main

import (
	"context"
	"flag"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/pkg/studio"
)

// gameEvent is a game event as schema v1 describes it (see
// studio.GameEventSchema(1)). Avro unions such as ["null", "string"] map to
// pointers. hamba/avro reads the field names from the `avro` tags.
type gameEvent struct {
	EventID   string    `avro:"event_id"`
	EventType string    `avro:"event_type"`
	PlayerID  string    `avro:"player_id"`
	ServerID  string    `avro:"server_id"`
	SessionID string    `avro:"session_id"`
	EventTime time.Time `avro:"event_time"`
	MatchID   *string   `avro:"match_id"`
	Result    *string   `avro:"result"`
	ItemID    *string   `avro:"item_id"`
	Amount    int64     `avro:"amount"`
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func toAvro(ev studio.GameEvent) gameEvent {
	return gameEvent{
		EventID: ev.EventID, EventType: string(ev.Type), PlayerID: ev.PlayerID, ServerID: ev.ServerID,
		SessionID: ev.SessionID, EventTime: ev.EventTime, MatchID: optional(ev.MatchID),
		Result: optional(ev.Result), ItemID: optional(ev.ItemID), Amount: ev.Amount,
	}
}

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:9092", "bootstrap brokers")
		topic    = flag.String("topic", "game.events", "topic to produce to")
		events   = flag.Int64("events", 10000, "number of events the game server emits")
		rate     = flag.Float64("rate", 1000, "events per second")
		seed     = flag.Int64("seed", 1, "game world seed")
		ledger   = flag.String("ledger", "ledger.csv", "where the game server records what it handed over")
		registry = flag.String("registry", studio.RegistryURL, "Schema Registry URL")
	)
	flag.Parse()
	ctx := context.Background()

	// TODO(L6-2): Before the first record, the registry must know the schema.
	// Questions: under which subject (TopicNameStrategy)? What do you get
	// back that every record must carry? What if the schema is already there?
	// Tools: studio.GameEventSchema(1), github.com/twmb/franz-go/pkg/sr.
	_ = registry

	server, err := studio.NewGameServer(ctx, studio.Config{
		Seed: *seed, Rate: *rate, Limit: *events, Ledger: *ledger,
	})
	if err != nil {
		log.Fatal(err)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.ProducerLinger(20*time.Millisecond),
	)
	if err != nil {
		log.Fatal(err)
	}

	var failed atomic.Int64
	for ev := range server.Events() {
		value, err := encode(ev.Value)
		if err != nil {
			log.Fatalf("encode: %v", err)
		}
		cl.Produce(ctx, &kgo.Record{Key: ev.Key, Value: value}, func(r *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
				log.Printf("produce failed: %v", err)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		log.Fatalf("flush: %v", err)
	}
	cl.Close()
	if n := failed.Load(); n > 0 {
		log.Fatalf("%d records failed to reach Kafka", n)
	}
}

// encode turns the game server's JSON into the record value to ship.
func encode(jsonValue []byte) ([]byte, error) {
	// TODO(L6-2): Ship Avro in the Confluent wire format instead of JSON.
	// Questions: what are the 5 bytes in front of the Avro body? Which schema
	// does avro.Marshal need, and how often should you parse it?
	// Tools: studio.Decode, toAvro, github.com/hamba/avro/v2.
	return jsonValue, nil
}
