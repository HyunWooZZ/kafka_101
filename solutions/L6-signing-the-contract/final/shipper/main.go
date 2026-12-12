// Reference solution for L6-2 (Ship Avro). Learners see this only after
// passing, to compare approaches; there is more than one correct answer.
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"kafka101/pkg/studio"
)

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

// encoder writes events with one registered schema.
type encoder struct {
	schema avro.Schema
	header [5]byte // magic byte 0, then the schema ID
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

	// Register once at startup. Registering a schema the subject already has
	// returns the existing ID, so restarts are safe. TopicNameStrategy: the
	// subject is <topic>-value.
	text, err := studio.GameEventSchema(1)
	if err != nil {
		log.Fatal(err)
	}
	reg, err := sr.NewClient(sr.URLs(*registry))
	if err != nil {
		log.Fatal(err)
	}
	ss, err := reg.CreateSchema(ctx, *topic+"-value", sr.Schema{Schema: text, Type: sr.TypeAvro})
	if err != nil {
		log.Fatalf("register schema: %v", err)
	}
	s, err := avro.Parse(text)
	if err != nil {
		log.Fatal(err)
	}
	enc := &encoder{schema: s}
	binary.BigEndian.PutUint32(enc.header[1:], uint32(ss.ID))
	log.Printf("schema v1 registered under %s-value with ID %d", *topic, ss.ID)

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
		value, err := enc.encode(ev.Value)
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

// encode turns the game server's JSON into the Confluent wire format.
func (e *encoder) encode(jsonValue []byte) ([]byte, error) {
	ev, err := studio.Decode(jsonValue)
	if err != nil {
		return nil, err
	}
	body, err := avro.Marshal(e.schema, toAvro(ev))
	if err != nil {
		return nil, err
	}
	return append(e.header[:], body...), nil
}
