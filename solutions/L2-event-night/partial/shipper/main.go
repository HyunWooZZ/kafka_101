// Partial fix for L2: Flush and error handling only, previous owner's
// producer settings unchanged. Used by CI to check the boss fight still fails.
//
// shipper takes the events a game server emits and sends them to Kafka.
//
// You inherited this code. After the last Event Night, the live-ops team
// reported missing purchase events. The previous owner left one note before
// leaving the company:
//
//	"Had to be fast, so I turned acks and timeouts down and made batches big.
//	 Losing a few now and then is unavoidable."
//
// Your job is to fix this file until it meets the L2 SLOs.
// You do not need to run it yourself: `quest check L2-2` builds, runs, and grades it.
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

func main() {
	var (
		brokers = flag.String("brokers", "localhost:9092", "bootstrap brokers")
		topic   = flag.String("topic", "game.events", "topic to produce to")
		events  = flag.Int64("events", 10000, "number of events the game server emits")
		rate    = flag.Float64("rate", 1000, "events per second")
		seed    = flag.Int64("seed", 1, "game world seed")
		ledger  = flag.String("ledger", "ledger.csv", "where the game server records what it handed over")
	)
	flag.Parse()
	ctx := context.Background()

	server, err := studio.NewGameServer(ctx, studio.Config{
		Seed: *seed, Rate: *rate, Limit: *events, Ledger: *ledger,
	})
	if err != nil {
		log.Fatal(err)
	}

	// The previous owner's producer settings.
	// After reading chapter 3, ask of each option: "with this value, what happens when a broker dies?"
	// franz-go producer options: https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#ProducerOpt
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.RequiredAcks(kgo.LeaderAck()),
		kgo.DisableIdempotentWrite(),
		kgo.RecordDeliveryTimeout(2*time.Second),
		kgo.ProducerLinger(500*time.Millisecond),
	)
	if err != nil {
		log.Fatal(err)
	}

	for ev := range server.Events() {
		ship(ctx, cl, ev)
	}

	if err := cl.Flush(ctx); err != nil {
		log.Fatalf("flush: %v", err)
	}
	cl.Close()
	if n := failed.Load(); n > 0 {
		log.Fatalf("%d records failed to reach Kafka", n)
	}
}

var failed atomic.Int64

// ship sends one event to Kafka. Produce is asynchronous; the outcome arrives in the callback.
func ship(ctx context.Context, cl *kgo.Client, ev studio.Event) {
	cl.Produce(ctx, &kgo.Record{Key: ev.Key, Value: ev.Value}, func(r *kgo.Record, err error) {
		if err != nil {
			failed.Add(1)
			log.Printf("produce failed: %v", err)
		}
	})
}
