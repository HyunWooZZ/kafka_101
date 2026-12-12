// Reference solution for L2 (Event Night). Learners see this only after
// passing, to compare approaches; there is more than one correct answer.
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

	// acks=all and idempotence are franz-go's defaults, so the fix is mostly
	// removing the previous owner's overrides:
	//   - acks=all: a record is acknowledged only once every in-sync replica has
	//     it, so losing the leader does not lose acknowledged records
	//     (together with min.insync.replicas=2 on the topic).
	//   - idempotence: retries after a lost response are deduplicated by the
	//     broker using the producer ID and sequence numbers.
	//   - no short delivery timeout: records keep retrying through leader
	//     election instead of silently giving up after 2 s.
	// Batching stays: linger only trades a little latency for throughput, and
	// 500 ms is well inside the latency SLO.
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.ProducerLinger(500*time.Millisecond),
	)
	if err != nil {
		log.Fatal(err)
	}

	var failed atomic.Int64
	for ev := range server.Events() {
		cl.Produce(ctx, &kgo.Record{Key: ev.Key, Value: ev.Value}, func(r *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
				log.Printf("produce failed: %v", err)
			}
		})
	}

	// Produce only queues records. Flush waits until every buffered record has
	// been acknowledged or has failed; Close alone would drop what is left.
	if err := cl.Flush(ctx); err != nil {
		log.Fatalf("flush: %v", err)
	}
	cl.Close()

	// A non-zero exit is how a scheduler learns that this run lost data.
	if n := failed.Load(); n > 0 {
		log.Fatalf("%d records failed to reach Kafka", n)
	}
}
