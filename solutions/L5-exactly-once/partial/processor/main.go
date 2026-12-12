// Partial solution for L5, used by CI: an idempotent producer and offsets
// committed after the outputs are flushed. That is at-least-once: a crash
// between the flush and the commit writes purchases twice, so it must fail
// both L5-2 and the L5-3 boss fight.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/pkg/studio"
)

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:30093", "bootstrap brokers")
		topic    = flag.String("topic", "game.events", "topic to read")
		output   = flag.String("output", "game.purchases", "topic to write purchases to")
		group    = flag.String("group", "purchases", "consumer group")
		instance = flag.Int("instance", 0, "which copy of the program this is (0, 1, 2, ...)")
	)
	flag.Parse()
	log.SetFlags(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DefaultProduceTopic(*output),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	log.Printf("instance %d joined group %s", *instance, *group)

	work := context.WithoutCancel(ctx)
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachRecord(func(r *kgo.Record) {
			ev, err := studio.Decode(r.Value)
			if err != nil || ev.Type != studio.Purchase {
				return
			}
			cl.Produce(work, &kgo.Record{Key: r.Key, Value: r.Value}, nil)
		})
		if err := cl.Flush(work); err != nil {
			log.Fatalf("flush: %v", err)
		}
		if err := cl.CommitUncommittedOffsets(work); err != nil {
			log.Printf("commit: %v", err)
		}
	}
}
