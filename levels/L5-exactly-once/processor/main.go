// processor reads game.events and writes every purchase to game.purchases,
// which the finance pipeline sums into revenue.
//
// It works, most of the time. But after every deploy or crash, finance finds
// purchases counted twice in game.purchases, and the revenue report is too
// high. The previous owner's note:
//
//	"Restarts cause a few dupes. Finance can dedupe downstream."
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

	// One client both consumes and produces.
	// Transactions in franz-go: https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#GroupTransactSession
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DefaultProduceTopic(*output),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	log.Printf("instance %d joined group %s", *instance, *group)

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(t string, p int32, err error) {
			log.Printf("fetch %s/%d: %v", t, p, err)
		})
		fetches.EachRecord(func(r *kgo.Record) {
			ev, err := studio.Decode(r.Value)
			if err != nil || ev.Type != studio.Purchase {
				return
			}
			cl.Produce(ctx, &kgo.Record{Key: r.Key, Value: r.Value}, func(_ *kgo.Record, err error) {
				if err != nil {
					log.Printf("produce: %v", err)
				}
			})
		})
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
}
