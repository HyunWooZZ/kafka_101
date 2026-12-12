// Reference solution for L5 (Exactly Once). Learners see this only after
// passing, to compare approaches; there is more than one correct answer.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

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

	// A GroupTransactSession ties the consumer group to a transactional
	// producer: End commits the output records and the input offsets in one
	// transaction, and aborts if the group rebalanced in the meantime.
	sess, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DefaultProduceTopic(*output),
		// Unique per instance and stable across its restarts. Since KIP-447,
		// zombies are fenced through the group generation, so one ID per
		// instance is enough.
		kgo.TransactionalID(fmt.Sprintf("%s-%d", *group, *instance)),
		// Read only committed input, and wait for pending offset commits of
		// the previous owner before fetching (stable offsets, KIP-447).
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.RequireStableFetchOffsets(),
		// A frozen member loses its partitions within 10 s, inside the SLA.
		kgo.SessionTimeout(10*time.Second),
		// Static membership (as in L3): a crashed instance that restarts
		// takes its old place in the group, without waiting for its old
		// session to expire and without a full rebalance.
		kgo.InstanceID(fmt.Sprintf("%s-%d", *group, *instance)),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer sess.Close()
	// Register the transactional ID now, like Java's initTransactions(). If a
	// previous run of this instance crashed mid-transaction, this aborts its
	// open transaction at once. Otherwise that transaction would block the
	// partitions' offsets (stable offsets) until it timed out.
	if _, _, err := sess.Client().ProducerID(ctx); err != nil {
		log.Fatalf("init transactions: %v", err)
	}
	log.Printf("instance %d joined group %s", *instance, *group)

	// Once a batch has started, finish it even if SIGTERM arrives: canceling
	// a transaction midway leaves the client unusable.
	work := context.WithoutCancel(ctx)
	for {
		fetches := sess.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(t string, p int32, err error) {
			log.Printf("fetch %s/%d: %v", t, p, err)
		})

		if err := sess.Begin(); err != nil {
			log.Fatalf("begin: %v", err)
		}
		var failed atomic.Bool
		fetches.EachRecord(func(r *kgo.Record) {
			ev, err := studio.Decode(r.Value)
			if err != nil || ev.Type != studio.Purchase {
				return
			}
			sess.Produce(work, &kgo.Record{Key: r.Key, Value: r.Value}, func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Store(true)
					log.Printf("produce: %v", err)
				}
			})
		})

		// Commit only if every output record made it; otherwise abort, and
		// the input is read again from the last committed offsets.
		end := kgo.TryCommit
		if failed.Load() {
			end = kgo.TryAbort
		}
		ectx, cancel := context.WithTimeout(work, 30*time.Second)
		committed, err := sess.End(ectx, end)
		cancel()
		if err != nil {
			log.Fatalf("end transaction: %v", err)
		}
		if !committed && len(fetches.Records()) > 0 {
			// A rebalance happened mid-transaction (for example, we were the
			// frozen zombie): our outputs were aborted and the new owner of
			// these partitions reads them again.
			log.Printf("transaction aborted; its input will be processed again")
		}
	}
}
