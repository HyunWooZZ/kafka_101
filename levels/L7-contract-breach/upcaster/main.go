// upcaster moves game.events (schema v2) into game.events.v3 (schema v3),
// so readers can switch to v3 at their own pace while game servers keep
// writing v2.
//
// The transactional loop is your L5 processor: each batch's output records
// and input offsets commit together. What it does not do yet is the actual
// upcast: it copies the v2 records as they are.
//
// `quest check L7-3` runs 2 instances and crashes one of them.
//
// Rules: keep the flag names.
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
		topic    = flag.String("topic", "game.events", "topic to read (schema v2)")
		output   = flag.String("output", "game.events.v3", "topic to write (schema v3)")
		group    = flag.String("group", "upcaster", "consumer group")
		instance = flag.Int("instance", 0, "which copy of the program this is (0, 1, 2, ...)")
		registry = flag.String("registry", studio.RegistryURL, "Schema Registry URL")
	)
	flag.Parse()
	log.SetFlags(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// TODO(L7-3): Get ready to upcast: read v2 records (as in L6) and write
	// v3 ones (studio.GameEventSchema(3)). Questions: under which subject
	// does v3 belong? Why not under game.events-value?
	_ = registry

	sess, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DefaultProduceTopic(*output),
		kgo.TransactionalID(fmt.Sprintf("%s-%d", *group, *instance)),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.RequireStableFetchOffsets(),
		kgo.SessionTimeout(10*time.Second),
		kgo.InstanceID(fmt.Sprintf("%s-%d", *group, *instance)),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer sess.Close()
	if _, _, err := sess.Client().ProducerID(ctx); err != nil {
		log.Fatalf("init transactions: %v", err)
	}
	log.Printf("instance %d joined group %s", *instance, *group)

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
			value, err := upcast(ctx, r.Value)
			if err != nil {
				failed.Store(true)
				log.Printf("upcast %d/%d: %v", r.Partition, r.Offset, err)
				return
			}
			sess.Produce(work, &kgo.Record{Key: r.Key, Value: value}, func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Store(true)
					log.Printf("produce: %v", err)
				}
			})
		})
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
		if failed.Load() {
			log.Fatalf("aborted a batch that could not be upcast")
		}
		if !committed && len(fetches.Records()) > 0 {
			log.Printf("transaction aborted; its input will be processed again")
		}
	}
}

// upcast turns a v2 record value into a v3 one.
func upcast(ctx context.Context, v2 []byte) ([]byte, error) {
	// TODO(L7-3): Decode v2, build v3, encode v3 in the Confluent wire format.
	// Questions: amount is in cents; what is amount_micros? Which events get
	// a price, and what do the others get?
	return v2, nil
}
