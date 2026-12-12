// Reference solution for L7-3 (We need v3 anyway). Learners see this only
// after passing, to compare approaches; there is more than one correct
// answer.
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"kafka101/pkg/studio"
)

// v2Event is what we read; v3Event is what we write.
type v2Event struct {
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
	Platform  string    `avro:"platform"`
}

type price struct {
	AmountMicros int64  `avro:"amount_micros"`
	Currency     string `avro:"currency"`
}

type v3Event struct {
	EventID   string    `avro:"event_id"`
	EventType string    `avro:"event_type"`
	PlayerID  string    `avro:"player_id"`
	ServerID  string    `avro:"server_id"`
	SessionID string    `avro:"session_id"`
	EventTime time.Time `avro:"event_time"`
	MatchID   *string   `avro:"match_id"`
	Result    *string   `avro:"result"`
	ItemID    *string   `avro:"item_id"`
	Platform  string    `avro:"platform"`
	Price     *price    `avro:"price"`
}

// microsPerCent: amount is in cents, amount_micros in millionths of a dollar.
const microsPerCent = 10_000

type upcaster struct {
	reg    *sr.Client
	reader avro.Schema // v2

	mu       sync.Mutex
	resolved map[int]avro.Schema

	v3     avro.Schema
	header [5]byte
}

func newUpcaster(ctx context.Context, registry, outputSubject string) (*upcaster, error) {
	reg, err := sr.NewClient(sr.URLs(registry))
	if err != nil {
		return nil, err
	}
	u := &upcaster{reg: reg, resolved: map[int]avro.Schema{}}
	v2, err := studio.GameEventSchema(2)
	if err != nil {
		return nil, err
	}
	if u.reader, err = avro.ParseWithCache(v2, "", &avro.SchemaCache{}); err != nil {
		return nil, err
	}
	v3, err := studio.GameEventSchema(3)
	if err != nil {
		return nil, err
	}
	if u.v3, err = avro.ParseWithCache(v3, "", &avro.SchemaCache{}); err != nil {
		return nil, err
	}
	// v3 is a new contract, so it gets the new topic's subject. Under
	// game.events-value it would be refused (or, worse, accepted).
	ss, err := reg.CreateSchema(ctx, outputSubject, sr.Schema{Schema: v3, Type: sr.TypeAvro})
	if err != nil {
		return nil, fmt.Errorf("register v3 under %s: %w", outputSubject, err)
	}
	binary.BigEndian.PutUint32(u.header[1:], uint32(ss.ID))
	return u, nil
}

func (u *upcaster) schema(ctx context.Context, id int) (avro.Schema, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if s, ok := u.resolved[id]; ok {
		return s, nil
	}
	ss, err := u.reg.SchemaByID(ctx, id)
	if err != nil {
		return nil, err
	}
	writer, err := avro.ParseWithCache(ss.Schema, "", &avro.SchemaCache{})
	if err != nil {
		return nil, err
	}
	s, err := avro.NewSchemaCompatibility().Resolve(u.reader, writer)
	if err != nil {
		return nil, err
	}
	u.resolved[id] = s
	return s, nil
}

func (u *upcaster) upcast(ctx context.Context, value []byte) ([]byte, error) {
	if len(value) < 5 || value[0] != 0 {
		return nil, errors.New("not in the Confluent wire format")
	}
	s, err := u.schema(ctx, int(binary.BigEndian.Uint32(value[1:5])))
	if err != nil {
		return nil, err
	}
	var in v2Event
	if err := avro.Unmarshal(s, value[5:], &in); err != nil {
		return nil, err
	}
	out := v3Event{
		EventID: in.EventID, EventType: in.EventType, PlayerID: in.PlayerID, ServerID: in.ServerID,
		SessionID: in.SessionID, EventTime: in.EventTime, MatchID: in.MatchID, Result: in.Result,
		ItemID: in.ItemID, Platform: in.Platform,
	}
	if in.EventType == string(studio.Purchase) {
		out.Price = &price{AmountMicros: in.Amount * microsPerCent, Currency: "USD"}
	}
	body, err := avro.Marshal(u.v3, out)
	if err != nil {
		return nil, err
	}
	return append(u.header[:], body...), nil
}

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

	up, err := newUpcaster(ctx, *registry, *output+"-value")
	if err != nil {
		log.Fatal(err)
	}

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
			value, err := up.upcast(work, r.Value)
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
