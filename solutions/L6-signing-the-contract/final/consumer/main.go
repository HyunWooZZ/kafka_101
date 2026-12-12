// Reference solution for L6-3 (The contract changes mid-match). Learners see
// this only after passing, to compare approaches; there is more than one
// correct answer.
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
	Platform  string    `avro:"platform"`
}

const appliedSchema = `CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)`

const (
	applyPurchase = `
		WITH new AS (INSERT INTO applied_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING event_id)
		INSERT INTO player_stats (player_id, purchases, spent) SELECT $2, 1, $3 FROM new
		ON CONFLICT (player_id) DO UPDATE
		SET purchases = player_stats.purchases + 1, spent = player_stats.spent + EXCLUDED.spent`
	applyMatchEnd = `
		WITH new AS (INSERT INTO applied_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING event_id)
		INSERT INTO player_stats (player_id, matches, wins) SELECT $2, 1, $3 FROM new
		ON CONFLICT (player_id) DO UPDATE
		SET matches = player_stats.matches + 1, wins = player_stats.wins + EXCLUDED.wins`
	// A player's events are in one partition, in order, so the last write
	// wins correctly. Replays after a crash replay them in the same order.
	applyPlatform = `
		INSERT INTO player_platform (player_id, platform) VALUES ($1, $2)
		ON CONFLICT (player_id) DO UPDATE SET platform = EXCLUDED.platform`
)

// decoder reads the Confluent wire format into schema v2's shape.
type decoder struct {
	reg    *sr.Client
	reader avro.Schema

	mu sync.Mutex
	// resolved maps a writer schema ID to that schema resolved against our
	// reader schema. An ID always means the same schema, so this never goes
	// stale and never needs the registry again.
	resolved map[int]avro.Schema
}

// errPoison marks a record no retry can fix.
var errPoison = errors.New("unreadable record")

func (d *decoder) decode(ctx context.Context, value []byte) (gameEvent, error) {
	if len(value) < 5 || value[0] != 0 {
		return gameEvent{}, fmt.Errorf("%w: no magic byte", errPoison)
	}
	s, err := d.schema(ctx, int(binary.BigEndian.Uint32(value[1:5])))
	if err != nil {
		return gameEvent{}, err
	}
	var ev gameEvent
	if err := avro.Unmarshal(s, value[5:], &ev); err != nil {
		return gameEvent{}, fmt.Errorf("%w: %v", errPoison, err)
	}
	return ev, nil
}

// schema returns the resolved schema for id. While the registry is down it
// keeps retrying: skipping the record would lose it, and exiting would only
// hand the partition to an instance with the same problem.
func (d *decoder) schema(ctx context.Context, id int) (avro.Schema, error) {
	d.mu.Lock()
	s, ok := d.resolved[id]
	d.mu.Unlock()
	if ok {
		return s, nil
	}
	backoff := 100 * time.Millisecond
	for {
		ss, err := d.reg.SchemaByID(ctx, id)
		var re *sr.ResponseError
		switch {
		case err == nil:
			// Every schema version is named studio.GameEvent; a fresh cache
			// keeps one from shadowing another.
			writer, err := avro.ParseWithCache(ss.Schema, "", &avro.SchemaCache{})
			if err != nil {
				return nil, fmt.Errorf("%w: schema %d: %v", errPoison, id, err)
			}
			s, err := avro.NewSchemaCompatibility().Resolve(d.reader, writer)
			if err != nil {
				return nil, fmt.Errorf("%w: schema %d cannot be read as v2: %v", errPoison, id, err)
			}
			d.mu.Lock()
			d.resolved[id] = s
			d.mu.Unlock()
			return s, nil
		case errors.As(err, &re) && re.StatusCode == http.StatusNotFound:
			return nil, fmt.Errorf("%w: schema %d does not exist", errPoison, id)
		case ctx.Err() != nil:
			return nil, ctx.Err()
		}
		log.Printf("schema %d: %v; retrying in %s", id, err, backoff)
		time.Sleep(backoff)
		backoff = min(2*backoff, 2*time.Second)
	}
}

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:30093", "bootstrap brokers")
		topic    = flag.String("topic", "game.events", "topic to consume")
		group    = flag.String("group", "live-ops", "consumer group")
		dbURL    = flag.String("db", studio.DSN, "PostgreSQL connection string")
		instance = flag.Int("instance", 0, "which copy of the program this is (0, 1, 2, ...)")
		registry = flag.String("registry", studio.RegistryURL, "Schema Registry URL")
	)
	flag.Parse()
	log.SetFlags(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := studio.OpenDB(ctx, *dbURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err := studio.EnsureSchema(ctx, db, appliedSchema); err != nil {
		log.Fatal(err)
	}

	text, err := studio.GameEventSchema(2)
	if err != nil {
		log.Fatal(err)
	}
	reader, err := avro.ParseWithCache(text, "", &avro.SchemaCache{})
	if err != nil {
		log.Fatal(err)
	}
	reg, err := sr.NewClient(sr.URLs(*registry))
	if err != nil {
		log.Fatal(err)
	}
	dec := &decoder{reg: reg, reader: reader, resolved: map[int]avro.Schema{}}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.InstanceID(fmt.Sprintf("%s-%d", *group, *instance)),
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
		var failed error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			failed = errors.Join(failed, apply(ctx, db, dec, p.Records))
		})
		if failed != nil {
			log.Fatalf("apply failed, not committing: %v", failed)
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := cl.CommitUncommittedOffsets(cctx); err != nil {
			log.Printf("commit: %v", err)
		}
		cancel()
	}
}

func apply(ctx context.Context, db *pgxpool.Pool, dec *decoder, records []*kgo.Record) error {
	batch := &pgx.Batch{}
	for _, r := range records {
		ev, err := dec.decode(ctx, r.Value)
		if err != nil {
			// Not expected in this quest; L8 sends such records to a
			// dead-letter topic instead of stopping.
			return fmt.Errorf("record %d/%d: %w", r.Partition, r.Offset, err)
		}
		studio.FraudCheck(studio.GameEvent{EventID: ev.EventID})
		switch ev.EventType {
		case string(studio.Purchase):
			batch.Queue(applyPurchase, ev.EventID, ev.PlayerID, ev.Amount)
		case string(studio.MatchEnd):
			win := 0
			if ev.Result != nil && *ev.Result == "win" {
				win = 1
			}
			batch.Queue(applyMatchEnd, ev.EventID, ev.PlayerID, win)
		}
		batch.Queue(applyPlatform, ev.PlayerID, ev.Platform)
	}
	if batch.Len() == 0 {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, batch).Close()
	})
}
