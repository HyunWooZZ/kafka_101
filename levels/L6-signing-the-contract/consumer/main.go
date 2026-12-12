// consumer keeps the live-ops dashboard's tables up to date from game.events.
//
// This is a simpler cousin of your L3 consumer: each event is applied once
// (applied_events), and offsets are committed only after the batch is
// applied. What changed is the input: game.events is Avro now (L6-2), and
// the game servers are about to move from schema v1 to v2, which adds the
// player's platform.
//
// Tables (quest creates them for every run):
//
//	player_stats    (player_id PK, purchases, spent, matches, wins)
//	player_platform (player_id PK, platform)  -- "unknown" until a v2 event says otherwise
//
// `quest check L6-3` runs 3 instances of this program and grades the tables.
//
// Rules: keep the flag names; keep studio.FraudCheck for every event.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/pkg/studio"
)

// gameEvent is a game event as schema v2 describes it (see
// studio.GameEventSchema(2)). Avro unions such as ["null", "string"] map to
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
	Platform  string    `avro:"platform"`
}

const appliedSchema = `CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)`

// Each statement records the event as applied and adds its effect in one
// step, so applying the same event twice changes nothing (see L3).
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
)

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

	// TODO(L6-3): Set up whatever decode needs: a registry client, your
	// reader schema, and somewhere to keep what you learn about schema IDs.
	_ = registry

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
			failed = errors.Join(failed, apply(ctx, db, p.Records))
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

// decode turns a record value into an event.
func decode(ctx context.Context, value []byte) (gameEvent, error) {
	// TODO(L6-3): The values are Avro in the Confluent wire format now.
	// Questions: which schema was the record written with, and how do you
	// get it? You want the event in schema v2's shape even when it was
	// written with v1: which mechanism fills in what the writer did not
	// have? What should happen while the registry is down?
	ev, err := studio.Decode(value)
	if err != nil {
		return gameEvent{}, err
	}
	return gameEvent{EventID: ev.EventID, EventType: string(ev.Type), PlayerID: ev.PlayerID, Amount: ev.Amount}, nil
}

// apply applies one partition's batch in one transaction.
func apply(ctx context.Context, db *pgxpool.Pool, records []*kgo.Record) error {
	batch := &pgx.Batch{}
	skipped := 0
	for _, r := range records {
		ev, err := decode(ctx, r.Value)
		if err != nil {
			if skipped == 0 {
				log.Printf("skipping undecodable record at %d/%d: %v", r.Partition, r.Offset, err)
			}
			skipped++
			continue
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
		// TODO(L6-3): Keep player_platform up to date. Question: what should
		// a v1 event (written before platform existed) store?
	}
	if skipped > 1 {
		log.Printf("skipped %d undecodable records in partition %d", skipped, records[0].Partition)
	}
	if batch.Len() == 0 {
		return nil
	}
	// A SIGTERM must not abort a batch halfway: finish it, then stop.
	ctx = context.WithoutCancel(ctx)
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, batch).Close()
	})
}
