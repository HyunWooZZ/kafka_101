// consumer keeps the live-ops dashboard's player_stats up to date from
// game.events (Avro, schema v2).
//
// This is your L6 consumer (the decoder is in decode.go). It applies each
// event once and commits only what it applied. What it cannot do yet is
// survive a bad record: any error stops the instance.
//
// quest passes -dlq (the dead-letter topic) and creates game.events.retry
// for you. `quest check L8-2` runs 3 instances; `quest check L8-3` runs 12,
// once with -group-protocol classic and once with -group-protocol share.
//
// Rules: keep the flag names; call studio.CheckFraud for every event.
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
)

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:30093", "bootstrap brokers")
		topic    = flag.String("topic", "game.events", "topic to consume")
		group    = flag.String("group", "live-ops", "consumer group (or share group)")
		dbURL    = flag.String("db", studio.DSN, "PostgreSQL connection string")
		instance = flag.Int("instance", 0, "which copy of the program this is (0, 1, 2, ...)")
		registry = flag.String("registry", studio.RegistryURL, "Schema Registry URL")
		dlq      = flag.String("dlq", "game.events.dlq", "dead-letter topic")
		protocol = flag.String("group-protocol", "classic", "classic, consumer (KIP-848), or share (KIP-932)")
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
	dec, err := newDecoder(*registry, text)
	if err != nil {
		log.Fatal(err)
	}
	// TODO(L8-2): Somewhere for bad records to go: -dlq. Somewhere for
	// records to wait for another try: game.events.retry, read by whom?
	_ = dlq

	brokerList := strings.Split(*brokers, ",")
	if *protocol == "share" {
		// TODO(L8-3): Consume as a share group instead. Questions: what
		// replaces committing offsets? What do you tell the broker about a
		// poison record, and about one that failed only for now?
		log.Fatalf("share groups are not implemented yet (TODO(L8-3))")
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(brokerList...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.InstanceID(fmt.Sprintf("%s-%d", *group, *instance)),
	}
	if *protocol == "consumer" {
		opts = append(opts, kgo.ServerSideBalancer())
	}
	cl, err := kgo.NewClient(opts...)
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

// apply applies one partition's batch in one transaction.
func apply(ctx context.Context, db *pgxpool.Pool, dec *decoder, records []*kgo.Record) error {
	batch := &pgx.Batch{}
	for _, r := range records {
		ev, err := dec.decode(ctx, r.Value)
		if err != nil {
			// TODO(L8-2): Not every error is the end of the world. Which ones
			// are, and what should happen to this record instead?
			return fmt.Errorf("record %d/%d: %w", r.Partition, r.Offset, err)
		}
		// TODO(L8-2): Some values are impossible (a purchase with a negative
		// amount). Should they count?
		err = studio.CheckFraud(studio.GameEvent{EventID: ev.EventID, EventTime: ev.EventTime, Amount: ev.Amount})
		if err != nil {
			// TODO(L8-2): errors.Is(err, studio.ErrTryAgain) will pass. How
			// do you try again later without making the whole partition wait?
			return fmt.Errorf("record %d/%d: %w", r.Partition, r.Offset, err)
		}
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
	}
	if batch.Len() == 0 {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, batch).Close()
	})
}
