// Reference solution for L3 (The Dashboard Lies). Learners see this only
// after passing, to compare approaches; there is more than one correct answer.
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
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/pkg/studio"
)

const appliedSchema = `CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)`

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:30093", "bootstrap brokers")
		topic    = flag.String("topic", "game.events", "topic to consume")
		group    = flag.String("group", "dashboard", "consumer group")
		dbURL    = flag.String("db", studio.DSN, "PostgreSQL connection string")
		instance = flag.Int("instance", 0, "which copy of the program this is (0, 1, 2, ...)")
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
	if _, err := db.Exec(ctx, appliedSchema); err != nil {
		log.Fatal(err)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Commit only what has been applied (see the end of the poll loop).
		kgo.DisableAutoCommit(),
		// Partitions cannot move to another member while a poll is still being
		// processed here; we allow rebalancing again after committing.
		kgo.BlockRebalanceOnPoll(),
		// Static membership: a restarted pod with the same ID gets its
		// partitions back without a rebalance...
		kgo.InstanceID(fmt.Sprintf("%s-%d", *group, *instance)),
		// ...and a member that never comes back is noticed within 10 s
		// instead of the default 45 s.
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	log.Printf("instance %d joined group %s", *instance, *group)

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return // nothing in flight: everything processed has been committed
		}
		fetches.EachError(func(t string, p int32, err error) {
			log.Printf("fetch %s/%d: %v", t, p, err)
		})

		// Partitions in parallel, records within a partition in order.
		var wg sync.WaitGroup
		var failed error
		var mu sync.Mutex
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, r := range p.Records {
					if err := handle(ctx, db, r); err != nil {
						mu.Lock()
						failed = errors.Join(failed, err)
						mu.Unlock()
						return
					}
				}
			}()
		})
		wg.Wait()

		if failed != nil {
			// Do not commit past a record that was not applied. Exiting makes
			// the group hand these partitions to a member that will retry.
			log.Fatalf("apply failed, not committing: %v", failed)
		}
		// Commit even if SIGTERM arrived while we were processing: the work is
		// done, and committing it saves the next owner from redoing it.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := cl.CommitUncommittedOffsets(cctx); err != nil {
			log.Printf("commit: %v", err)
		}
		cancel()
		cl.AllowRebalance()
	}
}

func handle(ctx context.Context, db *pgxpool.Pool, r *kgo.Record) error {
	ev, err := studio.Decode(r.Value)
	if err != nil {
		log.Printf("skipping undecodable record at %d/%d", r.Partition, r.Offset)
		return nil
	}
	studio.FraudCheck(ev)
	if ev.Type != studio.Purchase && ev.Type != studio.MatchEnd {
		return nil
	}
	// A SIGTERM must not abort an event halfway: finish it, then stop.
	ctx = context.WithoutCancel(ctx)
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO applied_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, ev.EventID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil // already applied: a duplicate from upstream or a replay after a crash
		}
		return apply(ctx, tx, ev)
	})
}

func apply(ctx context.Context, tx pgx.Tx, ev studio.GameEvent) error {
	switch ev.Type {
	case studio.Purchase:
		_, err := tx.Exec(ctx, `
			INSERT INTO player_stats (player_id, purchases, spent) VALUES ($1, 1, $2)
			ON CONFLICT (player_id) DO UPDATE
			SET purchases = player_stats.purchases + 1, spent = player_stats.spent + $2`,
			ev.PlayerID, ev.Amount)
		return err
	case studio.MatchEnd:
		win := 0
		if ev.Result == "win" {
			win = 1
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO player_stats (player_id, matches, wins) VALUES ($1, 1, $2)
			ON CONFLICT (player_id) DO UPDATE
			SET matches = player_stats.matches + 1, wins = player_stats.wins + $2`,
			ev.PlayerID, win)
		return err
	}
	return nil
}
