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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/pkg/studio"
)

const appliedSchema = `CREATE TABLE IF NOT EXISTS applied_events (event_id text PRIMARY KEY)`

// Each statement records the event as applied and adds its effect, in one
// step: if the event_id is already there, the CTE inserts nothing and so does
// the outer INSERT. Running it twice for the same event changes nothing.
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
	// The status follows the player's latest event, whatever order events
	// arrive in: an update happens only for an event newer than the stored
	// one. That also makes it idempotent, so it needs no applied_events row.
	applyStatus = `
		INSERT INTO player_status (player_id, status, last_event_id, last_event_time) VALUES ($1, $2, $3, $4)
		ON CONFLICT (player_id) DO UPDATE
		SET status = EXCLUDED.status, last_event_id = EXCLUDED.last_event_id, last_event_time = EXCLUDED.last_event_time
		WHERE (player_status.last_event_time, player_status.last_event_id) < (EXCLUDED.last_event_time, EXCLUDED.last_event_id)`
)

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:30093", "bootstrap brokers")
		topic    = flag.String("topic", "game.events", "topic to consume")
		group    = flag.String("group", "dashboard", "consumer group")
		dbURL    = flag.String("db", studio.DSN, "PostgreSQL connection string")
		instance = flag.Int("instance", 0, "which copy of the program this is (0, 1, 2, ...)")
		protocol = flag.String("group-protocol", "classic", "consumer group protocol: classic or consumer (KIP-848)")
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

	opts := []kgo.Opt{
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
		// Notice new partitions within 5 s (the default is 5 minutes).
		kgo.MetadataMaxAge(5 * time.Second),
	}
	if *protocol == "consumer" {
		// KIP-848: the broker's group coordinator assigns partitions. It sees
		// new partitions itself, and the session timeout is set on the broker.
		opts = append(opts, kgo.ServerSideBalancer())
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	// With BlockRebalanceOnPoll, Close waits for AllowRebalance; deferred
	// calls run last-in first-out, so this runs before Close.
	defer cl.AllowRebalance()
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
		var mu sync.Mutex
		var failed error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := handlePartition(ctx, db, p.Records); err != nil {
					mu.Lock()
					failed = errors.Join(failed, err)
					mu.Unlock()
				}
			}()
		})
		wg.Wait()

		if failed != nil {
			// Do not commit past records that were not applied. Exiting hands
			// these partitions to a member that will retry them.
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

// handlePartition checks every record of one partition's batch in order and
// applies them all in one transaction, sent to PostgreSQL in one round trip.
func handlePartition(ctx context.Context, db *pgxpool.Pool, records []*kgo.Record) error {
	type stmt struct {
		sql  string
		args []any
	}
	var stmts []stmt
	queue := func(sql string, args ...any) { stmts = append(stmts, stmt{sql, args}) }
	for _, r := range records {
		ev, err := studio.Decode(r.Value)
		if err != nil {
			log.Printf("skipping undecodable record at %d/%d", r.Partition, r.Offset)
			continue
		}
		studio.FraudCheck(ev)
		queue(applyStatus, ev.PlayerID, studio.StatusAfter(ev.Type), ev.EventID, ev.EventTime)
		switch ev.Type {
		case studio.Purchase:
			queue(applyPurchase, ev.EventID, ev.PlayerID, ev.Amount)
		case studio.MatchEnd:
			win := 0
			if ev.Result == "win" {
				win = 1
			}
			queue(applyMatchEnd, ev.EventID, ev.PlayerID, win)
		}
	}
	if len(stmts) == 0 {
		return nil
	}
	// A SIGTERM must not abort a batch halfway: finish it, then stop.
	ctx = context.WithoutCancel(ctx)
	// Once a topic grows, a moved player's events sit in two partitions, and
	// two partitions' transactions can lock the same rows in opposite orders.
	// PostgreSQL then aborts one of them as a deadlock; it is safe to retry.
	for attempt := 1; ; attempt++ {
		// A batch cannot be sent twice, so every attempt builds a new one.
		batch := &pgx.Batch{}
		for _, st := range stmts {
			batch.Queue(st.sql, st.args...)
		}
		err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			return tx.SendBatch(ctx, batch).Close()
		})
		var pgErr *pgconn.PgError
		if err == nil || attempt == 5 || !errors.As(err, &pgErr) || pgErr.Code != "40P01" {
			return err
		}
		time.Sleep(time.Duration(attempt) * 50 * time.Millisecond)
	}
}
