// Wrong variant for CI: dead-letters poison, but retries transient failures
// in place, so a partition waits out every fraud-service outage.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"slices"
	"strconv"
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

const (
	retryTopic = "game.events.retry"
	// maxAttempts bounds the retry path: a record that is still failing
	// after this many tries goes to the DLQ instead of circling forever.
	maxAttempts = 8
)

// app holds what both the main path and the retry path need.
type app struct {
	db  *pgxpool.Pool
	dec *decoder
	out *kgo.Client // produces dead letters and retries
	dlq string
}

// outcome is what to do with one record.
type outcome int

const (
	apply   outcome = iota // its effects can be applied
	dead                   // permanent failure: dead-letter it
	later                  // transient failure: retry it later
)

// classify decodes a record and decides what happens to it. A non-nil
// error is one no record can get past (the context ended).
func (a *app) classify(ctx context.Context, r *kgo.Record) (gameEvent, outcome, string, error) {
	ev, err := a.dec.decode(ctx, r.Value)
	switch {
	case errors.Is(err, errPoison):
		return ev, dead, err.Error(), nil
	case err != nil:
		return ev, apply, "", err
	case ev.EventType == string(studio.Purchase) && ev.Amount < 0:
		return ev, dead, fmt.Sprintf("purchase with a negative amount (%d)", ev.Amount), nil
	}
	err = studio.CheckFraud(studio.GameEvent{EventID: ev.EventID, EventTime: ev.EventTime, Amount: ev.Amount})
	if errors.Is(err, studio.ErrTryAgain) {
		return ev, later, err.Error(), nil
	}
	return ev, apply, "", err
}

// deadLetter is the record as it arrived, plus why and where from.
func (a *app) deadLetter(r *kgo.Record, reason string) *kgo.Record {
	return &kgo.Record{
		Topic: a.dlq, Key: r.Key, Value: r.Value,
		Headers: append(sourceHeaders(r), kgo.RecordHeader{Key: "error", Value: []byte(reason)}),
	}
}

// retry parks the record in the retry topic until notBefore.
func retry(r *kgo.Record, attempt int, notBefore time.Time) *kgo.Record {
	return &kgo.Record{
		Topic: retryTopic, Key: r.Key, Value: r.Value,
		Headers: append(sourceHeaders(r),
			kgo.RecordHeader{Key: "attempt", Value: []byte(strconv.Itoa(attempt))},
			kgo.RecordHeader{Key: "not-before", Value: []byte(strconv.FormatInt(notBefore.UnixMilli(), 10))}),
	}
}

// sourceHeaders keeps where a record first came from, across retries.
func sourceHeaders(r *kgo.Record) []kgo.RecordHeader {
	for _, h := range r.Headers {
		if h.Key == "source" {
			return []kgo.RecordHeader{h}
		}
	}
	return []kgo.RecordHeader{{Key: "source", Value: fmt.Appendf(nil, "%s/%d/%d", r.Topic, r.Partition, r.Offset)}}
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// park produces records and waits until Kafka has every one of them. Only
// then may the input offsets be committed: otherwise a crash loses them.
func (a *app) park(ctx context.Context, rs []*kgo.Record) error {
	if len(rs) == 0 {
		return nil
	}
	return a.out.ProduceSync(context.WithoutCancel(ctx), rs...).FirstErr()
}

// applyEffects applies events in one transaction; each event counts once.
func (a *app) applyEffects(ctx context.Context, evs []gameEvent) error {
	batch := &pgx.Batch{}
	for _, ev := range evs {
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
	return pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, batch).Close()
	})
}

// handle processes one partition's batch from the main topic.
func (a *app) handle(ctx context.Context, records []*kgo.Record) error {
	var evs []gameEvent
	var parked []*kgo.Record
	for _, r := range records {
		ev, what, reason, err := a.classify(ctx, r)
		if err != nil {
			return err
		}
		switch what {
		case dead:
			parked = append(parked, a.deadLetter(r, reason))
		case later:
			// Wait it out right here: the whole partition waits too.
			for errors.Is(studio.CheckFraud(studio.GameEvent{EventID: ev.EventID, EventTime: ev.EventTime}), studio.ErrTryAgain) {
				time.Sleep(500 * time.Millisecond)
			}
			evs = append(evs, ev)
		default:
			evs = append(evs, ev)
		}
	}
	if err := a.park(ctx, parked); err != nil {
		return err
	}
	return a.applyEffects(ctx, evs)
}

// handleRetry processes one record from the retry topic, waiting until it
// is due. Retries are rare, so one at a time is fine.
func (a *app) handleRetry(ctx context.Context, r *kgo.Record) error {
	attempt, _ := strconv.Atoi(header(r, "attempt"))
	due, _ := strconv.ParseInt(header(r, "not-before"), 10, 64)
	select {
	case <-time.After(time.Until(time.UnixMilli(due))):
	case <-ctx.Done():
		return ctx.Err()
	}
	ev, what, reason, err := a.classify(ctx, r)
	switch {
	case err != nil:
		return err
	case what == dead || (what == later && attempt >= maxAttempts):
		return a.park(ctx, []*kgo.Record{a.deadLetter(r, fmt.Sprintf("%s (after %d attempts)", reason, attempt))})
	case what == later:
		// Back off: 2, 4, 8 s, then every 8 s.
		delay := min(time.Duration(1<<attempt)*time.Second, 8*time.Second)
		return a.park(ctx, []*kgo.Record{retry(r, attempt+1, time.Now().Add(delay))})
	}
	return a.applyEffects(ctx, []gameEvent{ev})
}

// consume runs a consumer group on topic, committing after each poll whose
// records were all handled.
func consume(ctx context.Context, opts []kgo.Opt, handle func(context.Context, []*kgo.Record) error) error {
	cl, err := kgo.NewClient(append(opts, kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
	if err != nil {
		return err
	}
	defer cl.Close()
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(t string, p int32, err error) {
			log.Printf("fetch %s/%d: %v", t, p, err)
		})
		var failed error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			failed = errors.Join(failed, handle(ctx, p.Records))
		})
		if failed != nil {
			if ctx.Err() != nil {
				return nil
			}
			return failed
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := cl.CommitUncommittedOffsets(cctx); err != nil {
			log.Printf("commit: %v", err)
		}
		cancel()
	}
}

// share consumes topic as a share group: records instead of partitions, each
// acknowledged on its own.
func (a *app) share(ctx context.Context, brokers []string, topic, group string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ShareGroup(group), kgo.ConsumeTopics(topic))
	if err != nil {
		return err
	}
	defer cl.Close()
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(t string, p int32, err error) {
			log.Printf("fetch %s/%d: %v", t, p, err)
		})
		var evs []gameEvent
		var good, bad, again []*kgo.Record
		var parked []*kgo.Record
		var failed error
		fetches.EachRecord(func(r *kgo.Record) {
			if failed != nil {
				again = append(again, r)
				return
			}
			ev, what, reason, err := a.classify(ctx, r)
			switch {
			case err != nil:
				failed = err
				again = append(again, r)
			case what == dead:
				// Kafka 4.4 can dead-letter rejected records itself (KIP-1191).
				parked = append(parked, a.deadLetter(r, reason))
				bad = append(bad, r)
			case what == later:
				again = append(again, r)
			default:
				evs = append(evs, ev)
				good = append(good, r)
			}
		})
		if err := a.park(ctx, parked); err != nil {
			failed = errors.Join(failed, err)
		}
		if err := a.applyEffects(ctx, evs); err != nil {
			failed = errors.Join(failed, err)
		}
		if failed != nil {
			// Nothing is lost: every record we hold goes back to the broker.
			for _, r := range fetches.Records() {
				r.Ack(kgo.AckRelease)
			}
			if ctx.Err() != nil {
				return nil
			}
			return failed
		}
		for _, r := range good {
			r.Ack(kgo.AckAccept)
		}
		for _, r := range bad {
			r.Ack(kgo.AckReject)
		}
		for _, r := range again {
			// Redelivered later, to any member; after the delivery-count
			// limit the broker gives up on it.
			r.Ack(kgo.AckRelease)
		}
	}
}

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
	brokerList := strings.Split(*brokers, ",")
	out, err := kgo.NewClient(kgo.SeedBrokers(brokerList...))
	if err != nil {
		log.Fatal(err)
	}
	defer out.Close()
	a := &app{db: db, dec: dec, out: out, dlq: *dlq}

	if *protocol == "share" {
		log.Printf("instance %d joined share group %s", *instance, *group)
		if err := a.share(ctx, brokerList, *topic, *group); err != nil {
			log.Fatal(err)
		}
		return
	}

	base := []kgo.Opt{kgo.SeedBrokers(brokerList...)}
	if *protocol == "consumer" {
		base = append(base, kgo.ServerSideBalancer())
	}
	// The retry path is its own consumer group, so waiting for a retry's due
	// time never holds up the main topic.
	retryOpts := append(slices.Clone(base), kgo.ConsumerGroup(*group+"-retry"), kgo.ConsumeTopics(retryTopic),
		kgo.InstanceID(fmt.Sprintf("%s-retry-%d", *group, *instance)))
	errs := make(chan error, 2)
	go func() {
		errs <- consume(ctx, retryOpts, func(ctx context.Context, rs []*kgo.Record) error {
			for _, r := range rs {
				if err := a.handleRetry(ctx, r); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	mainOpts := append(slices.Clone(base), kgo.ConsumerGroup(*group), kgo.ConsumeTopics(*topic),
		kgo.InstanceID(fmt.Sprintf("%s-%d", *group, *instance)))
	log.Printf("instance %d joined group %s", *instance, *group)
	go func() { errs <- consume(ctx, mainOpts, a.handle) }()
	if err := <-errs; err != nil {
		log.Fatal(err)
	}
	stop()
	<-errs
}
