// consumer keeps the live-ops dashboard up to date: it reads game.events,
// adds each purchase and finished match to the player_stats table, and keeps
// each player's current status (offline, lobby, in_match) in player_status.
//
// Same previous owner as the shipper in L2. The live-ops team says the
// dashboard is wrong: some players show purchases they made once counted
// twice, and during busy hours the numbers fall minutes behind. The note in
// the repository reads:
//
//	"One consumer per pod, autocommit on. Works on my machine."
//
// quest runs several copies of this program at once (like the pods of a
// Deployment), each with a different -instance number, all in the same group.
// You do not need to run it yourself: `quest check L3-2` does.
//
// Rules: keep studio.FraudCheck for every event, keep the player_stats and
// player_status columns as they are, and do not change the flag names. If you need tables
// of your own, create them at startup with studio.EnsureSchema.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/pkg/studio"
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
	log.SetPrefix("")
	log.SetFlags(0)

	// quest sends SIGTERM when the run is over, the way Kubernetes does
	// before it removes a pod.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := studio.OpenDB(ctx, *dbURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// franz-go consumer group options: https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#GroupOpt
	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}
	// TODO(L3-4): Operations may add partitions to the topic while this
	// program runs. Question: how does a client find out that a topic has
	// new partitions, and how long can that take by default?

	// TODO(L3-5): quest passes -group-protocol consumer to try the new
	// consumer group protocol (KIP-848). It is parsed but not used yet.
	_ = *protocol
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	log.Printf("instance %d joined group %s", *instance, *group)

	// TODO(L3-2): This loop handles one record at a time, and every record
	// costs about a millisecond in FraudCheck. How many records per second
	// can one instance handle? How fast do the game servers send them?
	// Question: what is the unit of parallelism in Kafka, and what order
	// must you keep?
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
			if err != nil {
				log.Printf("skipping undecodable record at %d/%d", r.Partition, r.Offset)
				return
			}
			studio.FraudCheck(ev)
			if err := apply(ctx, db, ev); err != nil {
				log.Printf("apply %s: %v", ev.EventID, err)
			}
		})
		// TODO(L3-3): Offsets are committed in the background every few
		// seconds (autocommit). Question: if this instance is killed right
		// now, which records will the next owner of its partitions read
		// again, and which will it never read?
	}
}

// apply adds one event's effect to player_stats and player_status.
//
// TODO(L3-2): The game servers deliver at least once: the same event_id can
// arrive twice. Question: what makes applying an event idempotent, and what
// must happen atomically with the update?
func apply(ctx context.Context, db *pgxpool.Pool, ev studio.GameEvent) error {
	// TODO(L3-4): The last write wins here, whatever order events arrive in.
	// Question: can an older event of a player be applied after a newer one?
	// Within one partition no, but what if the player's events are spread
	// over two partitions?
	if _, err := db.Exec(ctx, `
		INSERT INTO player_status (player_id, status, last_event_id, last_event_time)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (player_id) DO UPDATE
		SET status = EXCLUDED.status, last_event_id = EXCLUDED.last_event_id,
		    last_event_time = EXCLUDED.last_event_time`,
		ev.PlayerID, studio.StatusAfter(ev.Type), ev.EventID, ev.EventTime); err != nil {
		return err
	}
	switch ev.Type {
	case studio.Purchase:
		_, err := db.Exec(ctx, `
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
		_, err := db.Exec(ctx, `
			INSERT INTO player_stats (player_id, matches, wins) VALUES ($1, 1, $2)
			ON CONFLICT (player_id) DO UPDATE
			SET matches = player_stats.matches + 1, wins = player_stats.wins + $2`,
			ev.PlayerID, win)
		return err
	}
	return nil
}
