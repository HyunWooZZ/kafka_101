package referee

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/ledger"
	"kafka101/internal/sim"
)

// PlayerStatsSchema is the table consumer quests write to. The referee knows
// what it should contain from the topic itself.
const PlayerStatsSchema = `CREATE TABLE player_stats (
  player_id  text PRIMARY KEY,
  purchases  integer NOT NULL DEFAULT 0,
  spent      bigint  NOT NULL DEFAULT 0,
  matches    integer NOT NULL DEFAULT 0,
  wins       integer NOT NULL DEFAULT 0
)`

// ConsumerSLINames lists the SLIs consumer quests can use.
var ConsumerSLINames = []string{
	"missing_effects", "duplicate_effects", "max_lag_records", "drain_seconds",
	"max_partition_stall_seconds", "wrong_player_status", "wrong_platform",
	"wrong_conversions", "dlq_missing", "dlq_extra",
}

type stats struct{ purchases, spent, matches, wins int64 }

// EffectsReport compares player_stats with what the events in the topic
// imply. Each event counts once, however many copies of it the topic holds.
type EffectsReport struct {
	Events           int // distinct events in the topic
	Players          int
	WrongPlayers     int
	MissingEffects   int64
	DuplicateEffects int64
	Sample           []string
	// Platforms is each player's platform as a reader with schema v2 sees
	// it: the default, "unknown", until one of the player's events carries
	// it.
	Platforms map[string]string
}

// CheckEffects reads every event in topic (only those in the ledger count,
// and poison never does) and compares the expected per-player stats with the
// player_stats table.
func CheckEffects(ctx context.Context, brokers []string, topic, ledgerPath string, decode Decode, db *pgx.Conn) (EffectsReport, error) {
	decode = orJSON(decode)
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return EffectsReport{}, fmt.Errorf("read ledger: %w", err)
	}
	inLedger := make(map[string]bool, len(rows))
	for _, r := range rows {
		if r.Kind != ledger.Poison {
			inLedger[r.EventID] = true
		}
	}

	want := map[string]*stats{}
	platforms := map[string]string{}
	seen := map[string]bool{}
	err = ReadTopic(ctx, brokers, topic, func(r *kgo.Record) {
		ev, err := decode(ctx, r.Value)
		if err != nil || !inLedger[ev.EventID] || seen[ev.EventID] {
			return
		}
		seen[ev.EventID] = true
		if ev.Platform != "" {
			platforms[ev.PlayerID] = ev.Platform
		} else if _, ok := platforms[ev.PlayerID]; !ok {
			platforms[ev.PlayerID] = "unknown"
		}
		s := want[ev.PlayerID]
		if s == nil {
			s = &stats{}
			want[ev.PlayerID] = s
		}
		switch ev.Type {
		case sim.Purchase:
			s.purchases++
			s.spent += ev.Amount
		case sim.MatchEnd:
			s.matches++
			if ev.Result == "win" {
				s.wins++
			}
		}
	})
	if err != nil {
		return EffectsReport{}, err
	}

	got := map[string]*stats{}
	q, err := db.Query(ctx, `SELECT player_id, purchases, spent, matches, wins FROM player_stats`)
	if err != nil {
		return EffectsReport{}, fmt.Errorf("read player_stats: %w", err)
	}
	for q.Next() {
		var id string
		s := &stats{}
		if err := q.Scan(&id, &s.purchases, &s.spent, &s.matches, &s.wins); err != nil {
			q.Close()
			return EffectsReport{}, err
		}
		got[id] = s
	}
	q.Close()
	if err := q.Err(); err != nil {
		return EffectsReport{}, err
	}

	rep := compareStats(want, got)
	rep.Events, rep.Platforms = len(seen), platforms
	return rep, nil
}

// compareStats counts the effects got lacks or has too many of. A player
// with other totals but the same counts (a wrong amount) is a wrong player.
func compareStats(want, got map[string]*stats) EffectsReport {
	rep := EffectsReport{Players: len(want)}
	compare := func(id string, w, g *stats) {
		var miss, dup int64
		for _, d := range [][2]int64{{w.purchases, g.purchases}, {w.matches, g.matches}, {w.wins, g.wins}} {
			if d[1] < d[0] {
				miss += d[0] - d[1]
			} else {
				dup += d[1] - d[0]
			}
		}
		if miss == 0 && dup == 0 && w.spent == g.spent {
			return
		}
		rep.WrongPlayers++
		rep.MissingEffects += miss
		rep.DuplicateEffects += dup
		if len(rep.Sample) < 3 {
			rep.Sample = append(rep.Sample, fmt.Sprintf("%s: want purchases=%d spent=%d matches=%d wins=%d, got %d/%d/%d/%d",
				id, w.purchases, w.spent, w.matches, w.wins, g.purchases, g.spent, g.matches, g.wins))
		}
	}
	zero := &stats{}
	for id, w := range want {
		g := got[id]
		if g == nil {
			g = zero
		}
		compare(id, w, g)
	}
	for id, g := range got {
		if _, ok := want[id]; !ok {
			compare(id, zero, g)
		}
	}
	return rep
}

// ReadTopic calls fn for every record in topic from the beginning up to the
// end offsets at the time of the call, reading only committed transactional
// data. With transactions, the last offset of a partition can be a commit
// marker that consumers never see, so reading also stops after a few seconds
// without new records.
func ReadTopic(ctx context.Context, brokers []string, topic string, fn func(*kgo.Record)) error {
	return ReadTopicFrom(ctx, brokers, topic, nil, fn)
}

// ReadTopicFrom is ReadTopic starting each partition at its offset in from
// (partitions missing from from start at the beginning).
func ReadTopicFrom(ctx context.Context, brokers []string, topic string, from map[int32]int64, fn func(*kgo.Record)) error {
	adm, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	ends, err := kadm.NewClient(adm).ListEndOffsets(ctx, topic)
	adm.Close()
	if err != nil {
		return fmt.Errorf("list end offsets: %w", err)
	}
	remaining := map[int32]int64{}
	starts := map[int32]kgo.Offset{}
	ends.Each(func(o kadm.ListedOffset) {
		starts[o.Partition] = kgo.NewOffset().AtStart()
		if at, ok := from[o.Partition]; ok {
			starts[o.Partition] = kgo.NewOffset().At(at)
		}
		if o.Offset > from[o.Partition] {
			remaining[o.Partition] = o.Offset
		}
	})
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: starts}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		return err
	}
	defer cl.Close()
	const idle = 3 * time.Second
	for len(remaining) > 0 {
		pctx, cancel := context.WithTimeout(ctx, idle)
		fs := cl.PollFetches(pctx)
		cancel()
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("reading %s: %w", topic, err)
		}
		n := 0
		fs.EachRecord(func(r *kgo.Record) {
			n++
			if end, ok := remaining[r.Partition]; ok && r.Offset >= end-1 {
				delete(remaining, r.Partition)
			}
			fn(r)
		})
		if n == 0 && pctx.Err() != nil {
			return nil // idle: only markers (or nothing) left
		}
	}
	return nil
}
