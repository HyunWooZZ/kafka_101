// Package gen paces the simulated world to the target rate, applies the
// chaos dials, and hands records to the sink.
package gen

import (
	"container/heap"
	"context"
	"encoding/json"
	"math/rand"
	"slices"
	"sync/atomic"
	"time"

	"kafka101/internal/chaos"
	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/internal/sink"
)

const (
	tick = 10 * time.Millisecond
	// hotPlayers is how many players receive the hot-key traffic.
	hotPlayers = 3
)

type Stats struct {
	Generated atomic.Int64
	Acked     atomic.Int64
	Failed    atomic.Int64
	LateHeld  atomic.Int64
}

type StatsView struct {
	Generated int64 `json:"generated"`
	Acked     int64 `json:"acked"`
	Failed    int64 `json:"failed"`
	LateHeld  int64 `json:"late_held"`
}

func (s *Stats) View() StatsView {
	return StatsView{s.Generated.Load(), s.Acked.Load(), s.Failed.Load(), s.LateHeld.Load()}
}

// Encoding turns events into record values.
type Encoding interface {
	// Encode writes ev with schema version v.
	Encode(ev sim.Event, v int) ([]byte, error)
	// Poison returns a record built from ev that a careful consumer must not
	// apply.
	Poison(rng *rand.Rand, ev sim.Event, v int) ([]byte, error)
}

// JSON is the encoding of Act 1. Its poison is an event cut in half: it
// still looks like an event but fails to parse.
type JSON struct{}

func (JSON) Encode(ev sim.Event, _ int) ([]byte, error) { return json.Marshal(ev) }

func (JSON) Poison(_ *rand.Rand, ev sim.Event, _ int) ([]byte, error) {
	b, err := json.Marshal(ev)
	return b[:len(b)/2], err
}

type Generator struct {
	world  *sim.World
	board  *chaos.Board
	sink   sink.Sink
	ledger *ledger.Writer
	// Encoding defaults to JSON.
	Encoding Encoding
	Stats    Stats
	late     lateQueue
	// cheaters indexes the world's bots and abusers (sorted), on first use.
	cheaters map[string][]int
}

func New(w *sim.World, b *chaos.Board, s sink.Sink, l *ledger.Writer) *Generator {
	return &Generator{world: w, board: b, sink: s, ledger: l, Encoding: JSON{}}
}

// Run generates until ctx is done or limit events were generated (0 = no
// limit). Events still held back as late are dropped on exit; they were
// never acked, so they are not in the ledger either.
func (g *Generator) Run(ctx context.Context, limit int64) {
	t := time.NewTicker(tick)
	defer t.Stop()
	last := time.Now()
	budget := 0.0
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			d := g.board.Get()
			g.releaseLate(ctx, now)
			if d.Paused {
				last = now
				continue
			}
			budget += d.Rate * now.Sub(last).Seconds()
			last = now
			// Do not burst to catch up after a stall longer than a second.
			if budget > d.Rate {
				budget = d.Rate
			}
			for ; budget >= 1; budget-- {
				if limit > 0 && g.Stats.Generated.Load() >= limit {
					return
				}
				g.emit(ctx, d, now)
			}
		}
	}
}

func (g *Generator) emit(ctx context.Context, d chaos.Dials, now time.Time) {
	rng := g.world.Rand()
	// Generator v4: cheaters play only through their dials, so a referee
	// can tell them apart by ID alone.
	cheaters := d.BotRatio > 0 || d.AbuseRatio > 0
	if cheaters && g.emitCheater(ctx, d, now) {
		return
	}
	var i int
	for {
		if rng.Float64() < d.HotKeyRatio {
			i = rng.Intn(min(hotPlayers, g.world.NumPlayers()))
		} else {
			i = rng.Intn(g.world.NumPlayers())
		}
		if !cheaters || !g.isSuspect(i) {
			break
		}
	}
	ev := g.world.Step(i, now, d.SchemaVersion)
	g.Stats.Generated.Add(1)
	// Only when the dial is on, so other runs keep their random sequence.
	offline := d.OfflineRatio > 0 && rng.Float64() < d.OfflineRatio
	if offline {
		age := time.Duration(rng.Intn(d.OfflineMaxDays)+1)*24*time.Hour - time.Duration(rng.Intn(3600))*time.Second
		ev.EventTime = ev.EventTime.Add(-age)
	}

	var value []byte
	var err error
	kind := ledger.Normal
	if rng.Float64() < d.PoisonRatio {
		value, err = g.Encoding.Poison(rng, ev, d.SchemaVersion)
		kind = ledger.Poison
	} else {
		value, err = g.Encoding.Encode(ev, d.SchemaVersion)
	}
	if err != nil {
		// Never sent, so not in the ledger either.
		g.Stats.Failed.Add(1)
		return
	}
	switch {
	case kind == ledger.Poison:
	case offline:
		g.send(ctx, ev, value, ledger.Late)
		return
	case d.LateMaxDelayMs > 0 && rng.Float64() < d.LateRatio:
		delay := time.Duration(rng.Intn(d.LateMaxDelayMs)+1) * time.Millisecond
		heap.Push(&g.late, lateRecord{release: now.Add(delay), ev: ev, value: value})
		g.Stats.LateHeld.Add(1)
		return
	}
	g.send(ctx, ev, value, kind)
	if kind == ledger.Normal && rng.Float64() < d.DuplicateRatio {
		g.send(ctx, ev, value, ledger.Dup)
	}
}

// emitCheater plays a bot's match or an abuser's purchase if the dials
// pick one this time; it reports whether it did.
func (g *Generator) emitCheater(ctx context.Context, d chaos.Dials, now time.Time) bool {
	rng := g.world.Rand()
	var evs []sim.Event
	switch x := rng.Float64(); {
	case x < d.BotRatio:
		if bots := g.suspects(sim.Bot); len(bots) > 0 {
			m := g.world.BotMatch(bots[rng.Intn(len(bots))], now, d.SchemaVersion)
			evs = m[:]
		}
	case x < d.BotRatio+d.AbuseRatio:
		if abusers := g.suspects(sim.Abuser); len(abusers) > 0 {
			evs = []sim.Event{g.world.AbusePurchase(abusers[rng.Intn(len(abusers))], now, d.SchemaVersion)}
		}
	}
	for _, ev := range evs {
		g.Stats.Generated.Add(1)
		value, err := g.Encoding.Encode(ev, d.SchemaVersion)
		if err != nil {
			g.Stats.Failed.Add(1)
			continue
		}
		g.send(ctx, ev, value, ledger.Normal)
	}
	return len(evs) > 0
}

func (g *Generator) suspects(kind string) []int {
	if g.cheaters == nil {
		g.cheaters = map[string][]int{sim.Bot: g.world.Suspects(sim.Bot), sim.Abuser: g.world.Suspects(sim.Abuser)}
	}
	return g.cheaters[kind]
}

func (g *Generator) isSuspect(i int) bool {
	g.suspects(sim.Bot)
	for _, k := range []string{sim.Bot, sim.Abuser} {
		if _, ok := slices.BinarySearch(g.cheaters[k], i); ok {
			return true
		}
	}
	return false
}

func (g *Generator) releaseLate(ctx context.Context, now time.Time) {
	for g.late.Len() > 0 && !g.late[0].release.After(now) {
		r := heap.Pop(&g.late).(lateRecord)
		g.Stats.LateHeld.Add(-1)
		g.send(ctx, r.ev, r.value, ledger.Late)
	}
}

func (g *Generator) send(ctx context.Context, ev sim.Event, value []byte, kind ledger.Kind) {
	key := []byte(ev.PlayerID)
	hash := ledger.Hash(value)
	g.sink.Send(ctx, key, value, func(partition int32, offset int64, err error) {
		if err != nil {
			g.Stats.Failed.Add(1)
			return
		}
		g.Stats.Acked.Add(1)
		g.ledger.Append(ledger.Row{
			EventID:   ev.EventID,
			Key:       ev.PlayerID,
			EventType: string(ev.Type),
			EventTime: ev.EventTime,
			Kind:      kind,
			Partition: partition,
			Offset:    offset,
			ValueHash: hash,
		})
	})
}

type lateRecord struct {
	release time.Time
	ev      sim.Event
	value   []byte
}

// lateQueue is a min-heap ordered by release time.
type lateQueue []lateRecord

func (q lateQueue) Len() int           { return len(q) }
func (q lateQueue) Less(i, j int) bool { return q[i].release.Before(q[j].release) }
func (q lateQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *lateQueue) Push(x any)        { *q = append(*q, x.(lateRecord)) }
func (q *lateQueue) Pop() any {
	old := *q
	r := old[len(old)-1]
	*q = old[:len(old)-1]
	return r
}
