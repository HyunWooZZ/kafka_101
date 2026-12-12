// Package studio is the part of Partition Studio that learners do not write:
// game servers that emit events. Learner programs read from it and do the
// Kafka part themselves.
package studio

import (
	"context"

	"kafka101/internal/chaos"
	"kafka101/internal/gen"
	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/internal/sink"
)

// Event is one game event ready to ship: Key is the player ID, Value is JSON.
type Event struct {
	Key   []byte
	Value []byte
}

type Config struct {
	Seed  int64
	Rate  float64 // events per second
	Limit int64   // total events; the channel closes after the last one
	// Ledger is where every event handed to the learner is recorded, so the
	// referee can tell what should have reached Kafka.
	Ledger string
}

type GameServer struct {
	events chan Event
}

// NewGameServer starts emitting events. If the reader falls behind, emission
// slows down instead of dropping events, like a game server whose local
// buffer is full.
func NewGameServer(ctx context.Context, cfg Config) (*GameServer, error) {
	board, err := chaos.NewBoard(chaos.Dials{Rate: cfg.Rate, SchemaVersion: 1})
	if err != nil {
		return nil, err
	}
	lw, err := ledger.Open(cfg.Ledger)
	if err != nil {
		return nil, err
	}
	gs := &GameServer{events: make(chan Event, 1024)}
	g := gen.New(sim.NewWorld(cfg.Seed, 10000, 8), board, handoff{gs.events}, lw)
	go func() {
		g.Run(ctx, cfg.Limit)
		lw.Close()
		close(gs.events)
	}()
	return gs, nil
}

// Events yields events until Limit is reached or the context is cancelled.
func (gs *GameServer) Events() <-chan Event { return gs.events }

// handoff is a sink that passes records to the learner's program. A record
// counts as delivered once the learner has received it.
type handoff struct{ ch chan<- Event }

func (h handoff) Send(ctx context.Context, key, value []byte, ack sink.Ack) {
	select {
	case h.ch <- Event{Key: key, Value: value}:
		ack(-1, -1, nil)
	case <-ctx.Done():
		ack(-1, -1, ctx.Err())
	}
}

func (h handoff) Close() error { return nil }
