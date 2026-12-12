package studio

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"kafka101/internal/sim"
)

// DSN is the lab's PostgreSQL database (see k8s/postgres.yaml).
const DSN = "postgres://studio:studio@localhost:30432/studio"

// GameEvent is the JSON value of every record in game.events.
type GameEvent = sim.Event

// Event types.
const (
	Login      = sim.Login
	MatchStart = sim.MatchStart
	MatchEnd   = sim.MatchEnd
	Purchase   = sim.Purchase
	Logout     = sim.Logout
)

// Decode parses a record value from game.events.
func Decode(value []byte) (GameEvent, error) {
	var ev GameEvent
	err := json.Unmarshal(value, &ev)
	return ev, err
}

// OpenDB connects to the lab database. Every quest run starts with an empty
// schema that contains only the tables the quest describes, so create any
// extra tables you need yourself (CREATE TABLE IF NOT EXISTS) at startup.
func OpenDB(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	return pgxpool.New(ctx, dsn)
}

// FraudCheck stands in for a call every event must go through before it
// counts (in a real studio, an anti-cheat or payment-risk service). It takes
// about a millisecond. Do not remove it: the quests measure whether your
// consumer keeps up with it in place.
func FraudCheck(ev GameEvent) {
	time.Sleep(time.Millisecond)
}
