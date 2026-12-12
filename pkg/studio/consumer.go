package studio

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kafka101/internal/schema"
	"kafka101/internal/sim"
)

// DSN is the lab's PostgreSQL database (see k8s/postgres.yaml).
const DSN = "postgres://studio:studio@localhost:30432/studio"

// RegistryURL is the lab's Schema Registry (see k8s/schema-registry.yaml).
const RegistryURL = "http://localhost:30081"

// GameEventSchema returns the Avro schema of game events at version v:
// 1, 2 (adds platform, default "unknown"), or 3 (price replaces amount).
// The files are in internal/schema/avsc/.
func GameEventSchema(v int) (string, error) { return schema.Text(v) }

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

// Player statuses for the player_status table.
const (
	StatusOffline = sim.StatusOffline
	StatusLobby   = sim.StatusLobby
	StatusInMatch = sim.StatusInMatch
)

// StatusAfter is a player's status right after an event of type t: offline
// after logout, in_match after match_start, lobby after anything else.
func StatusAfter(t sim.EventType) string { return sim.StatusAfter(t) }

// Decode parses a record value from game.events.
func Decode(value []byte) (GameEvent, error) {
	var ev GameEvent
	err := json.Unmarshal(value, &ev)
	return ev, err
}

// OpenDB connects to the lab database. Every quest run starts with an empty
// schema that contains only the tables the quest describes, so create any
// extra tables you need at startup with EnsureSchema.
func OpenDB(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	return pgxpool.New(ctx, dsn)
}

// EnsureSchema runs CREATE ... IF NOT EXISTS statements safely when several
// instances start at the same moment. PostgreSQL can fail concurrent
// CREATE TABLE IF NOT EXISTS with a unique violation on its own catalog, so
// the statements run under an advisory lock, one instance at a time.
func EnsureSchema(ctx context.Context, db *pgxpool.Pool, statements ...string) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4242)"); err != nil {
			return err
		}
		for _, stmt := range statements {
			if _, err := tx.Exec(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	})
}

// FraudCheck stands in for a call every event must go through before it
// counts (in a real studio, an anti-cheat or payment-risk service). It takes
// about a millisecond. Do not remove it: the quests measure whether your
// consumer keeps up with it in place.
func FraudCheck(ev GameEvent) {
	time.Sleep(time.Millisecond)
}
