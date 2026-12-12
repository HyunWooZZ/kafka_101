package referee

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"kafka101/internal/ledger"
	"kafka101/internal/sim"
)

// PlayerStatusSchema is the table the live-ops dashboard reads to show who is
// online. Unlike player_stats, the last event wins, so the order in which a
// player's events are applied matters.
const PlayerStatusSchema = `CREATE TABLE player_status (
  player_id       text PRIMARY KEY,
  status          text        NOT NULL,
  last_event_id   text        NOT NULL,
  last_event_time timestamptz NOT NULL
)`

// StatusSLINames lists the SLIs of the player_status check.
var StatusSLINames = []string{"wrong_player_status"}

// ExpectedStatus returns each player's status after their last event. The
// game servers emit events in event_id order (fixed-width sequence numbers),
// so the largest event_id per player is the latest.
func ExpectedStatus(rows []ledger.Row) map[string]string {
	last := map[string]ledger.Row{}
	for _, r := range rows {
		if l, ok := last[r.Key]; !ok || r.EventID > l.EventID {
			last[r.Key] = r
		}
	}
	want := make(map[string]string, len(last))
	for id, r := range last {
		want[id] = sim.StatusAfter(sim.EventType(r.EventType))
	}
	return want
}

// StatusReport compares player_status with ExpectedStatus.
type StatusReport struct {
	Players int
	Wrong   int // a different status, or no row at all
	Sample  []string
}

// CheckStatus compares the player_status table with the status every player
// should have after their last event in the ledger.
func CheckStatus(ctx context.Context, ledgerPath string, db *pgx.Conn) (StatusReport, error) {
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return StatusReport{}, fmt.Errorf("read ledger: %w", err)
	}
	want := ExpectedStatus(rows)
	got := map[string]string{}
	q, err := db.Query(ctx, `SELECT player_id, status FROM player_status`)
	if err != nil {
		return StatusReport{}, fmt.Errorf("read player_status: %w", err)
	}
	for q.Next() {
		var id, st string
		if err := q.Scan(&id, &st); err != nil {
			q.Close()
			return StatusReport{}, err
		}
		got[id] = st
	}
	q.Close()
	if err := q.Err(); err != nil {
		return StatusReport{}, err
	}
	rep := StatusReport{Players: len(want)}
	for id, w := range want {
		g, ok := got[id]
		if ok && g == w {
			continue
		}
		rep.Wrong++
		if len(rep.Sample) < 3 {
			if !ok {
				g = "(no row)"
			}
			rep.Sample = append(rep.Sample, fmt.Sprintf("%s: want %s, got %s", id, w, g))
		}
	}
	return rep, nil
}
