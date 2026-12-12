package referee

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

// PlayerPlatformSchema is the table where consumers record each player's
// platform, a field that schema v2 added with the default "unknown".
const PlayerPlatformSchema = `CREATE TABLE player_platform (
  player_id text PRIMARY KEY,
  platform  text NOT NULL
)`

type PlatformReport struct {
	Players int
	Wrong   int
	Sample  []string
}

// CheckPlatform compares player_platform with want (from
// EffectsReport.Platforms). A missing row is wrong too.
func CheckPlatform(ctx context.Context, want map[string]string, db *pgx.Conn) (PlatformReport, error) {
	got := map[string]string{}
	rows, err := db.Query(ctx, `SELECT player_id, platform FROM player_platform`)
	if err != nil {
		return PlatformReport{}, fmt.Errorf("read player_platform: %w", err)
	}
	for rows.Next() {
		var id, p string
		if err := rows.Scan(&id, &p); err != nil {
			rows.Close()
			return PlatformReport{}, err
		}
		got[id] = p
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return PlatformReport{}, err
	}

	rep := PlatformReport{Players: len(want)}
	ids := make([]string, 0, len(want))
	for id := range want {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		g, ok := got[id]
		if ok && g == want[id] {
			continue
		}
		rep.Wrong++
		if len(rep.Sample) < 3 {
			if !ok {
				g = "(no row)"
			}
			rep.Sample = append(rep.Sample, fmt.Sprintf("%s: want %q, got %q", id, want[id], g))
		}
	}
	return rep, nil
}
