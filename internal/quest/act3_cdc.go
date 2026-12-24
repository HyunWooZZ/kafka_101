package quest

// Act 3's change data capture quests (run kind "cdc", L11): the learner's
// Debezium source and Iceberg sink copy the players table of the lab's
// PostgreSQL into a changelog table while quest changes the source.

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/jackc/pgx/v5"

	"kafka101/internal/act3"
)

// cdcColumns are the players columns the changelog must reproduce.
var cdcColumns = []string{"level", "coins", "platform"}

// cdcSchema is the source quest owns. debezium_heartbeat is there for the
// learner's heartbeat.action.query; audit_log is a busy table nobody
// captures.
var cdcSchema = []string{
	"DROP TABLE IF EXISTS players, audit_log, debezium_heartbeat",
	`CREATE TABLE players (
		player_id  text PRIMARY KEY,
		level      int NOT NULL,
		coins      bigint NOT NULL,
		platform   text NOT NULL,
		updated_at timestamptz NOT NULL DEFAULT now())`,
	"CREATE TABLE audit_log (id bigserial PRIMARY KEY, payload text NOT NULL)",
	"CREATE TABLE debezium_heartbeat (id int PRIMARY KEY, ts timestamptz NOT NULL)",
}

var platforms = []string{"pc", "console", "mobile"}

// cdcRun is one attempt of a CDC quest, with its connectors running.
type cdcRun struct {
	conn  *pgx.Conn       // the source database; the caller closes it
	cat   *rest.Catalog   // the lab's Iceberg catalog
	files []connectorFile // the learner's connectors
}

// startCDC removes what earlier CDC attempts left (connectors, slots, topics
// and their schemas, the table), has reset recreate the source tables, and
// applies the run's connectors in order. ok is false when a file is wrong or
// a connector does not start (already reported).
func (r *Runner) startCDC(ctx context.Context, run *Run, reset func(*pgx.Conn) error) (c cdcRun, ok bool, err error) {
	for _, p := range run.Connectors {
		f, err := r.parseConnector(filepath.Join(r.Root, p))
		if err != nil {
			r.printf("❌ %v\n", err)
			return c, false, nil
		}
		c.files = append(c.files, f)
	}
	r.printf("🧹 Removing connectors, replication slots, and table %s from earlier attempts\n", run.Table)
	if err := r.removeAllConnectors(ctx); err != nil {
		return c, false, err
	}
	if c.conn, err = pgx.Connect(ctx, DSN); err != nil {
		return c, false, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	defer func() {
		if !ok {
			c.conn.Close(context.WithoutCancel(ctx))
		}
	}()
	if err := dropSlotsAndPublications(ctx, c.conn); err != nil {
		return c, false, err
	}
	if err := reset(c.conn); err != nil {
		return c, false, err
	}
	if err := r.resetCDCTopics(ctx, c.files); err != nil {
		return c, false, err
	}
	if c.cat, err = act3.Open(ctx); err != nil {
		return c, false, err
	}
	if err := act3.ResetTable(ctx, c.cat, run.Table); err != nil {
		return c, false, err
	}
	for i, f := range c.files {
		if ok, err := r.applyConnector(ctx, filepath.Join(r.Root, run.Connectors[i]), f.Metadata.Name); !ok || err != nil {
			return c, false, err
		}
	}
	return c, true, nil
}

func (r *Runner) runCDC(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	src, ok, err := r.startCDC(ctx, run, func(conn *pgx.Conn) error { return resetCDCSource(ctx, conn, run) })
	if !ok || err != nil {
		return false, nil, err
	}
	conn, cat := src.conn, src.cat
	defer conn.Close(context.WithoutCancel(ctx))

	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	r.printf("🎮 The game backend makes %d changes to players at %.0f/s\n", run.Changes, run.Rate)
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, "", step, time.Since(start), nil, nil)
		}
	}()
	changeErr := makeChanges(runCtx, conn, run)
	changedAt := time.Now()
	cancel()
	wg.Wait()
	// Then players go quiet while the rest of the database stays busy: the
	// case where a slot falls behind with nothing to read.
	if run.NoiseMB > 0 && changeErr == nil {
		r.printf("🗄️  Players are quiet now; the game backend writes %d MB to audit_log\n", run.NoiseMB)
		changeErr = writeNoise(ctx, run.NoiseMB)
	}
	completed := 1.0
	if changeErr != nil {
		r.printf("⏰ The changes did not finish: %v\n", changeErr)
		completed = 0
	}
	r.printf("📤 Changes finished at t+%s; waiting for %s to match players\n", changedAt.Sub(start).Round(100*time.Millisecond), run.Table)

	want, err := sourceRows(ctx, conn)
	if err != nil {
		return false, nil, err
	}
	var mismatched int
	var sample []string
	var colErr error
	freshness := run.DrainTimeout.Seconds()
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		mismatched, sample, colErr = compareChangelog(ctx, cat, run.Table, want)
		return colErr == nil && mismatched == 0, nil
	})
	if err == nil {
		freshness = time.Since(changedAt).Seconds()
		r.printf("✅ %s matches players %.1fs after the last change\n", run.Table, freshness)
	} else {
		r.printf("⏰ %s does not match players %s after the last change\n", run.Table, run.DrainTimeout.Duration)
		completed = 0
	}

	// The connector confirms what it has processed when it commits offsets;
	// give it time before measuring what the slots keep.
	r.printf("⏳ Waiting %s for the replication slots to settle\n", run.SlotSettle.Duration)
	select {
	case <-ctx.Done():
		return false, nil, ctx.Err()
	case <-time.After(run.SlotSettle.Duration):
	}
	walMB, err := retainedWAL(ctx, conn)
	if err != nil {
		return false, nil, err
	}

	r.printf("⚖️  Grading: %s against players, and what the replication slots keep\n", run.Table)
	missing := 0
	if colErr != nil {
		r.printf("❌ %v\n", colErr)
		missing = 1
	}
	r.printf("\n   players %d · keys that differ %d · WAL kept by slots %.1f MB\n", len(want), mismatched, walMB)
	for _, s := range sample {
		r.printf("   e.g. %s\n", s)
	}
	r.printf("\n")
	sli := map[string]float64{
		"completed":         completed,
		"mismatched_keys":   float64(mismatched),
		"missing_columns":   float64(missing),
		"freshness_seconds": freshness,
		"retained_wal_mb":   walMB,
	}
	return r.printSLOs(q, sli), sli, nil
}

// resetCDCSource recreates the source tables with run.Players rows.
func resetCDCSource(ctx context.Context, conn *pgx.Conn, run *Run) error {
	for _, stmt := range cdcSchema {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	_, err := conn.Exec(ctx, `INSERT INTO players (player_id, level, coins, platform)
		SELECT 'p' || g, 1 + g % 20, 100 * (g % 7), (ARRAY['pc','console','mobile'])[1 + g % 3]
		FROM generate_series(1, $1) g`, run.Players)
	return err
}

// resetCDCTopics deletes the topics of the sources' topic.prefix, so an
// attempt never reads an earlier attempt's changes, their schemas, so a
// connector that publishes other columns than last time is not refused as
// incompatible, and the sinks' groups.
func (r *Runner) resetCDCTopics(ctx context.Context, files []connectorFile) error {
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return err
	}
	defer done()
	topics, err := adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	for _, f := range files {
		adm.DeleteGroups(ctx, "connect-"+f.Metadata.Name)
		prefix := f.config("topic.prefix")
		if prefix == "" {
			continue
		}
		for _, t := range topics.Names() {
			if strings.HasPrefix(t, prefix+".") {
				if _, err := adm.DeleteTopics(ctx, t); err != nil {
					return err
				}
				for _, subject := range []string{t + "-key", t + "-value"} {
					if err := resetSubject(ctx, subject); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// makeChanges inserts, updates, and deletes players at run.Rate.
func makeChanges(ctx context.Context, conn *pgx.Conn, run *Run) error {
	rng := rand.New(rand.NewSource(run.Seed))
	next := run.Players + 1
	live := make([]string, 0, run.Players+run.Changes)
	for i := 1; i <= run.Players; i++ {
		live = append(live, fmt.Sprintf("p%d", i))
	}
	tick := time.NewTicker(time.Duration(float64(time.Second) / run.Rate))
	defer tick.Stop()
	for i := 0; i < run.Changes; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		var err error
		switch x := rng.Float64(); {
		case x < 0.15 || len(live) == 0:
			id := fmt.Sprintf("p%d", next)
			next++
			live = append(live, id)
			_, err = conn.Exec(ctx, "INSERT INTO players (player_id, level, coins, platform) VALUES ($1, 1, 0, $2)",
				id, platforms[rng.Intn(len(platforms))])
		case x < 0.25:
			j := rng.Intn(len(live))
			id := live[j]
			live = append(live[:j], live[j+1:]...)
			_, err = conn.Exec(ctx, "DELETE FROM players WHERE player_id = $1", id)
		case x < 0.35:
			_, err = conn.Exec(ctx, "UPDATE players SET level = level + 1, platform = $2, updated_at = now() WHERE player_id = $1",
				live[rng.Intn(len(live))], platforms[rng.Intn(len(platforms))])
		default:
			_, err = conn.Exec(ctx, "UPDATE players SET coins = coins + $2, updated_at = now() WHERE player_id = $1",
				live[rng.Intn(len(live))], 1+rng.Intn(500))
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// writeNoise writes mb megabytes into audit_log, about 1 MB of WAL per
// batch of 1000 rows of 1 KB.
func writeNoise(ctx context.Context, mb int) error {
	conn, err := pgx.Connect(ctx, DSN)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	for i := 0; i < mb; i++ {
		if _, err := conn.Exec(ctx, "INSERT INTO audit_log (payload) SELECT repeat(md5(random()::text), 32) FROM generate_series(1, 1000)"); err != nil {
			return err
		}
	}
	return nil
}

// sourceRows reads the players table as the changelog should show it.
func sourceRows(ctx context.Context, conn *pgx.Conn) (map[string]map[string]string, error) {
	rows, err := conn.Query(ctx, "SELECT player_id, level::text, coins::text, platform FROM players")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]string{}
	for rows.Next() {
		var id, level, coins, platform string
		if err := rows.Scan(&id, &level, &coins, &platform); err != nil {
			return nil, err
		}
		out[id] = map[string]string{"level": level, "coins": coins, "platform": platform}
	}
	return out, rows.Err()
}

// compareChangelog folds the changelog and compares it with want. colErr
// reports a changelog that cannot be folded (no table, or columns missing).
func compareChangelog(ctx context.Context, cat *rest.Catalog, name string, want map[string]map[string]string) (int, []string, error) {
	rows, err := act3.Rows(ctx, cat, name, append([]string{"player_id", act3.LSNColumn, act3.DeletedColumn}, cdcColumns...))
	if errors.Is(err, act3.ErrNoTable) {
		return len(want), []string{name + " does not exist yet"}, nil
	}
	if err != nil {
		return 0, nil, err
	}
	got, err := act3.Latest(rows, "player_id")
	if err != nil {
		return 0, nil, err
	}
	n, sample := act3.Diff(want, got, cdcColumns)
	return n, sample, nil
}

// retainedWAL is the most WAL any replication slot of the database keeps,
// in MB: what a paused or idle connector costs the database's disk.
func retainedWAL(ctx context.Context, conn *pgx.Conn) (float64, error) {
	var b *float64
	err := conn.QueryRow(ctx, `SELECT max(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn))::float8
		FROM pg_replication_slots WHERE database = current_database()`).Scan(&b)
	if err != nil || b == nil {
		return 0, err
	}
	return *b / (1 << 20), nil
}
