package quest

// Act 3's personal data quests (run kind "masking", L11): the learner's
// Debezium source and Iceberg sink copy the accounts table, which holds email
// addresses and phone numbers, and quest looks for them in every place the
// pipeline stores a copy: the topics and the table.

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/act3"
	"kafka101/internal/referee"
)

// accountColumns are the columns analytics needs as they are. version
// changes with every write, so a matching version means the row's last
// change arrived, whatever it changed.
var accountColumns = []string{"country", "plan", "version"}

// accountsSchema is the source. With REPLICA IDENTITY FULL (which many teams
// turn on for CDC) updates and deletes carry the whole old row too: personal
// data travels in `before` as well as in `after`.
var accountsSchema = []string{
	"DROP TABLE IF EXISTS accounts",
	`CREATE TABLE accounts (
		player_id text PRIMARY KEY,
		email     text NOT NULL,
		phone     text NOT NULL,
		country   text NOT NULL,
		plan      text NOT NULL,
		version   int  NOT NULL DEFAULT 1)`,
	"ALTER TABLE accounts REPLICA IDENTITY FULL",
}

var (
	countries = []string{"KR", "JP", "US", "DE", "BR"}
	plans     = []string{"free", "plus", "premium"}
)

func (r *Runner) runMasking(ctx context.Context, q *Quest) (bool, map[string]float64, error) {
	run := q.Run
	src, ok, err := r.startCDC(ctx, run, func(conn *pgx.Conn) error { return resetAccounts(ctx, conn, run) })
	if !ok || err != nil {
		return false, nil, err
	}
	conn, cat := src.conn, src.cat
	defer conn.Close(context.WithoutCancel(ctx))

	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	r.printf("🎮 The game backend makes %d changes to accounts at %.0f/s\n", run.Changes, run.Rate)
	start := time.Now()
	var named atomic.Bool // accounts has the column real_name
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
			if step.Action != "add_column" {
				r.chaos(runCtx, "", step, time.Since(start), nil, nil)
				continue
			}
			if err := addRealName(runCtx); err != nil {
				r.printf("💥 add_column failed: %v\n", err)
				return
			}
			named.Store(true)
			r.printf("💥 t+%s the backend team released a change: accounts has a new column, and it is filling up\n", time.Since(start).Round(time.Second))
		}
	}()
	changeErr := changeAccounts(runCtx, conn, run, &named)
	changedAt := time.Now()
	cancel()
	wg.Wait()
	completed := 1.0
	if changeErr != nil {
		r.printf("⏰ The changes did not finish: %v\n", changeErr)
		completed = 0
	}
	if len(q.Chaos) > 0 && !named.Load() {
		return false, nil, errors.New("the new column was never added")
	}
	r.printf("📤 Changes finished at t+%s; waiting for %s to match accounts\n", changedAt.Sub(start).Round(100*time.Millisecond), run.Table)

	want, emails, err := accountRows(ctx, conn)
	if err != nil {
		return false, nil, err
	}
	mismatched := len(want)
	var sample []string
	var latest map[string]map[string]string
	var colErr error
	freshness := run.DrainTimeout.Seconds()
	// A changelog without the columns to compare stays that way: do not wait
	// for it any longer than for the rows of one commit.
	noColumns := 0
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		var rows []map[string]string
		rows, colErr = act3.Rows(ctx, cat, run.Table, append([]string{"player_id", act3.LSNColumn, act3.DeletedColumn}, accountColumns...))
		if errors.Is(colErr, act3.ErrNoTable) {
			sample, colErr = []string{run.Table + " does not exist yet"}, nil
			return false, nil
		}
		if colErr != nil {
			noColumns++
			return noColumns >= 10, nil
		}
		noColumns = 0
		if latest, colErr = act3.Latest(rows, "player_id"); colErr != nil {
			return false, nil
		}
		mismatched, sample = act3.Diff(want, latest, accountColumns)
		return mismatched == 0, nil
	})
	if err != nil && !errors.Is(err, errWaitTimeout) {
		return false, nil, err
	}
	switch {
	case colErr != nil:
		r.printf("❌ %v\n", colErr)
	case mismatched == 0:
		freshness = time.Since(changedAt).Seconds()
		r.printf("✅ %s matches accounts %.1fs after the last change\n", run.Table, freshness)
	default:
		r.printf("⏰ %s does not match accounts %s after the last change\n", run.Table, run.DrainTimeout.Duration)
	}

	r.printf("🔎 Looking for personal data in the clear, in every topic and column the pipeline wrote\n")
	leaks, records, err := r.piiInTopics(ctx, src.files)
	if err != nil {
		return false, nil, err
	}
	if records == 0 {
		r.printf("❌ The source connector wrote no records\n")
		completed = 0
	}
	leakedRows, leakedCols, pseudonyms, err := piiInTable(ctx, src, run.Table)
	if err != nil {
		return false, nil, err
	}
	rep := act3.CheckPseudonyms(emails, pseudonyms)
	for _, f := range src.files {
		for setting := range f.Spec.Config {
			if act3.WeakSalt(setting) {
				r.printf("🔓 %s hashes with a salt that is short or printed in Debezium's documentation\n", f.Metadata.Name)
				rep.Guessable = len(emails) - rep.Broken
			}
		}
	}

	r.printf("\n   topics: %d of %d records hold personal data", leaks, records)
	r.printf(" · table: %d rows", leakedRows)
	if len(leakedCols) > 0 {
		r.printf(" (columns %s)", strings.Join(leakedCols, ", "))
	}
	r.printf("\n   accounts %d · that differ %d · unusable pseudonyms %d · guessable %d\n", len(want), mismatched, rep.Broken, rep.Guessable)
	for _, s := range append(sample, rep.Sample...) {
		r.printf("   e.g. %s\n", s)
	}
	r.printf("\n")
	sli := map[string]float64{
		"completed":            completed,
		"mismatched_keys":      float64(mismatched),
		"freshness_seconds":    freshness,
		"raw_pii_records":      float64(leaks),
		"raw_pii_rows":         float64(leakedRows),
		"broken_pseudonyms":    float64(rep.Broken),
		"guessable_pseudonyms": float64(rep.Guessable),
	}
	return r.printSLOs(q, sli), sli, nil
}

// person is who owns account i: every tenth account is its neighbour's
// second one, with the same email address and phone number.
func person(i int) int {
	if i%10 == 0 {
		return i - 1
	}
	return i
}

// resetAccounts recreates the accounts table with run.Players rows.
func resetAccounts(ctx context.Context, conn *pgx.Conn, run *Run) error {
	for _, stmt := range accountsSchema {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	_, err := conn.CopyFrom(ctx, pgx.Identifier{"accounts"}, []string{"player_id", "email", "phone", "country", "plan"},
		pgx.CopyFromSlice(run.Players, func(i int) ([]any, error) {
			n := i + 1
			return []any{fmt.Sprintf("p%d", n), act3.Email(person(n)), act3.Phone(person(n)), countries[n%len(countries)], plans[n%len(plans)]}, nil
		}))
	return err
}

// addRealName is the backend team's release, on a connection of its own.
func addRealName(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, DSN)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	_, err = conn.Exec(ctx, "ALTER TABLE accounts ADD COLUMN real_name text")
	return err
}

// changeAccounts inserts, updates, and deletes accounts at run.Rate. Once
// named is set, updates fill real_name as well.
func changeAccounts(ctx context.Context, conn *pgx.Conn, run *Run, named *atomic.Bool) error {
	rng := rand.New(rand.NewSource(run.Seed))
	next := run.Players + 1
	live := make([]int, 0, run.Players+run.Changes)
	for i := 1; i <= run.Players; i++ {
		live = append(live, i)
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
		j := rng.Intn(len(live))
		id := fmt.Sprintf("p%d", live[j])
		switch x := rng.Float64(); {
		case x < 0.15:
			_, err = conn.Exec(ctx, "INSERT INTO accounts (player_id, email, phone, country, plan) VALUES ($1, $2, $3, $4, $5)",
				fmt.Sprintf("p%d", next), act3.Email(person(next)), act3.Phone(person(next)), countries[rng.Intn(len(countries))], plans[0])
			live = append(live, next)
			next++
		case x < 0.25 && len(live) > 1:
			live = append(live[:j], live[j+1:]...)
			_, err = conn.Exec(ctx, "DELETE FROM accounts WHERE player_id = $1", id)
		case x < 0.35: // a new address, never seen before
			_, err = conn.Exec(ctx, "UPDATE accounts SET email = $2, version = version + 1 WHERE player_id = $1", id, act3.Email(50000+i))
		case named.Load():
			_, err = conn.Exec(ctx, "UPDATE accounts SET plan = $2, real_name = $3, version = version + 1 WHERE player_id = $1",
				id, plans[rng.Intn(len(plans))], act3.RealName(live[j]))
		default:
			_, err = conn.Exec(ctx, "UPDATE accounts SET plan = $2, version = version + 1 WHERE player_id = $1", id, plans[rng.Intn(len(plans))])
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// accountRows reads accounts as the changelog should show it, and each
// account's email address.
func accountRows(ctx context.Context, conn *pgx.Conn) (rows map[string]map[string]string, emails map[string]string, err error) {
	q, err := conn.Query(ctx, "SELECT player_id, email, country, plan, version::text FROM accounts")
	if err != nil {
		return nil, nil, err
	}
	defer q.Close()
	rows, emails = map[string]map[string]string{}, map[string]string{}
	for q.Next() {
		var id, email, country, plan, version string
		if err := q.Scan(&id, &email, &country, &plan, &version); err != nil {
			return nil, nil, err
		}
		rows[id] = map[string]string{"country": country, "plan": plan, "version": version}
		emails[id] = email
	}
	return rows, emails, q.Err()
}

// piiInTopics counts the records with personal data in the clear in the
// topics of the sources' topic.prefix, and all their records.
func (r *Runner) piiInTopics(ctx context.Context, files []connectorFile) (leaks, records int, err error) {
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return 0, 0, err
	}
	defer done()
	topics, err := adm.ListTopics(ctx)
	if err != nil {
		return 0, 0, err
	}
	for _, f := range files {
		prefix := f.config("topic.prefix")
		if prefix == "" {
			continue
		}
		for _, t := range topics.Names() {
			if !strings.HasPrefix(t, prefix+".") {
				continue
			}
			found := map[string]int{}
			if err := referee.ReadTopic(ctx, r.Cluster.Brokers, t, func(rec *kgo.Record) {
				records++
				kind := act3.FindPII(rec.Value)
				if kind == "" {
					kind = act3.FindPII(rec.Key)
				}
				if kind == "" {
					return
				}
				leaks++
				if found[kind]++; found[kind] == 1 {
					// Say where, not what: quest's output is a copy too.
					r.printf("🔓 %s partition %d offset %d holds a player's %s\n", t, rec.Partition, rec.Offset, kind)
				}
			}); err != nil {
				return 0, 0, err
			}
		}
	}
	return leaks, records, nil
}

// piiInTable counts the changelog's rows with personal data in the clear,
// names their columns, and returns each account's newest email pseudonym.
func piiInTable(ctx context.Context, c cdcRun, table string) (rows int, cols []string, pseudonyms map[string]string, err error) {
	all, err := act3.Columns(ctx, c.cat, table)
	if errors.Is(err, act3.ErrNoTable) {
		return 0, nil, nil, nil
	}
	if err != nil {
		return 0, nil, nil, err
	}
	cells, err := act3.Rows(ctx, c.cat, table, all)
	if err != nil {
		return 0, nil, nil, err
	}
	rows, cols = act3.PIIRows(cells)
	pseudonyms = map[string]string{}
	latest, err := act3.Latest(cells, "player_id")
	if err != nil {
		return rows, cols, pseudonyms, nil // no usable changelog: already reported
	}
	for id, row := range latest {
		pseudonyms[id] = row["email"]
	}
	return rows, cols, pseudonyms, nil
}
