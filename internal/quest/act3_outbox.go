package quest

// Act 3's outbox quests (run kind "outbox", L11): the learner's purchase
// service saves orders in PostgreSQL, and the learner's Debezium connector
// turns its outbox table into game.purchases.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/act3"
	"kafka101/internal/ledger"
	"kafka101/internal/referee"
	"kafka101/internal/sim"
)

// outboxSchema is the purchase service's database. The outbox columns are
// the ones Debezium's outbox event router reads by default.
var outboxSchema = []string{
	"DROP TABLE IF EXISTS orders, outbox",
	`CREATE TABLE orders (
		order_id   text PRIMARY KEY,
		player_id  text NOT NULL,
		item_id    text NOT NULL,
		amount     bigint NOT NULL,
		created_at timestamptz NOT NULL DEFAULT now())`,
	`CREATE TABLE outbox (
		id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
		aggregatetype text NOT NULL,
		aggregateid   text NOT NULL,
		type          text NOT NULL,
		payload       text NOT NULL,
		created_at    timestamptz NOT NULL DEFAULT now())`,
}

func (r *Runner) runOutbox(ctx context.Context, q *Quest, bin, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	path := filepath.Join(r.Root, run.Connectors[0])
	f, err := r.parseConnector(path)
	if err != nil {
		r.printf("❌ %v\n", err)
		return false, nil, nil
	}
	r.printf("🧹 Removing connector %s, replication slots, and the orders tables from earlier attempts\n", f.Metadata.Name)
	if err := r.removeConnector(ctx, f.Metadata.Name); err != nil {
		return false, nil, err
	}
	conn, err := pgx.Connect(ctx, DSN)
	if err != nil {
		return false, nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := dropSlotsAndPublications(ctx, conn); err != nil {
		return false, nil, err
	}
	for _, stmt := range outboxSchema {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return false, nil, fmt.Errorf("%s: %w", stmt, err)
		}
	}
	if ok, err := r.applyConnector(ctx, path, f.Metadata.Name); !ok || err != nil {
		return false, nil, err
	}

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	os.Remove(ledgerPath)
	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	cmd := exec.CommandContext(runCtx, bin, "-db", DSN, "-brokers", strings.Join(r.Cluster.Brokers, ","))
	cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%g", act3.EnvDeclineRatio, run.DeclineRatio))
	cmd.Stderr = r.Out
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return false, nil, err
	}
	ready := make(chan struct{})
	cmd.Stdout = &readyWatcher{out: r.Out, ready: ready}
	r.printf("🎮 Game servers send %d events at %.0f/s to your purchase service; the payment provider declines %.0f%% of payments\n",
		run.Events, run.Rate, run.DeclineRatio*100)
	if err := cmd.Start(); err != nil {
		return false, nil, err
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case <-ready:
	case err := <-waited:
		waited <- err
	case <-runCtx.Done():
	}
	start := time.Now()
	served := make(chan error, 1)
	go func() { served <- serveGame(runCtx, run, stdin, ledgerPath) }()
	waitErr := <-waited
	cancel()
	if err := <-served; err != nil && !errors.Is(err, context.Canceled) {
		return false, nil, err
	}
	completed := 1.0
	if waitErr != nil {
		r.printf("⚠️  Your service exited with an error: %v\n", waitErr)
		completed = 0
	} else {
		r.printf("🏁 Your service finished (%s)\n", time.Since(start).Round(100*time.Millisecond))
	}

	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return false, nil, err
	}
	want := map[string]bool{} // purchases that must reach game.purchases
	declined := map[string]bool{}
	for _, row := range rows {
		if row.EventType != string(sim.Purchase) {
			continue
		}
		if act3.Declined(row.EventID, run.DeclineRatio) {
			declined[row.EventID] = true
		} else {
			want[row.EventID] = true
		}
	}
	r.printf("⏳ Waiting for %d purchases in %s\n", len(want), run.Topic.Name)
	var rep outboxReport
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		var err error
		rep, err = r.readPurchases(ctx, run.Topic.Name, want, declined)
		return err == nil && rep.lost == 0, err
	})
	if err != nil && !errors.Is(err, errWaitTimeout) {
		return false, nil, err
	}
	r.printf("⚖️  Grading: %s against the purchases whose payment went through\n", run.Topic.Name)
	r.printf("\n   purchases %d (declined %d) · records %d · lost %d · duplicates %d · unexpected %d\n",
		len(want), len(declined), rep.records, rep.lost, rep.duplicates, rep.unexpected)
	for _, s := range rep.sample {
		r.printf("   e.g. %s\n", s)
	}
	r.printf("\n")
	sli := map[string]float64{
		"completed":          completed,
		"lost_events":        float64(rep.lost),
		"duplicate_events":   float64(rep.duplicates),
		"unexpected_records": float64(rep.unexpected),
	}
	return r.printSLOs(q, sli), sli, nil
}

type outboxReport struct {
	records, lost, duplicates, unexpected int
	sample                                []string
}

// readPurchases reads the whole topic; each record's value is a purchase's
// JSON with its event_id.
func (r *Runner) readPurchases(ctx context.Context, topic string, want, declined map[string]bool) (outboxReport, error) {
	var rep outboxReport
	seen := map[string]int{}
	err := referee.ReadTopic(ctx, r.Cluster.Brokers, topic, func(rec *kgo.Record) {
		rep.records++
		var v struct {
			EventID string `json:"event_id"`
		}
		if err := json.Unmarshal(rec.Value, &v); err != nil || v.EventID == "" {
			rep.unexpected++
			if len(rep.sample) < 3 {
				rep.sample = append(rep.sample, fmt.Sprintf("a record that is not a purchase's JSON: %.60q", rec.Value))
			}
			return
		}
		switch {
		case declined[v.EventID]:
			rep.unexpected++
			if len(rep.sample) < 3 {
				rep.sample = append(rep.sample, v.EventID+": its payment was declined, so it was never sold")
			}
		case !want[v.EventID]:
			rep.unexpected++
		default:
			seen[v.EventID]++
			if seen[v.EventID] > 1 {
				rep.duplicates++
			}
		}
	})
	for id := range want {
		if seen[id] == 0 {
			rep.lost++
		}
	}
	return rep, err
}

// dropSlotsAndPublications removes what earlier CDC attempts left in the
// database; their connectors must be gone already.
func dropSlotsAndPublications(ctx context.Context, conn *pgx.Conn) error {
	rows, err := conn.Query(ctx, "SELECT slot_name FROM pg_replication_slots WHERE database = current_database()")
	if err != nil {
		return err
	}
	slots, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, s := range slots {
		// The connector is gone, but its walsender can take a moment to exit.
		if err := waitFor(ctx, 30*time.Second, func() (bool, error) {
			_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", s)
			return err == nil, nil
		}); err != nil {
			return fmt.Errorf("replication slot %s is still in use", s)
		}
	}
	rows, err = conn.Query(ctx, "SELECT pubname FROM pg_publication")
	if err != nil {
		return err
	}
	pubs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, p := range pubs {
		if _, err := conn.Exec(ctx, "DROP PUBLICATION "+pgx.Identifier{p}.Sanitize()); err != nil {
			return err
		}
	}
	return nil
}
