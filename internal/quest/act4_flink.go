package quest

// Act 4's Flink quests (run kind "flink"): quest submits the learner's SQL
// script to the lab's SQL Gateway, plays the game servers into the input
// topic, and grades what the job wrote.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/act3"
	"kafka101/internal/act4"
	"kafka101/internal/ledger"
	"kafka101/internal/referee"
	"kafka101/internal/sim"
)

// submitSQL runs the learner's script statement by statement in a new
// gateway session and waits until every job it started runs. ok is false
// (and the reason printed) when a statement fails or a job does not start.
func (r *Runner) submitSQL(ctx context.Context, path string) (jobs []string, ok bool, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, false, err
	}
	stmts := act4.Split(string(b))
	r.printf("🚀 Submitting %s (%d statements) to Flink's SQL Gateway\n", rel(r.Root, path), len(stmts))
	s, err := act4.OpenSession(ctx, map[string]string{"table.local-time-zone": "UTC"})
	if err != nil {
		return nil, false, fmt.Errorf("open a SQL Gateway session: %w (is Flink running? `make flink`)", err)
	}
	defer s.Close(context.WithoutCancel(ctx))
	for i, stmt := range stmts {
		id, _, err := s.Execute(ctx, stmt)
		if err != nil {
			r.printf("❌ Statement %d failed: %v\n   %s\n", i+1, err, firstLine(stmt))
			return nil, false, nil
		}
		if id != "" {
			jobs = append(jobs, id)
		}
	}
	if len(jobs) == 0 {
		r.printf("❌ %s started no job: it needs an INSERT INTO (or a STATEMENT SET).\n", rel(r.Root, path))
		return nil, false, nil
	}
	for _, id := range jobs {
		var state string
		err := waitFor(ctx, 2*time.Minute, func() (bool, error) {
			var err error
			state, err = act4.JobState(ctx, id)
			return state == "RUNNING" || state == "FAILED" || state == "FINISHED", err
		})
		if state != "RUNNING" {
			why, _ := act4.JobFailure(ctx, id)
			r.printf("❌ Job %s is %s, not RUNNING: %s\n   More: http://localhost:30881/#/job/running/%s/exceptions\n", id, orNone(state), orNone(why), id)
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
	r.printf("✅ %d Flink job(s) running: http://localhost:30881\n", len(jobs))
	return jobs, true, nil
}

// jobsFailing returns why one of the jobs failed or keeps restarting, or "".
func jobsFailing(ctx context.Context, jobs []string) string {
	for _, id := range jobs {
		state, err := act4.JobState(ctx, id)
		if err != nil {
			continue
		}
		if state == "FAILED" || state == "RESTARTING" {
			why, _ := act4.JobFailure(ctx, id)
			return fmt.Sprintf("job %s is %s: %s", id, state, orNone(why))
		}
	}
	return ""
}

// runFlinkWindows plays a dashboard quest: the job counts events per
// tumbling window of run.Window by event time into run.Output, and quest
// compares the latest count of every closed window with the ledger.
func (r *Runner) runFlinkWindows(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	jobs, ok, err := r.submitSQL(ctx, filepath.Join(r.Root, run.SQL))
	if !ok || err != nil {
		return false, nil, err
	}
	defer act4.CancelAll(context.WithoutCancel(ctx))

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	producedAt, completed, err := r.playSink(ctx, q, ledgerPath, nil)
	if err != nil {
		return false, nil, err
	}
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return false, nil, err
	}

	// When each event reached Kafka: its record's timestamp.
	arrival := map[int32]map[int64]time.Time{}
	if err := referee.ReadTopic(ctx, r.Cluster.Brokers, run.Topic.Name, func(rec *kgo.Record) {
		if arrival[rec.Partition] == nil {
			arrival[rec.Partition] = map[int64]time.Time{}
		}
		arrival[rec.Partition][rec.Offset] = rec.Timestamp
	}); err != nil {
		return false, nil, err
	}
	want, last := act4.Expected(rows, run.Window.Duration, func(row ledger.Row) time.Time {
		return arrival[row.Partition][row.Offset]
	})
	// Grade the windows of this run's live traffic that every correct job
	// has closed: from the first full window to Grace before the newest
	// event. Offline players' days-old windows are not on the dashboard.
	var first, newest time.Time
	for _, row := range rows {
		if row.Kind == ledger.Dup || row.Kind == ledger.Poison || row.EventTime.Before(producedAt.Add(-run.Timeout.Duration)) {
			continue
		}
		if first.IsZero() || row.EventTime.Before(first) {
			first = row.EventTime
		}
		if row.EventTime.After(newest) {
			newest = row.EventTime
		}
	}
	from := first.UTC().Truncate(run.Window.Duration).Add(run.Window.Duration)
	to := newest.Add(-run.Grace.Duration)

	r.printf("⏳ Waiting for %s to show every window up to %s\n", run.Output.Name, to.UTC().Format("15:04:05"))
	var rep act4.Report
	var board act4.Board
	failing := ""
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		if failing = jobsFailing(ctx, jobs); failing != "" {
			return true, nil
		}
		var emits []act4.Emit
		if err := referee.ReadTopic(ctx, r.Cluster.Brokers, run.Output.Name, func(rec *kgo.Record) {
			emits = append(emits, act4.Emit{Key: rec.Key, Value: rec.Value, At: rec.Timestamp})
		}); err != nil {
			return false, err
		}
		board = act4.ReadBoard(emits)
		rep = act4.Grade(board, want, last, run.Window.Duration, from, to)
		return rep.Windows > 0 && rep.Wrong == 0, nil
	})
	if err != nil && !errors.Is(err, errWaitTimeout) {
		return false, nil, err
	}
	if failing != "" {
		r.printf("❌ The Flink %s\n", failing)
		completed = 0
	}

	r.printf("⚖️  Grading: %s against the game servers' events, window by window\n", run.Output.Name)
	missing := 0.0
	if len(board.Missing) > 0 {
		r.printf("❌ The output records have no %v. Each needs window_start, event_type, and events.\n", board.Missing)
		missing = float64(len(board.Missing))
	}
	for _, b := range board.Bad {
		r.printf("   bad record: %s\n", b)
	}
	delay := rep.Delay.Seconds()
	if rep.Wrong > 0 {
		delay = run.DrainTimeout.Seconds()
	}
	r.printf("\n   windows graded %d · wrong or missing %d · records %d · worst delay %.1fs\n",
		rep.Windows, rep.Wrong, board.Records, delay)
	for _, s := range rep.Sample {
		r.printf("   e.g. %s\n", s)
	}
	r.printf("\n")
	if rep.Windows == 0 {
		rep.Wrong = 1 // nothing to grade is not a pass
	}
	sli := map[string]float64{
		"completed":            completed,
		"wrong_windows":        float64(rep.Wrong),
		"missing_columns":      missing,
		"result_delay_seconds": delay,
	}
	return r.printSLOs(q, sli), sli, nil
}

// activityColumns are the columns of a player activity table (L13): per
// player, how many events and purchases the game servers sent.
var activityColumns = []string{"events", "purchases"}

// expectedActivity counts the ledger's events and purchases per player.
// Duplicates and poison records do not count.
func expectedActivity(rows []ledger.Row) map[string]map[string]string {
	events, purchases := map[string]int{}, map[string]int{}
	for _, r := range rows {
		if r.Kind == ledger.Dup || r.Kind == ledger.Poison {
			continue
		}
		events[r.Key]++
		if r.EventType == string(sim.Purchase) {
			purchases[r.Key]++
		}
	}
	out := make(map[string]map[string]string, len(events))
	for p, n := range events {
		out[p] = map[string]string{"events": strconv.Itoa(n), "purchases": strconv.Itoa(purchases[p])}
	}
	return out
}

// runFlinkTable plays a quest whose job keeps run.Table, an Iceberg table
// with one row per player, up to date; quest compares it with the ledger
// and counts the snapshots it took to get there.
func (r *Runner) runFlinkTable(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	cat, err := act3.Open(ctx)
	if err != nil {
		return false, nil, err
	}
	r.printf("🧹 Dropping table %s from earlier attempts\n", run.Table)
	if err := act3.ResetTable(ctx, cat, run.Table); err != nil {
		return false, nil, err
	}
	jobs, ok, err := r.submitSQL(ctx, filepath.Join(r.Root, run.SQL))
	if !ok || err != nil {
		return false, nil, err
	}
	defer act4.CancelAll(context.WithoutCancel(ctx))

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	producedAt, completed, err := r.playSink(ctx, q, ledgerPath, nil)
	if err != nil {
		return false, nil, err
	}
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return false, nil, err
	}
	want := expectedActivity(rows)

	r.printf("⏳ Waiting for %s to match the %d players' activity\n", run.Table, len(want))
	cols := append([]string{"player_id"}, activityColumns...)
	var mismatched, snapshots int
	var sample []string
	var colErr error
	failing := ""
	freshness := run.DrainTimeout.Seconds()
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		if failing = jobsFailing(ctx, jobs); failing != "" && !q.hasChaos("kill_taskmanager") {
			return true, nil
		}
		got, err := act3.Rows(ctx, cat, run.Table, cols)
		switch {
		case errors.Is(err, act3.ErrNoTable):
			mismatched, sample = len(want), []string{run.Table + " does not exist"}
			return false, nil
		case err != nil:
			colErr = err
			return false, nil
		}
		colErr = nil
		byKey := make(map[string]map[string]string, len(got))
		dups := 0
		for _, row := range got {
			if _, seen := byKey[row["player_id"]]; seen {
				dups++
			}
			byKey[row["player_id"]] = row
		}
		mismatched, sample = act3.Diff(want, byKey, activityColumns)
		if dups > 0 {
			mismatched += dups
			sample = append([]string{fmt.Sprintf("%d players have more than one row", dups)}, sample...)
		}
		if mismatched == 0 {
			snapshots, err = act3.SnapshotCount(ctx, cat, run.Table)
		}
		return mismatched == 0, err
	})
	switch {
	case failing != "" && err != nil:
		r.printf("❌ The Flink %s\n", failing)
		completed = 0
	case err == nil:
		freshness = time.Since(producedAt).Seconds()
		r.printf("✅ %s matches %.1fs after the last event\n", run.Table, freshness)
	case errors.Is(err, errWaitTimeout):
		r.printf("⏰ %s does not match %s after the last event\n", run.Table, run.DrainTimeout.Duration)
		completed = 0
	default:
		return false, nil, err
	}

	r.printf("⚖️  Grading: %s against the events the game servers sent, player by player\n", run.Table)
	missing := 0.0
	if colErr != nil {
		r.printf("❌ %v\n", colErr)
		missing = 1
	}
	r.printf("\n   players %d · players that differ %d · snapshots %d\n", len(want), mismatched, snapshots)
	for _, s := range sample {
		r.printf("   e.g. %s\n", s)
	}
	r.printf("\n")
	sli := map[string]float64{
		"completed":         completed,
		"mismatched_keys":   float64(mismatched),
		"missing_columns":   missing,
		"freshness_seconds": freshness,
		"snapshots":         float64(snapshots),
	}
	return r.printSLOs(q, sli), sli, nil
}

// runFlinkAlerts plays a detection quest: bots and payment abusers play
// among the players, the job writes alerts to run.Output, and quest grades
// them by precision, recall, duplicates, and delay.
func (r *Runner) runFlinkAlerts(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	jobs, ok, err := r.submitSQL(ctx, filepath.Join(r.Root, run.SQL))
	if !ok || err != nil {
		return false, nil, err
	}
	defer act4.CancelAll(context.WithoutCancel(ctx))

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	_, completed, err := r.playSink(ctx, q, ledgerPath, nil)
	if err != nil {
		return false, nil, err
	}
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return false, nil, err
	}
	arrival := map[int32]map[int64]time.Time{}
	var first time.Time
	if err := referee.ReadTopic(ctx, r.Cluster.Brokers, run.Topic.Name, func(rec *kgo.Record) {
		if first.IsZero() || rec.Timestamp.Before(first) {
			first = rec.Timestamp
		}
		if arrival[rec.Partition] == nil {
			arrival[rec.Partition] = map[int64]time.Time{}
		}
		arrival[rec.Partition][rec.Offset] = rec.Timestamp
	}); err != nil {
		return false, nil, err
	}
	detectable, tooFew := act4.Truth(rows, run.DetectAfter, func(row ledger.Row) time.Time {
		return arrival[row.Partition][row.Offset]
	})

	r.printf("⏳ Waiting for alerts in %s about %d cheaters\n", run.Output.Name, len(detectable))
	var rep act4.AlertReport
	failing := ""
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		if failing = jobsFailing(ctx, jobs); failing != "" {
			return true, nil
		}
		var emits []act4.Emit
		if err := referee.ReadTopic(ctx, r.Cluster.Brokers, run.Output.Name, func(rec *kgo.Record) {
			emits = append(emits, act4.Emit{Key: rec.Key, Value: rec.Value, At: rec.Timestamp})
		}); err != nil {
			return false, err
		}
		rep = act4.GradeAlerts(emits, detectable, tooFew)
		return rep.TruePos == len(detectable), nil
	})
	if err != nil && !errors.Is(err, errWaitTimeout) {
		return false, nil, err
	}
	if failing != "" {
		r.printf("❌ The Flink %s\n", failing)
		completed = 0
	}

	r.printf("⚖️  Grading: %s against the bots and abusers among the players\n", run.Output.Name)
	delay := rep.Delay.Seconds()
	if rep.TruePos < len(detectable) {
		delay = run.DrainTimeout.Seconds()
	}
	r.printf("\n   cheaters %d · alerts %d (players %d, duplicates %d) · caught %d · precision %.2f · recall %.2f · worst delay %.1fs\n",
		len(detectable), rep.Records, rep.Unique, rep.Duplicates, rep.TruePos, rep.Precision, rep.Recall, delay)
	if rep.Delay > 0 {
		// When the slowest alert's cheater appeared, so a long delay can be
		// traced to the chaos step that caused it.
		r.printf("   slowest alert: %s, detectable %.1fs into the traffic\n", rep.Worst, rep.WorstAt.Sub(first).Seconds())
	}
	for _, s := range rep.Sample {
		r.printf("   e.g. %s\n", s)
	}
	r.printf("\n")
	sli := map[string]float64{
		"completed":           completed,
		"alert_precision":     rep.Precision,
		"alert_recall":        rep.Recall,
		"duplicate_alerts":    float64(rep.Duplicates),
		"alert_delay_seconds": delay,
	}
	if rep.Bad > 0 {
		sli["alert_precision"] = 0
	}
	return r.printSLOs(q, sli), sli, nil
}
