package quest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"kafka101/internal/referee"
	"kafka101/pkg/studio"
)

// resetDatabase gives every run an empty public schema with only the tables
// the quest defines, so state from a previous run (including a learner's own
// deduplication tables) cannot leak into this one.
func resetDatabase(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, studio.DSN)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w (is it running? `make status`)", err)
	}
	defer conn.Close(ctx)
	for _, stmt := range []string{
		"DROP SCHEMA public CASCADE",
		"CREATE SCHEMA public",
		referee.PlayerStatsSchema,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	return nil
}

func (r *Runner) runConsumer(ctx context.Context, q *Quest, bin, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	os.Remove(ledgerPath)

	if err := resetDatabase(ctx); err != nil {
		return false, nil, err
	}
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return false, nil, err
	}
	defer done()
	// A fresh group, so committed offsets from an earlier run do not count.
	adm.DeleteGroups(ctx, run.Group)

	insts := newInstances(bin, r.Out, func(i int) []string {
		return []string{
			"-brokers", strings.Join(r.Cluster.Brokers, ","),
			"-topic", run.Topic.Name,
			"-group", run.Group,
			"-db", studio.DSN,
			"-instance", strconv.Itoa(i),
		}
	})
	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()

	r.printf("🎮 Running %d consumer instance(s) in group %q; game servers send %d events at %.0f/s\n",
		run.Instances, run.Group, run.Events, run.Rate)
	start := time.Now()
	for i := 0; i < run.Instances; i++ {
		if err := insts.Start(i); err != nil {
			return false, nil, err
		}
	}

	var maxLag atomic.Int64
	drained := make(chan time.Time, 1)
	sampler := &lagSampler{adm: adm, topic: run.Topic.Name, group: run.Group}
	go sampler.watch(runCtx, &maxLag, drained)

	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), insts)
		}
	}()

	trafficErr := produceTraffic(runCtx, r.Cluster.Brokers, run.Topic.Name, run, ledgerPath)
	producedAt := time.Now()
	if trafficErr != nil && runCtx.Err() == nil {
		insts.StopAll(5 * time.Second)
		return false, nil, trafficErr
	}
	r.printf("📤 Game servers finished at t+%s; waiting for the group to catch up\n", producedAt.Sub(start).Round(100*time.Millisecond))

	// Drop a "drained" seen before the traffic ended (the topic starts empty).
	select {
	case <-drained:
	default:
	}
	completed, drainSeconds := 1.0, run.DrainTimeout.Seconds()
	select {
	case at := <-drained:
		drainSeconds = at.Sub(producedAt).Seconds()
		r.printf("✅ Group caught up %.1fs after the last event\n", drainSeconds)
	case <-time.After(run.DrainTimeout.Duration):
		r.printf("⏰ The group did not catch up within %s (lag %d records)\n", run.DrainTimeout.Duration, lastLag(ctx, sampler))
		completed = 0
	case <-runCtx.Done():
		r.printf("⏰ Stopped: did not finish within %s.\n", run.Timeout.Duration)
		completed = 0
	}
	cancel()
	<-chaosDone

	if killed := insts.StopAll(10 * time.Second); killed > 0 {
		r.printf("⚠️  %d instance(s) ignored SIGTERM for 10s and were killed. Handle shutdown so in-flight work is committed.\n", killed)
	}

	r.printf("🩺 Waiting for the cluster to recover\n")
	if err := r.Cluster.WaitHealthy(ctx, run.Topic.Name, 5*time.Minute); err != nil {
		return false, nil, err
	}

	r.printf("⚖️  Grading: comparing player_stats with the events in the topic\n")
	refCtx, refCancel := context.WithTimeout(ctx, 2*time.Minute)
	defer refCancel()
	conn, err := pgx.Connect(refCtx, studio.DSN)
	if err != nil {
		return false, nil, err
	}
	defer conn.Close(ctx)
	rep, err := referee.CheckEffects(refCtx, r.Cluster.Brokers, run.Topic.Name, ledgerPath, conn)
	if err != nil {
		return false, nil, err
	}

	r.printf("\n   events %d · players %d · players with wrong stats %d · max lag %d records\n",
		rep.Events, rep.Players, rep.WrongPlayers, maxLag.Load())
	for _, s := range rep.Sample {
		r.printf("   e.g. %s\n", s)
	}
	sli := map[string]float64{
		"completed":         completed,
		"missing_effects":   float64(rep.MissingEffects),
		"duplicate_effects": float64(rep.DuplicateEffects),
		"max_lag_records":   float64(maxLag.Load()),
		"drain_seconds":     drainSeconds,
	}
	return r.printSLOs(q, sli), sli, nil
}

func lastLag(ctx context.Context, s *lagSampler) int64 {
	l, err := s.lag(ctx)
	if err != nil {
		return -1
	}
	return l
}

// instanceAction applies a *_instance chaos step.
func instanceAction(insts *instances, step ChaosStep) (string, error) {
	if insts == nil {
		return "", errors.New("this quest runs no instances")
	}
	i := step.Target
	switch step.Action {
	case "kill_instance":
		return fmt.Sprintf("consumer instance %d crashed (SIGKILL)", i), insts.Kill(i)
	case "start_instance":
		return fmt.Sprintf("consumer instance %d started again", i), insts.Start(i)
	case "freeze_instance":
		return fmt.Sprintf("consumer instance %d frozen (SIGSTOP), like a long GC pause", i), insts.Freeze(i)
	case "thaw_instance":
		return fmt.Sprintf("consumer instance %d resumed (SIGCONT)", i), insts.Thaw(i)
	}
	return "", fmt.Errorf("unknown chaos action %q", step.Action)
}
