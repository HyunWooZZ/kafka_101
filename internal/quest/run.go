package quest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"kafka101/internal/referee"
)

type Runner struct {
	Root    string
	Cluster *Cluster
	Out     io.Writer
}

func (r *Runner) printf(format string, a ...any) { fmt.Fprintf(r.Out, format, a...) }

// Check runs one quest and reports whether it passed. Errors are reserved
// for problems with the environment, not with the learner's solution.
func (r *Runner) Check(ctx context.Context, l *Level, q *Quest) (bool, map[string]float64, error) {
	missing, err := missingSections(l.NotesPath(), q.Predict)
	if err != nil {
		return false, nil, err
	}
	if len(missing) > 0 {
		r.printf("✋ Write your prediction first: section %[2]s in %[1]s\n", rel(r.Root, l.NotesPath()), quoteAll(missing))
		return false, nil, nil
	}

	passed := true
	var sli map[string]float64
	if q.Run != nil {
		ok, s, err := r.run(ctx, q)
		if err != nil {
			return false, nil, err
		}
		passed, sli = ok, s
	}

	missing, err = missingSections(l.NotesPath(), q.Answer)
	if err != nil {
		return false, nil, err
	}
	if len(missing) > 0 {
		r.printf("📝 Notes still empty: %s\n", quoteAll(missing))
		passed = false
	}
	return passed, sli, nil
}

func (r *Runner) run(ctx context.Context, q *Quest) (bool, map[string]float64, error) {
	run := q.Run
	runDir := filepath.Join(r.Root, ".quest", "runs", q.ID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return false, nil, err
	}
	bin := filepath.Join(r.Root, ".quest", "bin", q.ID)

	r.printf("🔨 Building %s\n", run.Program)
	build := exec.CommandContext(ctx, "go", "build", "-o", bin, run.Program)
	build.Dir, build.Stdout, build.Stderr = r.Root, r.Out, r.Out
	if err := build.Run(); err != nil {
		r.printf("❌ Build failed. Fix the compile errors first.\n")
		return false, nil, nil
	}

	r.printf("🧹 Checking the cluster and resetting topic %s\n", run.Topic.Name)
	if err := r.Cluster.WaitHealthy(ctx, "", 3*time.Minute); err != nil {
		return false, nil, err
	}
	if err := r.Cluster.WaitWarm(ctx, 3*time.Minute); err != nil {
		return false, nil, err
	}
	if err := r.Cluster.ResetTopic(ctx, run.Topic); err != nil {
		return false, nil, err
	}

	if run.Kind == "consumer" {
		return r.runConsumer(ctx, q, bin, runDir)
	}
	return r.runProducer(ctx, q, bin, runDir)
}

// runProducer runs a learner's producer once and compares what the game
// server handed it (the ledger) with what reached the topic.
func (r *Runner) runProducer(ctx context.Context, q *Quest, bin, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	os.Remove(ledgerPath)

	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	cmd := exec.CommandContext(runCtx, bin,
		"-brokers", strings.Join(r.Cluster.Brokers, ","),
		"-topic", run.Topic.Name,
		"-events", strconv.FormatInt(run.Events, 10),
		"-rate", strconv.FormatFloat(run.Rate, 'f', -1, 64),
		"-seed", strconv.FormatInt(run.Seed, 10),
		"-ledger", ledgerPath,
	)
	cmd.Stdout, cmd.Stderr = r.Out, r.Out
	r.printf("🎮 Running: %d events at %.0f/s (time limit %s)\n", run.Events, run.Rate, run.Timeout.Duration)
	start := time.Now()
	if err := cmd.Start(); err != nil {
		return false, nil, err
	}

	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), nil)
		}
	}()

	waitErr := cmd.Wait()
	elapsed := time.Since(start)
	cancel()
	<-chaosDone

	completed := 1.0
	switch {
	case errors.Is(runCtx.Err(), context.DeadlineExceeded) && waitErr != nil:
		r.printf("⏰ Stopped: did not finish within %s.\n", run.Timeout.Duration)
		completed = 0
	case waitErr != nil:
		r.printf("⚠️  Your program exited with an error: %v\n", waitErr)
		completed = 0
	default:
		r.printf("🏁 Your program finished (%s)\n", elapsed.Round(100*time.Millisecond))
	}

	r.printf("🩺 Waiting for the cluster to recover\n")
	if err := r.Cluster.WaitHealthy(ctx, run.Topic.Name, 5*time.Minute); err != nil {
		return false, nil, err
	}

	r.printf("⚖️  Grading: comparing the ledger with the topic\n")
	refCtx, refCancel := context.WithTimeout(ctx, 2*time.Minute)
	defer refCancel()
	rep, err := referee.CheckTopic(refCtx, r.Cluster.Brokers, run.Topic.Name, ledgerPath)
	if err != nil {
		return false, nil, err
	}
	rep.SLI["completed"] = completed

	r.printf("\n   handed over %d · records in topic %d · lost %d · duplicates %d\n",
		rep.Expected, rep.Records, rep.Lost, rep.Duplicates)
	if len(rep.LostSample) > 0 {
		r.printf("   lost, e.g.: %s\n", strings.Join(rep.LostSample, ", "))
	}
	passed := r.printSLOs(q, rep.SLI)
	if !passed {
		r.printPartitions(rep, sliOf(q.SLOs))
	}
	return passed, rep.SLI, nil
}

func (r *Runner) chaos(ctx context.Context, topic string, step ChaosStep, at time.Duration, insts *instances) {
	var msg string
	var err error
	switch step.Action {
	case "kill_leader":
		msg, err = r.Cluster.KillLeader(ctx, topic)
	default:
		msg, err = instanceAction(insts, step)
	}
	if err != nil {
		r.printf("💥 t+%s %s failed: %v\n", at.Round(time.Second), step.Action, err)
		return
	}
	r.printf("💥 t+%s %s\n", at.Round(time.Second), msg)
}

func (r *Runner) printSLOs(q *Quest, sli map[string]float64) bool {
	all := append([]SLO{{SLI: "completed", Op: ">=", Target: 1, Why: "exits without error within the time limit"}}, q.SLOs...)
	tw := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "\n   SLI\tmeasured\tSLO\tresult")
	passed := true
	for _, s := range all {
		v := sli[s.SLI]
		ok := s.Met(v)
		passed = passed && ok
		mark := "✅"
		if !ok {
			mark = "❌"
		}
		fmt.Fprintf(tw, "   %s\t%s\t%s %s\t%s\n", s.SLI, fmtNum(v, s.Unit), s.Op, fmtNum(s.Target, s.Unit), mark)
	}
	tw.Flush()
	return passed
}

// printPartitions breaks latency down by partition and current leader, so a
// learner can see whether one broker or the whole pipeline was slow.
func (r *Runner) printPartitions(rep referee.Report, slis map[string]bool) {
	if !slis["latency_p99_ms"] && !slis["latency_max_ms"] {
		return
	}
	tw := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "\n   latency p50 %s · p99 %s · max %s\n", fmtNum(rep.SLI["latency_p50_ms"], "ms"),
		fmtNum(rep.SLI["latency_p99_ms"], "ms"), fmtNum(rep.SLI["latency_max_ms"], "ms"))
	fmt.Fprintln(tw, "   partition\tleader now\trecords\tp99\tmax")
	for _, p := range rep.Partitions {
		fmt.Fprintf(tw, "   %d\tbroker %d\t%d\t%s\t%s\n", p.Partition, p.Leader, p.Records, fmtNum(p.P99Ms, "ms"), fmtNum(p.MaxMs, "ms"))
	}
	tw.Flush()
}

func sliOf(slos []SLO) map[string]bool {
	m := map[string]bool{}
	for _, s := range slos {
		m[s.SLI] = true
	}
	return m
}

func fmtNum(v float64, unit string) string {
	s := strconv.FormatFloat(v, 'f', -1, 64)
	if v != float64(int64(v)) {
		s = strconv.FormatFloat(v, 'f', 4, 64)
	}
	if unit != "" {
		s += " " + unit
	}
	return s
}

func quoteAll(xs []string) string {
	q := make([]string, len(xs))
	for i, x := range xs {
		q[i] = "\"## " + x + "\""
	}
	return strings.Join(q, ", ")
}

func rel(root, p string) string {
	if r, err := filepath.Rel(root, p); err == nil {
		return r
	}
	return p
}
