package quest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"kafka101/internal/act2/schema"
	"kafka101/internal/act4"
	"kafka101/internal/chaos"
	"kafka101/internal/referee"
)

type Runner struct {
	Root    string
	Cluster *Cluster
	Out     io.Writer
}

func (r *Runner) printf(format string, a ...any) { fmt.Fprintf(r.Out, format, a...) }

// Check runs one quest and reports whether it passed. prepared reports that
// the quest only set up data for the learner to work on, which does not count
// as an attempt. Errors are reserved for problems with the environment, not
// with the learner's solution.
func (r *Runner) Check(ctx context.Context, l *Level, q *Quest) (passed, prepared bool, sli map[string]float64, err error) {
	missing, err := missingSections(l.NotesPath(), q.Predict)
	if err != nil {
		return false, false, nil, err
	}
	if len(missing) > 0 {
		r.printf("✋ Write your prediction first: section %[2]s in %[1]s\n", rel(r.Root, l.NotesPath()), quoteAll(missing))
		return false, true, nil, nil
	}

	for _, c := range l.Needs {
		if err := r.start(ctx, c); err != nil {
			return false, false, nil, err
		}
	}
	needs := l.Needs
	if q.Run != nil && q.Run.Kind == "zones" {
		needs = append(slices.Clone(needs), "zones") // runZones starts it
	}
	r.suggestStop(ctx, needs)

	passed = true
	switch {
	case q.Run != nil:
		passed, sli, err = r.run(ctx, q)
	case q.Inspect != nil:
		passed, prepared, sli, err = r.inspect(ctx, l, q)
	}
	if err != nil || prepared {
		return false, prepared, nil, err
	}

	missing, err = missingSections(l.NotesPath(), q.Answer)
	if err != nil {
		return false, false, nil, err
	}
	if len(missing) > 0 {
		r.printf("📝 Notes still empty: %s\n", quoteAll(missing))
		passed = false
	}
	return passed, false, sli, nil
}

// start brings up an optional component with scripts/cluster.sh, which
// returns at once when it is already running.
func (r *Runner) start(ctx context.Context, component string) error {
	r.printf("🧩 Starting %s\n", component)
	cmd := exec.CommandContext(ctx, filepath.Join(r.Root, "scripts", "cluster.sh"), "start", component)
	cmd.Dir, cmd.Stdout, cmd.Stderr = r.Root, r.Out, r.Out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("start %s: %w", component, err)
	}
	return nil
}

// suggestStop names the running components this level does not need: they
// pile up over the levels, and together they do not fit in 16 GB. It stops
// none itself, because the learner may still be looking at one.
func (r *Runner) suggestStop(ctx context.Context, needs []string) {
	cmd := exec.CommandContext(ctx, filepath.Join(r.Root, "scripts", "cluster.sh"), append([]string{"idle"}, needs...)...)
	cmd.Dir = r.Root
	out, err := cmd.Output()
	if err != nil {
		return // only a tip
	}
	for _, c := range strings.Fields(string(out)) {
		r.printf("💡 This level does not need %s. To free its memory: make stop c=%s\n", c, c)
	}
}

// recover waits until the cluster, and for avro runs Schema Registry, are
// back from the run's chaos: the referee needs both to grade.
func (r *Runner) recover(ctx context.Context, run *Run) error {
	r.printf("🩺 Waiting for the cluster to recover\n")
	if err := r.Cluster.WaitHealthy(ctx, run.Topic.Name, 5*time.Minute); err != nil {
		return err
	}
	if run.avro() {
		return r.start(ctx, "schema-registry")
	}
	return nil
}

func (r *Runner) run(ctx context.Context, q *Quest) (bool, map[string]float64, error) {
	run := q.Run
	runDir := filepath.Join(r.Root, ".quest", "runs", q.ID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return false, nil, err
	}
	var bin string
	if run.Program != "" {
		var ok bool
		if bin, ok = r.build(ctx, q); !ok {
			return false, nil, nil
		}
	}

	if len(run.GroupProtocols) > 0 {
		return r.runProtocols(ctx, q, bin, runDir)
	}
	if run.Kind == "schema_check" {
		return r.runSchemaCheck(ctx, q, bin)
	}
	if run.Kind == "cdc" {
		return r.runCDC(ctx, q, runDir)
	}
	if run.Kind == "masking" {
		return r.runMasking(ctx, q)
	}
	if run.Kind == "zones" {
		// It runs on the three-zone cluster, not the studio cluster.
		return r.runZones(ctx, q, runDir)
	}
	if run.Kind == "active_active" {
		// It resets the topics on both clusters itself.
		return r.runActiveActive(ctx, q, runDir)
	}
	if run.Kind == "failover" {
		return r.runFailover(ctx, q, runDir)
	}
	if run.Kind == "storage" {
		// The topic comes from the learner's KafkaTopic.
		return r.runStorage(ctx, q, runDir)
	}
	if run.Kind == "rebalance" {
		// It resets the topic itself, after setting the broker count.
		return r.runRebalance(ctx, q, runDir)
	}
	if run.Kind == "connector" || run.Kind == "maintenance" {
		// An earlier attempt's sink would recreate the topic quest is
		// about to reset (brokers create topics a consumer asks for).
		if err := r.removeAllConnectors(ctx); err != nil {
			return false, nil, err
		}
	}
	if run.Kind == "flink" {
		// An earlier attempt's job would read and write the topics quest
		// is about to reset.
		r.printf("🧹 Cancelling Flink jobs from earlier attempts\n")
		if err := act4.CancelAll(ctx); err != nil {
			return false, nil, fmt.Errorf("%w (is Flink running? `make flink`)", err)
		}
	}
	if ok, err := r.prepareTopics(ctx, run); !ok || err != nil {
		return false, nil, err
	}
	// Whatever happens, do not leave brokers frozen for the next quest.
	defer r.Cluster.SignalBrokers(context.WithoutCancel(ctx), "CONT", r.Cluster.nodes())

	switch run.Kind {
	case "consumer", "processor":
		return r.runGroup(ctx, q, bin, runDir, "")
	case "traffic":
		return r.runTraffic(ctx, q, runDir)
	case "connector":
		return r.runConnector(ctx, q, runDir)
	case "maintenance":
		return r.runMaintenance(ctx, q, bin, runDir)
	case "outbox":
		return r.runOutbox(ctx, q, bin, runDir)
	case "incidents":
		return r.runIncidents(ctx, q, runDir)
	case "tenants":
		return r.runTenants(ctx, q, runDir)
	case "flink":
		if run.Table != "" {
			return r.runFlinkTable(ctx, q, runDir)
		}
		if run.DetectAfter > 0 {
			return r.runFlinkAlerts(ctx, q, runDir)
		}
		return r.runFlinkWindows(ctx, q, runDir)
	}
	return r.runProducer(ctx, q, bin, runDir)
}

// prepareTopics waits for a healthy, warm cluster and recreates the quest's
// topics. ok is false when the quest cannot run yet (the learner has not
// created a topic it keeps).
func (r *Runner) prepareTopics(ctx context.Context, run *Run) (ok bool, err error) {
	r.printf("🧹 Checking the cluster\n")
	if err := r.Cluster.WaitHealthy(ctx, "", 3*time.Minute); err != nil {
		return false, err
	}
	if err := r.Cluster.WaitWarm(ctx, 3*time.Minute); err != nil {
		return false, err
	}
	if run.KeepTopic {
		ts, err := r.Cluster.DescribeTopic(ctx, run.Topic.Name)
		if err != nil {
			return false, err
		}
		if !ts.Exists {
			r.printf("✋ Topic %s does not exist. Finish the previous quest of this level first.\n", run.Topic.Name)
			return false, nil
		}
	} else {
		r.printf("🧹 Resetting topic %s\n", run.Topic.Name)
		if err := r.Cluster.ResetTopic(ctx, run.Topic); err != nil {
			return false, err
		}
	}
	for _, t := range append([]TopicSpec{run.Output, run.DLQ}, run.ExtraTopics...) {
		if t.Name == "" {
			continue
		}
		r.printf("🧹 Resetting topic %s\n", t.Name)
		if err := r.Cluster.ResetTopic(ctx, t); err != nil {
			return false, err
		}
	}
	if run.avro() {
		for _, t := range []string{run.Topic.Name, run.Output.Name} {
			if t == "" {
				continue
			}
			r.printf("🧹 Deleting the schemas of subject %s\n", schema.Subject(t))
			if err := resetSubject(ctx, schema.Subject(t)); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

// runProtocols plays a consumer quest once per group protocol on fresh
// topics and shows the SLIs side by side. It passes only if every play does.
// The returned SLIs carry a "@<protocol>" suffix.
func (r *Runner) runProtocols(ctx context.Context, q *Quest, bin, runDir string) (bool, map[string]float64, error) {
	defer r.Cluster.SignalBrokers(context.WithoutCancel(ctx), "CONT", r.Cluster.nodes())
	all := map[string]float64{}
	results := make([]map[string]float64, len(q.Run.GroupProtocols))
	passed := true
	for i, p := range q.Run.GroupProtocols {
		r.printf("\n━━━ Play %d/%d: group.protocol=%s ━━━\n", i+1, len(q.Run.GroupProtocols), p)
		if ok, err := r.prepareTopics(ctx, q.Run); !ok || err != nil {
			return false, nil, err
		}
		// Each play gets its own group. Static members of the previous play
		// do not leave their group when they stop, so it lives on until
		// their sessions time out, and a group of another type with the
		// same ID could not start until then.
		play, run := *q, *q.Run
		run.Group = q.Run.Group + "-" + p
		play.Run = &run
		ok, sli, err := r.runGroup(ctx, &play, bin, runDir, p)
		if err != nil {
			return false, nil, err
		}
		if sli == nil {
			// The play never started (already reported): a table of zeros
			// would look like a perfect result.
			return false, nil, nil
		}
		passed = passed && ok
		results[i] = sli
		for k, v := range sli {
			all[k+"@"+p] = v
		}
	}
	if len(results) > 1 {
		r.printComparison(q, results)
	}
	return passed, all, nil
}

// runProducer runs a learner's producer once and compares what the game
// server handed it (the ledger) with what reached the topic.
func (r *Runner) runProducer(ctx context.Context, q *Quest, bin, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	os.Remove(ledgerPath)

	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	// The program reads the game servers' events on stdin.
	args := []string{
		"-brokers", strings.Join(r.Cluster.Brokers, ","),
		"-topic", run.Topic.Name,
	}
	if run.avro() {
		args = append(args, "-registry", RegistryURL)
	}
	cmd := exec.CommandContext(runCtx, bin, args...)
	cmd.Stdout, cmd.Stderr = r.Out, r.Out
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return false, nil, err
	}
	ready := make(chan struct{})
	cmd.Stdout = &readyWatcher{out: r.Out, ready: ready}
	r.printf("🎮 Running: %d events at %.0f/s (time limit %s)\n", run.Events, run.Rate, run.Timeout.Duration)
	if err := cmd.Start(); err != nil {
		return false, nil, err
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()

	// The clock and the chaos start with the game, not while a JVM starts.
	select {
	case <-ready:
	case err := <-waited:
		waited <- err
	case <-runCtx.Done():
	}
	start := time.Now()
	served := make(chan error, 1)
	go func() { served <- serveGame(runCtx, run, stdin, ledgerPath) }()

	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), nil, nil)
		}
	}()

	waitErr := <-waited
	elapsed := time.Since(start)
	cancel()
	<-chaosDone
	if err := <-served; err != nil {
		return false, nil, err
	}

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

	if err := r.recover(ctx, run); err != nil {
		return false, nil, err
	}

	r.printf("⚖️  Grading: comparing the ledger with the topic\n")
	refCtx, refCancel := context.WithTimeout(ctx, 2*time.Minute)
	defer refCancel()
	decode, foreign, err := decoder(refCtx, run, run.Topic.Name)
	if err != nil {
		return false, nil, err
	}
	rep, err := referee.CheckTopic(refCtx, r.Cluster.Brokers, run.Topic.Name, ledgerPath, nil, decode)
	if err != nil {
		return false, nil, err
	}
	rep.SLI["completed"] = completed
	rep.SLI["wrong_subject_records"] = float64(foreign.Load())
	if run.avro() {
		r.printf("\n   records with a schema not registered under %s: %d · unreadable: %d\n",
			schema.Subject(run.Topic.Name), foreign.Load(), rep.Unparseable)
	}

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

// chaos applies one chaos step. insts and dials are nil for runs without
// learner instances or quest-made traffic.
func (r *Runner) chaos(ctx context.Context, topic string, step ChaosStep, at time.Duration, insts *instances, dials *chaos.Board) {
	var msg string
	var err error
	switch step.Action {
	case "kill_leader":
		msg, err = r.Cluster.KillLeader(ctx, topic)
	case "freeze_brokers":
		msg, err = fmt.Sprintf("brokers %v frozen (SIGSTOP): alive, but answering nobody", step.Brokers), r.Cluster.SignalBrokers(ctx, "STOP", step.Brokers)
	case "add_partitions":
		msg, err = fmt.Sprintf("operations grew %s to %d partitions", topic, step.Partitions), r.Cluster.AddPartitions(ctx, topic, step.Partitions)
	case "kill_brokers":
		for _, n := range step.Brokers {
			if err = r.Cluster.KillBroker(ctx, n); err != nil {
				break
			}
		}
		msg = fmt.Sprintf("brokers %v crashed (JVM SIGKILLed, pod replaced)", step.Brokers)
	case "schema_version":
		msg = fmt.Sprintf("game servers now write schema v%d", step.Version)
		if dials == nil {
			err = errors.New("this quest's traffic has no dials")
		} else {
			_, err = dials.Patch([]byte(fmt.Sprintf(`{"schema_version": %d}`, step.Version)))
		}
	case "set_dials":
		b, _ := json.Marshal(step.Dials)
		msg = "game servers now play with " + string(b)
		if dials == nil {
			err = errors.New("this quest's traffic has no dials")
		} else {
			_, err = dials.Patch(b)
		}
	case "kill_registry":
		msg, err = "Schema Registry crashed (pod deleted); Kubernetes starts a new one, which takes a while", r.Cluster.KillRegistry(ctx)
	case "kill_taskmanager":
		msg, err = "Flink's TaskManager crashed (pod deleted); its tasks restart from the last checkpoint once a new one registers", r.Cluster.KillTaskManager(ctx)
	case "kill_connect":
		msg, err = "Kafka Connect crashed (worker pod deleted); Strimzi starts a new one", r.Cluster.KillConnect(ctx)
	case "pause_connector":
		msg, err = fmt.Sprintf("connector %s paused", step.Connector), r.Cluster.SetConnectorState(ctx, step.Connector, "paused")
	case "resume_connector":
		msg, err = fmt.Sprintf("connector %s resumed", step.Connector), r.Cluster.SetConnectorState(ctx, step.Connector, "running")
	case "thaw_brokers":
		msg, err = fmt.Sprintf("brokers %v resumed (SIGCONT)", step.Brokers), r.Cluster.SignalBrokers(ctx, "CONT", step.Brokers)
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
	all := append([]SLO{completedSLO}, q.SLOs...)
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

// printComparison shows the SLIs of each play of a runProtocols quest in
// one table, one column per protocol.
func (r *Runner) printComparison(q *Quest, results []map[string]float64) {
	tw := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "\n📊 Side by side\n   SLI\t%s\n", strings.Join(q.Run.GroupProtocols, "\t"))
	for _, s := range q.SLOs {
		row := []string{s.SLI}
		for _, sli := range results {
			row = append(row, fmtNum(sli[s.SLI], s.Unit))
		}
		fmt.Fprintf(tw, "   %s\n", strings.Join(row, "\t"))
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
