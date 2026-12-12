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
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/ledger"
	"kafka101/internal/referee"
	"kafka101/internal/sim"
)

// Environment variables that set up the fraud service of the programs'
// studio.Fraud (java/studio/src/main/java/studio/Fraud.java).
const (
	envFraudFailureRatio = "STUDIO_FRAUD_FAILURE_RATIO"
	envFraudCheckMs      = "STUDIO_FRAUD_CHECK_MS"
)

// resetDatabase gives every run an empty public schema with only the tables
// the quest defines, so state from a previous run (including a learner's own
// deduplication tables) cannot leak into this one.
func resetDatabase(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, DSN)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w (is it running? `make status`)", err)
	}
	defer conn.Close(ctx)
	for _, stmt := range []string{
		"DROP SCHEMA public CASCADE",
		"CREATE SCHEMA public",
		referee.PlayerStatsSchema,
		referee.PlayerStatusSchema,
		referee.PlayerPlatformSchema,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	return nil
}

// runGroup runs a consumer or processor quest: quest produces the traffic,
// runs the learner's instances as one consumer group, waits for the group to
// catch up, and grades the results. A non-empty protocol is passed to every
// instance as -group-protocol.
func (r *Runner) runGroup(ctx context.Context, q *Quest, bin, runDir, protocol string) (bool, map[string]float64, error) {
	run := q.Run
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	os.Remove(ledgerPath)

	if run.Kind == "consumer" {
		if err := resetDatabase(ctx); err != nil {
			return false, nil, err
		}
	}
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return false, nil, err
	}
	defer done()
	// A fresh group, so committed offsets from an earlier run do not count.
	adm.DeleteGroups(ctx, run.Group)
	if protocol == "share" {
		if err := r.prepareShareGroup(ctx, run.Group); err != nil {
			return false, nil, err
		}
	}

	insts := newInstances(bin, r.Out, func(i int) []string {
		args := []string{
			"-brokers", strings.Join(r.Cluster.Brokers, ","),
			"-topic", run.Topic.Name,
			"-group", run.Group,
			"-instance", strconv.Itoa(i),
		}
		if protocol != "" {
			args = append(args, "-group-protocol", protocol)
		}
		if run.avro() {
			args = append(args, "-registry", RegistryURL)
		}
		if run.DLQ.Name != "" {
			args = append(args, "-dlq", run.DLQ.Name)
		}
		if run.Kind == "processor" {
			return append(args, "-output", run.Output.Name)
		}
		return append(args, "-db", DSN)
	})
	if run.FraudFailureRatio > 0 {
		insts.env = append(insts.env, fmt.Sprintf("%s=%g", envFraudFailureRatio, run.FraudFailureRatio))
	}
	if run.FraudCheckMs > 0 {
		insts.env = append(insts.env, fmt.Sprintf("%s=%d", envFraudCheckMs, run.FraudCheckMs))
	}
	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()

	r.printf("🎮 Running %d instance(s) in group %q; game servers send %d events at %.0f/s\n",
		run.Instances, run.Group, run.Events, run.Rate)
	// Members of an earlier run linger until their session times out, and
	// the group cannot be deleted while they do: only new members count.
	stale := groupMembers(ctx, adm, run.Group, protocol)
	for i := 0; i < run.Instances; i++ {
		if err := insts.Start(i); err != nil {
			return false, nil, err
		}
	}
	// Consumers in production are running before a peak arrives, and a JVM
	// takes seconds to start: the game servers and the chaos clock wait for
	// the group.
	r.waitForGroup(runCtx, adm, run.Group, protocol, stale, insts, run.Instances)
	start := time.Now()

	var maxLag atomic.Int64
	drained := make(chan time.Time, 1)
	sampler := &lagSampler{adm: adm, topic: run.Topic.Name, group: run.Group, share: protocol == "share"}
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
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), insts, board)
		}
	}()

	trafficErr := produceTraffic(runCtx, r.Cluster.Brokers, run.Topic.Name, run, board, ledgerPath)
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
	if protocol == "share" || run.DrainBy == "effects" {
		want, err := expectedEffects(ledgerPath)
		if err != nil {
			return false, nil, err
		}
		drained = make(chan time.Time, 1)
		go watchEffects(runCtx, want, drained)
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

	if err := r.recover(ctx, run); err != nil {
		return false, nil, err
	}

	refCtx, refCancel := context.WithTimeout(ctx, 2*time.Minute)
	defer refCancel()
	sli := map[string]float64{
		"completed":                   completed,
		"max_lag_records":             float64(maxLag.Load()),
		"drain_seconds":               drainSeconds,
		"max_partition_stall_seconds": sampler.maxStall().Seconds(),
	}
	if run.Kind == "processor" {
		if err := r.gradeOutput(refCtx, run, ledgerPath, sli); err != nil {
			return false, nil, err
		}
	} else if err := r.gradeEffects(refCtx, run, ledgerPath, sliOf(q.SLOs), sli); err != nil {
		return false, nil, err
	}
	r.printf("   max lag %d records · longest a partition waited with unread records: %.0fs\n",
		maxLag.Load(), sampler.maxStall().Seconds())
	return r.printSLOs(q, sli), sli, nil
}

func (r *Runner) gradeEffects(ctx context.Context, run *Run, ledgerPath string, slis map[string]bool, sli map[string]float64) error {
	r.printf("⚖️  Grading: comparing player_stats with the events in the topic\n")
	conn, err := pgx.Connect(ctx, DSN)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	decode, _, err := decoder(ctx, run, run.Topic.Name)
	if err != nil {
		return err
	}
	rep, err := referee.CheckEffects(ctx, r.Cluster.Brokers, run.Topic.Name, ledgerPath, decode, conn)
	if err != nil {
		return err
	}
	r.printf("\n   events %d · players %d · players with wrong stats %d\n", rep.Events, rep.Players, rep.WrongPlayers)
	for _, s := range rep.Sample {
		r.printf("   e.g. %s\n", s)
	}
	sli["missing_effects"] = float64(rep.MissingEffects)
	sli["duplicate_effects"] = float64(rep.DuplicateEffects)
	if slis["dlq_missing"] || slis["dlq_extra"] {
		dl, err := referee.CheckDLQ(ctx, r.Cluster.Brokers, run.DLQ.Name, ledgerPath)
		if err != nil {
			return err
		}
		r.printf("   poison sent %d · dead letters in %s %d · poison missing %d · not poison %d\n",
			dl.Poison, run.DLQ.Name, dl.Records, dl.Missing, dl.Extra)
		for _, s := range dl.Sample {
			r.printf("   e.g. %s\n", s)
		}
		sli["dlq_missing"] = float64(dl.Missing)
		sli["dlq_extra"] = float64(dl.Extra)
	}
	if slis["wrong_platform"] {
		pl, err := referee.CheckPlatform(ctx, rep.Platforms, conn)
		if err != nil {
			return err
		}
		r.printf("   players %d · players with a wrong platform %d\n", pl.Players, pl.Wrong)
		for _, s := range pl.Sample {
			r.printf("   e.g. %s\n", s)
		}
		sli["wrong_platform"] = float64(pl.Wrong)
	}
	if !slis["wrong_player_status"] {
		return nil
	}
	st, err := referee.CheckStatus(ctx, ledgerPath, conn)
	if err != nil {
		return err
	}
	r.printf("   players %d · players with a wrong status %d\n", st.Players, st.Wrong)
	for _, s := range st.Sample {
		r.printf("   e.g. %s\n", s)
	}
	sli["wrong_player_status"] = float64(st.Wrong)
	return nil
}

// gradeOutput compares the processor's output topic, read with
// read_committed, with the events in the ledger it should hold.
func (r *Runner) gradeOutput(ctx context.Context, run *Run, ledgerPath string, sli map[string]float64) error {
	what := "purchases"
	keep := func(row ledger.Row) bool { return row.EventType == string(sim.Purchase) }
	if run.OutputEvents == "all" {
		what, keep = "events", nil
	}
	r.printf("⚖️  Grading: comparing %s (read_committed) with the %s sent\n", run.Output.Name, what)
	decode, _, err := decoder(ctx, run, run.Output.Name)
	if err != nil {
		return err
	}
	if run.OutputSchemaVersion > 0 {
		if err := r.gradeConversions(ctx, run, decode, sli); err != nil {
			return err
		}
	}
	rep, err := referee.CheckTopic(ctx, r.Cluster.Brokers, run.Output.Name, ledgerPath, keep, decode)
	if err != nil {
		return err
	}
	r.printf("\n   purchases sent %d · committed records in %s %d · lost %d · duplicates %d · not purchases %d\n",
		rep.Expected, run.Output.Name, rep.Records, rep.Lost, rep.Duplicates, rep.Unknown+rep.Unparseable)
	if len(rep.LostSample) > 0 {
		r.printf("   lost, e.g.: %s\n", strings.Join(rep.LostSample, ", "))
	}
	sli["lost_events"] = float64(rep.Lost)
	sli["duplicate_events"] = float64(rep.Duplicates)
	sli["unexpected_records"] = float64(rep.Unknown + rep.Unparseable)
	return nil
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

// runTraffic produces traffic into a topic the learner configured while
// chaos runs, then checks that every acknowledged event survived.
func (r *Runner) runTraffic(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	os.Remove(ledgerPath)

	// The topic is the learner's and may hold records from earlier quests and
	// attempts; grade only what this attempt writes.
	from, err := r.Cluster.EndOffsets(ctx, run.Topic.Name)
	if err != nil {
		return false, nil, err
	}
	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	r.printf("🎮 Payment servers send %d events at %.0f/s into %s (acks=all, retrying until acknowledged)\n",
		run.Events, run.Rate, run.Topic.Name)
	start := time.Now()
	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), nil, board)
		}
	}()
	trafficErr := produceTraffic(runCtx, r.Cluster.Brokers, run.Topic.Name, run, board, ledgerPath)
	completed := 1.0
	if trafficErr != nil || runCtx.Err() != nil {
		r.printf("⏰ Traffic did not finish within %s: %v\n", run.Timeout.Duration, trafficErr)
		completed = 0
	} else {
		r.printf("📤 All %d events acknowledged after %s\n", run.Events, time.Since(start).Round(100*time.Millisecond))
	}
	cancel()
	<-chaosDone
	if err := r.Cluster.SignalBrokers(context.WithoutCancel(ctx), "CONT", r.Cluster.nodes()); err != nil {
		return false, nil, err
	}

	if err := r.recover(ctx, run); err != nil {
		return false, nil, err
	}
	r.printf("⚖️  Grading: every acknowledged event must still be in %s\n", run.Topic.Name)
	refCtx, refCancel := context.WithTimeout(ctx, 2*time.Minute)
	defer refCancel()
	rep, err := referee.CheckTopicFrom(refCtx, r.Cluster.Brokers, run.Topic.Name, ledgerPath, nil, from, nil)
	if err != nil {
		return false, nil, err
	}
	r.printf("\n   acknowledged %d · lost %d · duplicates %d\n", rep.Expected, rep.Lost, rep.Duplicates)
	if len(rep.LostSample) > 0 {
		r.printf("   lost, e.g.: %s\n", strings.Join(rep.LostSample, ", "))
	}
	rep.SLI["completed"] = completed
	return r.printSLOs(q, rep.SLI), rep.SLI, nil
}

// gradeConversions checks that every output record was written with the
// run's output schema version and carries the same amount as its input
// event. SLI: wrong_conversions.
func (r *Runner) gradeConversions(ctx context.Context, run *Run, decodeOut referee.Decode, sli map[string]float64) error {
	decodeIn, _, err := decoder(ctx, run, run.Topic.Name)
	if err != nil {
		return err
	}
	amounts := map[string]int64{}
	err = referee.ReadTopic(ctx, r.Cluster.Brokers, run.Topic.Name, func(rec *kgo.Record) {
		if ev, err := decodeIn(ctx, rec.Value); err == nil {
			amounts[ev.EventID] = ev.Amount
		}
	})
	if err != nil {
		return err
	}
	wrong := 0
	var sample []string
	err = referee.ReadTopic(ctx, r.Cluster.Brokers, run.Output.Name, func(rec *kgo.Record) {
		ev, err := decodeOut(ctx, rec.Value)
		if err != nil {
			return // counted as unexpected records
		}
		in, ok := amounts[ev.EventID]
		if ok && ev.SchemaVersion == run.OutputSchemaVersion && ev.Amount == in {
			return
		}
		wrong++
		if len(sample) < 3 {
			sample = append(sample, fmt.Sprintf("%s: schema v%d, amount %d (input: %d)", ev.EventID, ev.SchemaVersion, ev.Amount, in))
		}
	})
	if err != nil {
		return err
	}
	r.printf("   records not converted to v%d correctly: %d\n", run.OutputSchemaVersion, wrong)
	for _, s := range sample {
		r.printf("   e.g. %s\n", s)
	}
	sli["wrong_conversions"] = float64(wrong)
	return nil
}

// groupJoinTimeout bounds how long the game servers wait for the instances
// to join their group.
const groupJoinTimeout = 60 * time.Second

// waitForGroup waits until n members not in stale are in the group, or every
// instance has exited, or groupJoinTimeout passes; the run goes on either way.
func (r *Runner) waitForGroup(ctx context.Context, adm *kadm.Client, group, protocol string, stale map[string]bool, insts *instances, n int) {
	r.printf("⏳ Waiting for %d instance(s) to join group %q\n", n, group)
	begin := time.Now()
	for {
		joined := 0
		for id := range groupMembers(ctx, adm, group, protocol) {
			if !stale[id] {
				joined++
			}
		}
		switch {
		case joined >= n:
			r.printf("🚦 %d/%d joined after %s; the game starts\n", joined, n, time.Since(begin).Round(100*time.Millisecond))
			return
		case insts.running() == 0, time.Since(begin) > groupJoinTimeout:
			r.printf("⚠️  Only %d/%d instance(s) joined; the game starts anyway\n", joined, n)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// groupMembers returns the member IDs of a share group, or of a consumer
// group with either protocol (a classic group only once it is stable).
func groupMembers(ctx context.Context, adm *kadm.Client, group, protocol string) map[string]bool {
	ids := map[string]bool{}
	if protocol == "share" {
		gs, err := adm.DescribeShareGroups(ctx, group)
		if g, ok := gs[group]; err == nil && ok && g.Err == nil {
			for _, m := range g.Members {
				ids[m.MemberID] = true
			}
		}
		return ids
	}
	if gs, err := adm.DescribeGroups(ctx, group); err == nil {
		if g, ok := gs[group]; ok && g.Err == nil && g.State == "Stable" {
			for _, m := range g.Members {
				ids[m.MemberID] = true
			}
		}
	}
	if gs, err := adm.DescribeConsumerGroups(ctx, group); err == nil {
		if g, ok := gs[group]; ok && g.Err == nil {
			for _, m := range g.Members {
				ids[m.MemberID] = true
			}
		}
	}
	return ids
}
