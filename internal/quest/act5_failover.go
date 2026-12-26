package quest

// Act 5's disaster recovery quests (run kind "failover", L19): the learner's
// MirrorMaker 2 copies the studio cluster to the DR cluster. quest runs the
// game and a live-ops consumer on the studio cluster, then loses the region:
// the consumer moves to the DR cluster with the same group and code.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"gopkg.in/yaml.v3"

	"kafka101/internal/referee"
)

// DRBrokers is the DR cluster from the dev container (k8s/dr.yaml).
var DRBrokers = []string{"localhost:30192"}

// FailoverSLINames are the SLIs of failover quests.
var FailoverSLINames = []string{"reprocessed_events", "skipped_events"}

func (r *Runner) runFailover(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	path := filepath.Join(r.Root, run.Mirror)
	name, ok, err := r.readMirror(path)
	if !ok || err != nil {
		return false, nil, err
	}
	if err := r.resetMirror(ctx, run); err != nil {
		return false, nil, err
	}
	if ok, err := r.prepareTopics(ctx, run); !ok || err != nil {
		return false, nil, err
	}

	// Whatever happens, do not leave MirrorMaker 2 copying until the next run.
	defer r.Cluster.kubectl(context.WithoutCancel(ctx), "delete", "kafkamirrormaker2", name, "--ignore-not-found", "--wait")
	r.printf("🪞 Applying %s and waiting for MirrorMaker 2\n", rel(r.Root, path))
	if err := r.Cluster.kubectl(ctx, "apply", "-f", path); err != nil {
		return false, nil, err
	}
	if err := r.Cluster.kubectl(ctx, "wait", "kafkamirrormaker2/"+name, "--for=condition=Ready", "--timeout=420s"); err != nil {
		msg := r.kubectlOut(ctx, "get", "kafkamirrormaker2", name, "-o", "jsonpath={.status.conditions[*].message}")
		r.printf("❌ MirrorMaker 2 %s is not ready: %s\n", name, orNone(msg))
		return false, map[string]float64{"completed": 0}, nil
	}

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	group := run.Group
	r.printf("🎮 Game servers send %d events at %.0f/s; live-ops (group %s) reads them at %.0f/s\n",
		run.Events, run.Rate, group, run.ConsumeRate)
	consumeCtx, stopConsumer := context.WithCancel(ctx)
	defer stopConsumer()
	var seen map[string]bool
	var consumeErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		seen, consumeErr = consumeGroup(consumeCtx, r.Cluster.Brokers, run.Topic.Name, group, run.ConsumeRate, nil)
	}()
	start := time.Now()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, step := range q.Chaos {
			select {
			case <-consumeCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(consumeCtx, run.Topic.Name, step, time.Since(start), nil, board)
		}
	}()
	if err := produceTraffic(ctx, r.Cluster.Brokers, run.Topic.Name, run, board, ledgerPath); err != nil {
		return false, nil, err
	}
	// Let live-ops catch up on what it had fetched, as a running service would.
	time.Sleep(2 * time.Second)
	stopConsumer()
	wg.Wait()
	if err := r.recover(ctx, run); err != nil {
		return false, nil, err
	}
	if consumeErr != nil {
		return false, nil, consumeErr
	}
	r.printf("🌋 The studio's region is gone: live-ops had processed %d events\n", len(seen))
	r.printf("⏳ The on-call engineer fails over after %s\n", run.FailoverAfter.Duration)
	select {
	case <-ctx.Done():
		return false, nil, ctx.Err()
	case <-time.After(run.FailoverAfter.Duration):
	}
	// From here on, only the DR cluster exists: MirrorMaker stops copying.
	r.Cluster.kubectl(ctx, "delete", "kafkamirrormaker2", name, "--wait")

	sli := map[string]float64{"completed": 1}
	topics, err := listTopics(ctx, DRBrokers)
	if err != nil {
		return false, nil, err
	}
	if !slices.Contains(topics, run.Topic.Name) {
		r.printf("❌ The DR cluster has no topic %s, so live-ops cannot start there. Its topics: %s\n",
			run.Topic.Name, orNone(strings.Join(topics, ", ")))
		sli["completed"] = 0
		return r.printSLOs(q, sli), sli, nil
	}

	r.printf("⚖️  Grading: the DR cluster's %s against the game servers' events\n", run.Topic.Name)
	rep, err := referee.CheckTopic(ctx, DRBrokers, run.Topic.Name, ledgerPath, nil, referee.JSON)
	if err != nil {
		return false, nil, err
	}
	sli["lost_events"] = float64(rep.Lost)

	ends := endOffsets(ctx, DRBrokers, run.Topic.Name)
	onDR, err := consumeGroup(ctx, DRBrokers, run.Topic.Name, "", 0, ends)
	if err != nil {
		return false, nil, err
	}
	r.printf("🔁 live-ops starts on the DR cluster with the same group (%s) and code\n", group)
	again, err := consumeGroup(ctx, DRBrokers, run.Topic.Name, group, 0, ends)
	if err != nil {
		return false, nil, err
	}
	reprocessed, skipped := 0, 0
	for id := range again {
		if seen[id] {
			reprocessed++
		}
	}
	for id := range onDR {
		if !seen[id] && !again[id] {
			skipped++
		}
	}
	sli["reprocessed_events"] = float64(reprocessed)
	sli["skipped_events"] = float64(skipped)
	r.printf("\n   events %d · missing on DR %d · processed again after failover %d · never processed %d\n\n",
		rep.Expected, rep.Lost, reprocessed, skipped)
	return r.printSLOs(q, sli), sli, nil
}

// readMirror checks the learner's file before anything changes.
func (r *Runner) readMirror(path string) (string, bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", false, err
	}
	var f struct {
		Kind     string `yaml:"kind"`
		Metadata struct {
			Name string `yaml:"name"`
		} `yaml:"metadata"`
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		r.printf("❌ %s is not valid YAML: %v\n", rel(r.Root, path), err)
		return "", false, nil
	}
	if f.Kind != "KafkaMirrorMaker2" || f.Metadata.Name == "" {
		r.printf("❌ %s must hold one KafkaMirrorMaker2 with a name\n", rel(r.Root, path))
		return "", false, nil
	}
	return f.Metadata.Name, true, nil
}

// resetMirror removes earlier attempts: MirrorMaker 2 itself, every topic
// and the group on the DR cluster, and MirrorMaker's topics and the group
// on the studio cluster. A MirrorMaker 2 pod that is still shutting down
// recreates its topics, so quest waits for the pods first and deletes
// again until the topics stay gone.
func (r *Runner) resetMirror(ctx context.Context, run *Run) error {
	r.printf("🧹 Removing MirrorMaker 2 and the DR cluster's topics from earlier attempts\n")
	r.Cluster.kubectl(ctx, "delete", "kafkamirrormaker2", "--all", "--wait")
	r.Cluster.kubectl(ctx, "wait", "--for=delete", "pod", "-l", "strimzi.io/kind=KafkaMirrorMaker2", "--timeout=180s")
	clusters := []struct {
		brokers []string
		drop    func(string) bool
	}{
		{DRBrokers, func(t string) bool { return !strings.HasPrefix(t, "__") }},
		// Also what a MirrorMaker 2 back to the studio leaves there
		// (active-active): copies prefixed "dr." and its internal topics.
		{r.Cluster.Brokers, func(t string) bool {
			return strings.HasPrefix(t, "mm2-") || t == "heartbeats" || strings.HasPrefix(t, "dr.") || strings.HasSuffix(t, ".internal")
		}},
	}
	var left []string
	err := waitFor(ctx, 3*time.Minute, func() (bool, error) {
		left = nil
		for _, c := range clusters {
			topics, err := listTopics(ctx, c.brokers)
			if err != nil {
				return false, nil
			}
			var drop []string
			for _, t := range topics {
				if c.drop(t) {
					drop = append(drop, t)
				}
			}
			if len(drop) == 0 {
				continue
			}
			left = append(left, drop...)
			cl, err := kgo.NewClient(kgo.SeedBrokers(c.brokers...))
			if err != nil {
				return false, err
			}
			kadm.NewClient(cl).DeleteTopics(ctx, drop...)
			cl.Close()
		}
		return len(left) == 0, nil
	})
	if err != nil {
		return fmt.Errorf("topics from earlier attempts do not go away (%s): %w", strings.Join(left, ", "), err)
	}
	for _, brokers := range [][]string{DRBrokers, r.Cluster.Brokers} {
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			return err
		}
		// A cluster without the group, or without any group yet (no
		// __consumer_offsets on a fresh DR cluster), has nothing to delete.
		_, err = kadm.NewClient(cl).DeleteGroups(ctx, run.Group)
		cl.Close()
		if err != nil && !errors.Is(err, kerr.GroupIDNotFound) && !errors.Is(err, kerr.CoordinatorNotAvailable) {
			return fmt.Errorf("reset group %s on %v: %w", run.Group, brokers, err)
		}
	}
	return nil
}

func listTopics(ctx context.Context, brokers []string) ([]string, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	td, err := kadm.NewClient(cl).ListTopics(ctx)
	if err != nil {
		return nil, err
	}
	return td.Names(), nil
}

func endOffsets(ctx context.Context, brokers []string, topic string) map[int32]int64 {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil
	}
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err != nil {
		return nil
	}
	out := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out
}

// consumeGroup is live-ops: a group consumer that starts from the earliest
// offset when the group has none, commits after every batch, and returns
// the events it processed. Without a group it reads every partition from
// the beginning and commits nothing. It reads at most rate events/s (0: as fast as it
// can) until ctx ends, or, with until, until every partition reaches its
// offset there.
func consumeGroup(ctx context.Context, brokers []string, topic, group string, rate float64, until map[int32]int64) (map[string]bool, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	}
	if group != "" {
		opts = append(opts, kgo.ConsumerGroup(group), kgo.DisableAutoCommit())
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	seen := map[string]bool{}
	next := map[int32]int64{}
	done := func() bool {
		if until == nil {
			return false
		}
		for p, end := range until {
			if end > 0 && next[p] < end {
				return false
			}
		}
		return true
	}
	idle := time.Now()
	for ctx.Err() == nil && !done() {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fs := cl.PollRecords(pollCtx, 200)
		cancel()
		n := 0
		fs.EachRecord(func(rec *kgo.Record) {
			var ev struct {
				EventID string `json:"event_id"`
			}
			if json.Unmarshal(rec.Value, &ev) == nil && ev.EventID != "" {
				seen[ev.EventID] = true
			}
			next[rec.Partition] = rec.Offset + 1
			n++
		})
		if n > 0 {
			idle = time.Now()
		}
		if n > 0 && group != "" {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			// A commit that fails (a coordinator moving) is retried with
			// the next batch, as a running service would.
			_ = cl.CommitUncommittedOffsets(commitCtx)
			cancel()
		} else if n == 0 && until != nil && time.Since(idle) > 10*time.Second {
			break
		}
		if rate > 0 && n > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(float64(n) / rate * float64(time.Second))):
			}
		}
	}
	return seen, nil
}
