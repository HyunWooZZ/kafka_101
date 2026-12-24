package quest

// Act 5's scaling quests (run kind "rebalance", L17): the studio adds a
// fourth broker or takes it away again, and the learner's KafkaRebalance
// (Cruise Control through Strimzi) moves the replicas while the game runs.

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"gopkg.in/yaml.v3"

	"kafka101/internal/referee"
)

// newBroker is the node ID broker 4 gets (k8s/cruise-control-patch.json and
// the broker pool's next-node-ids).
const newBroker int32 = 4

// RebalanceSLINames are the SLIs of scaling quests.
var RebalanceSLINames = []string{"new_broker_share", "broker_removed", "rebalance_seconds"}

func (r *Runner) runRebalance(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	path := filepath.Join(r.Root, run.Rebalance)
	name, ok, err := r.readRebalance(path)
	if !ok || err != nil {
		return false, nil, err
	}
	adding := run.Brokers == 4
	if adding {
		// Start from three brokers, as the studio did.
		if err := r.resetToThreeBrokers(ctx); err != nil {
			return false, nil, err
		}
	} else if err := r.scaleBrokers(ctx, 4); err != nil {
		return false, nil, err
	}
	if ok, err := r.prepareTopics(ctx, run); !ok || err != nil {
		return false, nil, err
	}
	if !adding {
		// Broker 4 carries a share of the topic, as after L17-2.
		if err := r.spreadOntoNewBroker(ctx, run.Topic); err != nil {
			return false, nil, err
		}
	}

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	trafficCtx, stopTraffic := context.WithCancel(ctx)
	defer stopTraffic()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		run := *run
		run.Events = 1 << 40
		produceTraffic(trafficCtx, r.Cluster.Brokers, run.Topic.Name, &run, board, ledgerPath)
	}()
	r.printf("🎮 Game servers send %.0f events/s into %s while the cluster changes\n", run.Rate, run.Topic.Name)

	if adding {
		r.printf("➕ Traffic tripled: adding broker %d\n", newBroker)
		if err := r.scaleBrokers(ctx, 4); err != nil {
			return false, nil, err
		}
	} else {
		r.printf("➖ The event is over: broker %d is to go\n", newBroker)
	}
	start := time.Now()
	move := r.rebalance
	if !adding {
		move = r.emptyNewBroker
	}
	rebalanced, why := move(ctx, path, name, run.RebalanceTimeout.Duration)
	took := time.Since(start)
	if rebalanced {
		r.printf("✅ KafkaRebalance %s finished in %s\n", name, took.Round(time.Second))
	} else {
		r.printf("❌ KafkaRebalance %s: %s\n", name, why)
		took = run.RebalanceTimeout.Duration
	}

	sli := map[string]float64{"completed": 1, "rebalance_seconds": took.Seconds()}
	if !rebalanced {
		sli["completed"] = 0
	}
	if adding {
		share, err := r.replicaShare(ctx, newBroker)
		if err != nil {
			return false, nil, err
		}
		sli["new_broker_share"] = share
		r.printf("   broker %d holds %.0f%% of all replicas (an even share of four brokers is 25%%)\n", newBroker, share*100)
	} else {
		removed := r.scaleDownFourth(ctx)
		sli["broker_removed"] = 0
		if removed {
			sli["broker_removed"] = 1
		}
	}
	time.Sleep(3 * time.Second)
	stopTraffic()
	wg.Wait()
	if err := r.recover(ctx, run); err != nil {
		return false, nil, err
	}

	r.printf("⚖️  Grading: %s against the game servers' events\n", run.Topic.Name)
	rep, err := referee.CheckTopic(ctx, r.Cluster.Brokers, run.Topic.Name, ledgerPath, nil, referee.JSON)
	if err != nil {
		return false, nil, err
	}
	for k, v := range rep.SLI {
		sli[k] = v
	}
	r.printf("\n   events %d · lost %d · duplicates %d · produce p99 %.0f ms\n\n",
		rep.Expected, rep.Lost, rep.Duplicates, rep.SLI["latency_p99_ms"])
	return r.printSLOs(q, sli), sli, nil
}

// readRebalance checks the learner's file before anything changes.
func (r *Runner) readRebalance(path string) (string, bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", false, err
	}
	var f struct {
		Kind     string `yaml:"kind"`
		Metadata struct {
			Name   string            `yaml:"name"`
			Labels map[string]string `yaml:"labels"`
		} `yaml:"metadata"`
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		r.printf("❌ %s is not valid YAML: %v\n", rel(r.Root, path), err)
		return "", false, nil
	}
	if f.Kind != "KafkaRebalance" || f.Metadata.Name == "" || f.Metadata.Labels["strimzi.io/cluster"] != "studio" {
		r.printf("❌ %s must hold one KafkaRebalance with a name and the label strimzi.io/cluster: studio\n", rel(r.Root, path))
		return "", false, nil
	}
	return f.Metadata.Name, true, nil
}

func (r *Runner) kubectlOut(ctx context.Context, args ...string) string {
	out, _ := exec.CommandContext(ctx, "kubectl", append([]string{"-n", r.Cluster.Namespace}, args...)...).Output()
	return strings.TrimSpace(string(out))
}

// rebalance applies a KafkaRebalance and walks it through Strimzi's states:
// it approves the proposal (unless the file auto-approves) and waits until
// the replicas have moved.
func (r *Runner) rebalance(ctx context.Context, path, name string, timeout time.Duration) (bool, string) {
	r.clearRebalances(ctx)
	r.printf("⚖️  Applying %s (Cruise Control builds a proposal, then moves replicas)\n", rel(r.Root, path))
	if err := r.Cluster.kubectl(ctx, "apply", "-f", path); err != nil {
		return false, err.Error()
	}
	deadline := time.Now().Add(timeout)
	last := ""
	for time.Now().Before(deadline) {
		state := r.rebalanceState(ctx, name)
		if state != last && state != "" {
			r.printf("   %s: %s\n", name, state)
			last = state
		}
		switch state {
		case "ProposalReady":
			summary := r.kubectlOut(ctx, "get", "kafkarebalance", name, "-o", "jsonpath={.status.optimizationResult.numReplicaMovements}")
			r.printf("   proposal: %s replica movements; approving\n", orNone(summary))
			r.Cluster.kubectl(ctx, "annotate", "kafkarebalance", name, "strimzi.io/rebalance=approve", "--overwrite")
		case "Ready":
			return true, ""
		case "NotReady", "Stopped":
			msg := r.kubectlOut(ctx, "get", "kafkarebalance", name, "-o", "jsonpath={.status.conditions[*].message}")
			// Cruise Control refreshes its cluster metadata about once a
			// minute, and Strimzi adds a new broker to its capacity file a
			// while after the broker joins: until both happened, it does
			// not know the broker. Ask for a new proposal until it does.
			if state == "NotReady" && (strings.Contains(msg, "brokers specified don't exist") || strings.Contains(msg, "BrokerCapacityInfo")) {
				r.printf("   Cruise Control does not know the new broker yet; asking again in 15 s\n")
				time.Sleep(15 * time.Second)
				r.Cluster.kubectl(ctx, "annotate", "kafkarebalance", name, "strimzi.io/rebalance=refresh", "--overwrite")
				last = ""
				break
			}
			return false, fmt.Sprintf("%s: %s", state, orNone(msg))
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err().Error()
		case <-time.After(5 * time.Second):
		}
	}
	// Giving up must also stop Cruise Control, or its execution goes on and
	// the next rebalance is refused while it runs.
	r.clearRebalances(ctx)
	return false, fmt.Sprintf("not done after %s (state %s)", timeout, orNone(last))
}

// emptyNewBroker runs a rebalance that should move every replica off broker 4,
// and runs it once more if a few stayed. Cruise Control plans with the
// partitions it has load samples for (min.valid.partition.ratio is 0.5 in the
// lab), and quest has just recreated the topic: a correct rebalance can miss
// some partitions, and Strimzi then keeps the broker. A rebalance that leaves
// many replicas there has the wrong mode, and gets no second try.
func (r *Runner) emptyNewBroker(ctx context.Context, path, name string, timeout time.Duration) (bool, string) {
	deadline := time.Now().Add(timeout)
	before, err := r.replicasOn(ctx, newBroker)
	if err != nil {
		return false, err.Error()
	}
	ok, why := r.rebalance(ctx, path, name, timeout)
	if !ok {
		return ok, why
	}
	left, err := r.replicasOn(ctx, newBroker)
	if err != nil {
		return false, err.Error()
	}
	if !missedAFew(before, left) {
		return true, ""
	}
	r.printf("🔁 %d of %d replicas are still on broker %d: Cruise Control planned before it knew every partition. Running it once more\n",
		left, before, newBroker)
	return r.rebalance(ctx, path, name, time.Until(deadline))
}

// missedAFew reports whether a rebalance off a broker left so few of its
// replicas behind that the plan was incomplete rather than wrong.
func missedAFew(before, left int) bool { return left > 0 && left*4 < before }

// rebalanceState is the KafkaRebalance's state: the type of its true
// condition other than Warning (Strimzi reports both, as "Rebalancing
// Warning").
func (r *Runner) rebalanceState(ctx context.Context, name string) string {
	types := r.kubectlOut(ctx, "get", "kafkarebalance", name, "-o", `jsonpath={.status.conditions[?(@.status=="True")].type}`)
	for _, t := range strings.Fields(types) {
		if t != "Warning" {
			return t
		}
	}
	return ""
}

// clearRebalances stops every KafkaRebalance that is still moving replicas
// and deletes them all: deleting alone leaves Cruise Control's execution
// running.
func (r *Runner) clearRebalances(ctx context.Context) {
	names := strings.Fields(r.kubectlOut(ctx, "get", "kafkarebalance", "-o", `jsonpath={.items[*].metadata.name}`))
	stopping := false
	for _, n := range names {
		if r.rebalanceState(ctx, n) == "Rebalancing" {
			r.printf("🧹 Stopping KafkaRebalance %s, which is still moving replicas\n", n)
			r.Cluster.kubectl(ctx, "annotate", "kafkarebalance", n, "strimzi.io/rebalance=stop", "--overwrite")
			stopping = true
		}
	}
	if stopping {
		waitFor(ctx, 3*time.Minute, func() (bool, error) {
			for _, n := range names {
				if r.rebalanceState(ctx, n) == "Rebalancing" {
					return false, nil
				}
			}
			return true, nil
		})
	}
	if len(names) > 0 {
		r.Cluster.kubectl(ctx, "delete", "kafkarebalance", "--all", "--wait")
	}
}

// scaleBrokers sets the broker pool's size and waits until the cluster
// metadata lists that many brokers.
func (r *Runner) scaleBrokers(ctx context.Context, n int) error {
	if err := r.Cluster.kubectl(ctx, "patch", "kafkanodepool", "broker", "--type=merge",
		"-p", fmt.Sprintf(`{"spec":{"replicas":%d}}`, n)); err != nil {
		return err
	}
	return waitFor(ctx, 10*time.Minute, func() (bool, error) {
		ids, err := r.brokerIDs(ctx)
		return err == nil && len(ids) == n, nil
	})
}

func (r *Runner) brokerIDs(ctx context.Context) ([]int32, error) {
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return nil, err
	}
	defer done()
	m, err := adm.BrokerMetadata(ctx)
	if err != nil {
		return nil, err
	}
	return m.Brokers.NodeIDs(), nil
}

// scaleDownFourth asks Strimzi to remove broker 4. Strimzi refuses while
// the broker still holds replicas: then the pool goes back to four.
func (r *Runner) scaleDownFourth(ctx context.Context) bool {
	r.printf("➖ Scaling the broker pool down to 3\n")
	// Conditions carry second-resolution times; anything from this second
	// on is Strimzi's answer to this scale-down, not to an earlier one.
	asked := time.Now().Truncate(time.Second)
	r.Cluster.kubectl(ctx, "patch", "kafkanodepool", "broker", "--type=merge", "-p", `{"spec":{"replicas":3}}`)
	refused := ""
	err := waitFor(ctx, 4*time.Minute, func() (bool, error) {
		if ids, err := r.brokerIDs(ctx); err == nil && len(ids) == 3 {
			return true, nil
		}
		refused = r.scaleDownRefusal(ctx, asked)
		return refused != "", nil
	})
	if err == nil && refused == "" {
		r.printf("✅ Broker %d is gone\n", newBroker)
		return true
	}
	msg := refused
	if msg == "" {
		msg = r.kubectlOut(ctx, "get", "kafka", "studio", "-o", `jsonpath={.status.conditions[?(@.type=="Warning")].message}`)
	}
	r.printf("❌ Broker %d is still there: %s\n", newBroker, orNone(msg))
	r.Cluster.kubectl(ctx, "patch", "kafkanodepool", "broker", "--type=merge", "-p", `{"spec":{"replicas":4}}`)
	return false
}

// scaleDownRefusal returns Strimzi's warning if it reverted a scale-down
// at or after asked: it does so at once when the broker still has replicas.
func (r *Runner) scaleDownRefusal(ctx context.Context, asked time.Time) string {
	out := r.kubectlOut(ctx, "get", "kafka", "studio", "-o", `jsonpath={range .status.conditions[?(@.type=="Warning")]}{.lastTransitionTime}{"\t"}{.message}{"\n"}{end}`)
	for _, line := range strings.Split(out, "\n") {
		at, msg, ok := strings.Cut(line, "\t")
		if !ok || !strings.Contains(msg, "Reverting scale-down") {
			continue
		}
		if t, err := time.Parse(time.RFC3339, at); err == nil && !t.Before(asked) {
			return msg
		}
	}
	return ""
}

// resetToThreeBrokers empties and removes broker 4 if an earlier attempt
// left it, with quest's own KafkaRebalance.
func (r *Runner) resetToThreeBrokers(ctx context.Context) error {
	ids, err := r.brokerIDs(ctx)
	if err != nil {
		return err
	}
	if len(ids) <= 3 {
		return nil
	}
	r.printf("🧹 Removing broker %d from an earlier attempt (quest's own rebalance)\n", newBroker)
	f, err := os.CreateTemp("", "quest-rebalance-*.yaml")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	fmt.Fprintf(f, `apiVersion: kafka.strimzi.io/v1
kind: KafkaRebalance
metadata:
  name: quest-reset
  labels:
    strimzi.io/cluster: studio
spec:
  mode: remove-brokers
  brokers: [%d]
`, newBroker)
	f.Close()
	if ok, why := r.emptyNewBroker(ctx, f.Name(), "quest-reset", 15*time.Minute); !ok {
		return fmt.Errorf("empty broker %d: %s", newBroker, why)
	}
	if !r.scaleDownFourth(ctx) {
		return fmt.Errorf("broker %d did not go", newBroker)
	}
	return nil
}

// spreadOntoNewBroker moves one replica of every other partition onto
// broker 4, so that it carries data before quest asks to remove it.
func (r *Runner) spreadOntoNewBroker(ctx context.Context, t TopicSpec) error {
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return err
	}
	defer done()
	topics, err := adm.ListTopics(ctx, t.Name)
	if err != nil {
		return err
	}
	var req kadm.AlterPartitionAssignmentsReq
	for _, p := range topics[t.Name].Partitions {
		if p.Partition%2 == 1 || len(p.Replicas) == 0 {
			continue
		}
		replicas := append([]int32{}, p.Replicas...)
		replicas[len(replicas)-1] = newBroker
		req.Assign(t.Name, p.Partition, replicas)
	}
	if _, err := adm.AlterPartitionAssignments(ctx, req); err != nil {
		return fmt.Errorf("move replicas onto broker %d: %w", newBroker, err)
	}
	return waitFor(ctx, 3*time.Minute, func() (bool, error) {
		moving, err := adm.ListPartitionReassignments(ctx, topics.TopicsSet())
		if err != nil || len(moving) > 0 {
			return false, nil
		}
		share, err := r.replicaShare(ctx, newBroker)
		return err == nil && share > 0, nil
	})
}

// replicaShare is broker's share of all partition replicas in the cluster.
func (r *Runner) replicaShare(ctx context.Context, broker int32) (float64, error) {
	on, total, err := r.countReplicas(ctx, broker)
	if err != nil || total == 0 {
		return 0, err
	}
	return float64(on) / float64(total), nil
}

func (r *Runner) replicasOn(ctx context.Context, broker int32) (int, error) {
	on, _, err := r.countReplicas(ctx, broker)
	return on, err
}

// countReplicas counts the partition replicas on broker and in the cluster.
func (r *Runner) countReplicas(ctx context.Context, broker int32) (on, total int, err error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(r.Cluster.Brokers...))
	if err != nil {
		return 0, 0, err
	}
	defer cl.Close()
	m, err := kadm.NewClient(cl).Metadata(ctx)
	if err != nil {
		return 0, 0, err
	}
	for _, t := range m.Topics {
		for _, p := range t.Partitions {
			for _, rep := range p.Replicas {
				total++
				if rep == broker {
					on++
				}
			}
		}
	}
	return on, total, nil
}
