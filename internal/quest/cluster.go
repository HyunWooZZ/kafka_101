package quest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Cluster controls the Strimzi-managed Kafka cluster in the lab's k3s.
// Broker node N runs as the pod "<Name>-<Pool>-N".
type Cluster struct {
	Brokers   []string
	Namespace string
	Name      string
	Pool      string
	Nodes     int
	// Logf, if set, reports waits that a learner might otherwise mistake for a hang.
	Logf func(format string, a ...any)
}

func (c *Cluster) logf(format string, a ...any) {
	if c.Logf != nil {
		c.Logf(format, a...)
	}
}

func (c *Cluster) admin() (*kadm.Client, func(), error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...))
	if err != nil {
		return nil, nil, err
	}
	return kadm.NewClient(cl), cl.Close, nil
}

func (c *Cluster) kubectl(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "kubectl", append([]string{"-n", c.Namespace}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("kubectl %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return nil
}

// containerState fingerprints the Kafka container of pod: its ID and when it
// started running. Both change, or go empty, when the container dies.
func (c *Cluster) containerState(ctx context.Context, pod string) (string, error) {
	cmd := exec.CommandContext(ctx, "kubectl", "-n", c.Namespace, "get", "pod", pod, "-o",
		"jsonpath={.status.containerStatuses[0].containerID}|{.status.containerStatuses[0].state.running.startedAt}")
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("kubectl get pod %s: %w", pod, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func (c *Cluster) nodes() []int32 {
	ns := make([]int32, c.Nodes)
	for i := range ns {
		ns[i] = int32(i)
	}
	return ns
}

func (c *Cluster) pod(node int32) string {
	return fmt.Sprintf("%s-%s-%d", c.Name, c.Pool, node)
}

// WaitHealthy waits until every broker is registered and every partition of
// topic (if given) has a leader and a full ISR. Kubernetes restarts killed
// brokers on its own; this only waits for that to finish.
func (c *Cluster) WaitHealthy(ctx context.Context, topic string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	adm, done, err := c.admin()
	if err != nil {
		return err
	}
	defer done()
	for {
		ok, why := c.healthy(ctx, adm, topic)
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster not healthy after %s: %s (try `make status`)", timeout, why)
		case <-time.After(time.Second):
		}
	}
}

func (c *Cluster) healthy(ctx context.Context, adm *kadm.Client, topic string) (bool, string) {
	var topics []string
	if topic != "" {
		topics = []string{topic}
	}
	md, err := adm.Metadata(ctx, topics...)
	if err != nil {
		return false, err.Error()
	}
	if len(md.Brokers) < c.Nodes {
		return false, fmt.Sprintf("%d/%d brokers up", len(md.Brokers), c.Nodes)
	}
	if t, ok := md.Topics[topic]; ok && t.Err == nil {
		for _, p := range t.Partitions {
			if p.Leader < 0 || len(p.ISR) < len(p.Replicas) {
				return false, fmt.Sprintf("partition %d ISR %v of replicas %v", p.Partition, p.ISR, p.Replicas)
			}
		}
	}
	return true, ""
}

const probeTopic = "quest.probe"

// WaitWarm waits until every broker, as a partition leader, answers acks=all
// writes quickly. A broker that just restarted (for example after a boss
// fight) is registered and in the ISR seconds before it serves writes at full
// speed, and the next quest would otherwise inherit that slowdown.
func (c *Cluster) WaitWarm(ctx context.Context, timeout time.Duration) error {
	const (
		perRound = 30
		maxAck   = 300 * time.Millisecond
		goodRuns = 3
	)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Recreate the probe topic every time. A broker that crashed loses its
	// leaderships and does not get them back for minutes, so a long-lived
	// probe topic would never test it as a leader. A fresh topic spreads
	// leaders over all brokers, the same way the quest's own topic will.
	err := c.ResetTopic(ctx, TopicSpec{
		Name:              probeTopic,
		Partitions:        int32(c.Nodes),
		ReplicationFactor: int16(c.Nodes),
		Configs:           map[string]string{"min.insync.replicas": "2"},
	})
	if err != nil {
		return err
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(c.Brokers...),
		kgo.DefaultProduceTopic(probeTopic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		return err
	}
	defer cl.Close()

	start := time.Now()
	good := 0
	var slowest time.Duration
	for good < goodRuns {
		slowest = 0
		for i := 0; i < perRound; i++ {
			start := time.Now()
			r := &kgo.Record{Partition: int32(i % c.Nodes), Value: []byte("probe")}
			if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
				if ctx.Err() != nil {
					return fmt.Errorf("cluster still slow after %s: %w", timeout, err)
				}
				slowest = maxAck + 1
				continue
			}
			slowest = max(slowest, time.Since(start))
		}
		if slowest <= maxAck {
			good++
		} else {
			good = 0
		}
		if ctx.Err() != nil {
			return fmt.Errorf("cluster still slow after %s (slowest ack %s)", timeout, slowest)
		}
	}
	if waited := time.Since(start); waited > 2*time.Second {
		c.logf("⏳ Waited %s for every broker to serve acks=all writes at full speed\n", waited.Round(100*time.Millisecond))
	}
	return nil
}

// ResetTopic deletes the topic if it exists and creates it fresh.
func (c *Cluster) ResetTopic(ctx context.Context, t TopicSpec) error {
	adm, done, err := c.admin()
	if err != nil {
		return err
	}
	defer done()
	if _, err := adm.DeleteTopics(ctx, t.Name); err != nil {
		return err
	}
	configs := map[string]*string{}
	for k, v := range t.Configs {
		configs[k] = &v
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := adm.CreateTopic(ctx, t.Partitions, t.ReplicationFactor, configs, t.Name)
		if err == nil {
			err = resp.Err
		}
		// Deletion is asynchronous; retry until the old topic is gone.
		if errors.Is(err, kerr.TopicAlreadyExists) && time.Now().Before(deadline) {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if err != nil {
			return fmt.Errorf("create topic %s: %w", t.Name, err)
		}
		if err := c.WaitHealthy(ctx, t.Name, 30*time.Second); err != nil {
			return err
		}
		return c.waitReplicasOnDisk(ctx, adm, t.Name, 90*time.Second)
	}
}

// waitReplicasOnDisk waits until every replica of topic exists in its
// broker's log directory. The controller lists a new partition's replicas in
// the ISR immediately, but a broker that is still catching up on the KRaft
// metadata log (for example right after a restart) creates its replica
// seconds later, and acks=all writes stall until it does.
func (c *Cluster) waitReplicasOnDisk(ctx context.Context, adm *kadm.Client, topic string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	for {
		missing, err := c.missingReplicas(ctx, adm, topic)
		if err == nil && missing == "" {
			if waited := time.Since(start); waited > time.Second {
				c.logf("⏳ Waited %s for every broker to create its replicas (a restarted broker catches up on cluster metadata first)\n", waited.Round(100*time.Millisecond))
			}
			return nil
		}
		if err != nil {
			missing = err.Error()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("replicas of %s not ready after %s: %s", topic, timeout, missing)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (c *Cluster) missingReplicas(ctx context.Context, adm *kadm.Client, topic string) (string, error) {
	md, err := adm.Metadata(ctx, topic)
	if err != nil {
		return "", err
	}
	// Partitions must be listed explicitly: a topic with an empty partition
	// set is sent as "no partitions of this topic".
	set := kadm.TopicsSet{}
	for _, p := range md.Topics[topic].Partitions {
		set.Add(topic, p.Partition)
	}
	dirs, err := adm.DescribeAllLogDirs(ctx, set)
	if err != nil {
		return "", err
	}
	for _, p := range md.Topics[topic].Partitions {
		for _, b := range p.Replicas {
			if _, ok := dirs[b].LookupPartition(topic, p.Partition); !ok {
				return fmt.Sprintf("partition %d has no replica on broker %d yet", p.Partition, b), nil
			}
		}
	}
	return "", nil
}

// KillLeader crashes the broker that leads the most partitions of topic by
// SIGKILLing its JVM inside the pod. Deleting the pod alone would send
// SIGTERM, and Kafka would hand off leadership gracefully. After a SIGKILL
// nothing is handed over: the controller notices only when the broker's
// session times out.
//
// Once the JVM is dead, the pod is deleted too, so Strimzi creates a fresh
// one, like a crashed machine being replaced. Letting the kubelet restart the
// container instead would put it in CrashLoopBackOff, and every retry of a
// boss fight would wait longer for the broker to come back.
func (c *Cluster) KillLeader(ctx context.Context, topic string) (string, error) {
	adm, done, err := c.admin()
	if err != nil {
		return "", err
	}
	md, err := adm.Metadata(ctx, topic)
	done()
	if err != nil {
		return "", err
	}
	led := map[int32]int{}
	t := md.Topics[topic]
	for _, p := range t.Partitions {
		led[p.Leader]++
	}
	var node int32 = -1
	for id, n := range led {
		if node < 0 || n > led[node] || (n == led[node] && id < node) {
			node = id
		}
	}
	if node < 0 {
		return "", fmt.Errorf("topic %s has no leaders", topic)
	}
	if err := c.KillBroker(ctx, node); err != nil {
		return "", err
	}
	return fmt.Sprintf("broker %d crashed (JVM in pod %s SIGKILLed, pod replaced), leader of %d/%d partitions", node, c.pod(node), led[node], len(t.Partitions)), nil
}

// KillBroker crashes broker node the way KillLeader describes: SIGKILL its
// JVM, confirm the container died, then replace the pod. A broker killed this
// way shuts down uncleanly, so on restart the controller cannot trust that its
// log is complete (KIP-966 drops it from the eligible leader replicas).
func (c *Cluster) KillBroker(ctx context.Context, node int32) error {
	pod := c.pod(node)
	// "[k]afka.Kafka" matches the broker's main class but not this script's
	// own command line.
	const crash = `for p in /proc/[0-9]*; do if tr '\0' ' ' < "$p/cmdline" 2>/dev/null | grep -q '[k]afka.Kafka'; then kill -9 "${p#/proc/}"; fi; done`
	before, err := c.containerState(ctx, pod)
	if err != nil {
		return err
	}
	// The exec session may die with the container, so its error says nothing;
	// a change in the container's state is the proof that the broker crashed.
	execErr := c.kubectl(ctx, "exec", pod, "--", "bash", "-c", crash)
	deadline := time.Now().Add(15 * time.Second)
	for {
		after, err := c.containerState(ctx, pod)
		if err == nil && after != before {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("broker %d did not crash (exec: %v)", node, execErr)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return c.kubectl(ctx, "delete", "pod", pod, "--grace-period=0", "--force", "--wait=false")
}

// Components are the optional parts of the lab that `scripts/cluster.sh
// start` knows. Levels list the ones they use under `needs:`.
var Components = []string{"schema-registry"}

// RegistryURL is Schema Registry's NodePort (k8s/schema-registry.yaml).
const RegistryURL = "http://localhost:30081"

// DSN is the lab's PostgreSQL database (k8s/postgres.yaml), passed to
// consumer programs as -db.
const DSN = "postgres://studio:studio@localhost:30432/studio"

// KillRegistry crashes Schema Registry: its pod is deleted without a grace
// period, and the Deployment starts a new one. Until that one has read the
// _schemas topic back, every registry call fails.
// A forced delete only removes the pod object; the container lives on until
// the kubelet stops it, so KillRegistry returns once the registry has stopped
// answering.
func (c *Cluster) KillRegistry(ctx context.Context) error {
	if err := c.kubectl(ctx, "delete", "pod", "-l", "app=schema-registry", "--grace-period=0", "--force", "--wait=false"); err != nil {
		return err
	}
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(RegistryURL + "/subjects")
		if err != nil {
			return nil
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return errors.New("Schema Registry still answers 20s after its pod was deleted")
}

// SignalBrokers sends sig (STOP or CONT) to the JVM of each broker. A
// stopped broker is alive to Kubernetes but answers nobody, like a broker in
// a very long GC pause or behind a network partition: the controller fences
// it once its session times out. Keep freezes under ~25 s, or the pod's
// liveness probe restarts it.
func (c *Cluster) SignalBrokers(ctx context.Context, sig string, nodes []int32) error {
	script := fmt.Sprintf(`for p in /proc/[0-9]*; do if tr '\0' ' ' < "$p/cmdline" 2>/dev/null | grep -q '[k]afka.Kafka'; then kill -%s "${p#/proc/}"; fi; done`, sig)
	for _, n := range nodes {
		if err := c.kubectl(ctx, "exec", c.pod(n), "--", "bash", "-c", script); err != nil {
			return fmt.Errorf("broker %d: %w", n, err)
		}
	}
	return nil
}

// TopicState is what inspection quests look at.
type TopicState struct {
	Exists            bool
	Partitions        int
	MinReplicas       int // smallest replica count over all partitions
	Configs           map[string]string
	UnderReplicated   int
	ReassignmentInUse bool
}

// DescribeTopic reports a topic's layout and effective configs.
// AddPartitions grows topic to n partitions. Existing records stay where they
// are; producers send new records for a moved key to its new partition once
// they refresh metadata.
func (c *Cluster) AddPartitions(ctx context.Context, topic string, n int) error {
	adm, done, err := c.admin()
	if err != nil {
		return err
	}
	defer done()
	res, err := adm.UpdatePartitions(ctx, n, topic)
	if err != nil {
		return err
	}
	return res.Error()
}

// EndOffsets returns the next offset of every partition of topic.
func (c *Cluster) EndOffsets(ctx context.Context, topic string) (map[int32]int64, error) {
	adm, done, err := c.admin()
	if err != nil {
		return nil, err
	}
	defer done()
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	if err := ends.Error(); err != nil {
		return nil, err
	}
	out := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out, nil
}

func (c *Cluster) DescribeTopic(ctx context.Context, topic string) (TopicState, error) {
	adm, done, err := c.admin()
	if err != nil {
		return TopicState{}, err
	}
	defer done()
	md, err := adm.Metadata(ctx, topic)
	if err != nil {
		return TopicState{}, err
	}
	t, ok := md.Topics[topic]
	if !ok || t.Err != nil {
		return TopicState{}, nil
	}
	st := TopicState{Exists: true, Partitions: len(t.Partitions), Configs: map[string]string{}}
	for i, p := range t.Partitions {
		if i == 0 || len(p.Replicas) < st.MinReplicas {
			st.MinReplicas = len(p.Replicas)
		}
		if len(p.ISR) < len(p.Replicas) {
			st.UnderReplicated++
		}
	}
	rcs, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return st, err
	}
	for _, rc := range rcs {
		for _, cfg := range rc.Configs {
			if cfg.Value != nil {
				st.Configs[cfg.Key] = *cfg.Value
			}
		}
	}
	return st, nil
}
