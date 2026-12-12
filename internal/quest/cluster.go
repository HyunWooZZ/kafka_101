package quest

import (
	"context"
	"errors"
	"fmt"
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

// WaitWarm waits until every broker answers acks=all writes quickly. A broker
// that just restarted (for example after a boss fight) is registered and in
// the ISR well before it replicates at full speed, and acks=all waits for the
// slowest in-sync replica, so the next quest would inherit the slowdown.
func (c *Cluster) WaitWarm(ctx context.Context, timeout time.Duration) error {
	const (
		perRound = 30
		maxAck   = 300 * time.Millisecond
		goodRuns = 3
	)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	adm, done, err := c.admin()
	if err != nil {
		return err
	}
	two := "2"
	resp, err := adm.CreateTopic(ctx, int32(c.Nodes), int16(c.Nodes), map[string]*string{"min.insync.replicas": &two}, probeTopic)
	done()
	if err == nil {
		err = resp.Err
	}
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create %s: %w", probeTopic, err)
	}
	if err := c.WaitHealthy(ctx, probeTopic, timeout); err != nil {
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
		return c.WaitHealthy(ctx, t.Name, 30*time.Second)
	}
}

// KillLeader force-deletes the pod of the broker that leads the most
// partitions of topic, so it disappears without a controlled shutdown, like
// a crashed machine. Strimzi then recreates it.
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
	pod := c.pod(node)
	if err := c.kubectl(ctx, "delete", "pod", pod, "--grace-period=0", "--force", "--wait=false"); err != nil {
		return "", err
	}
	return fmt.Sprintf("broker %d (pod %s) killed, leader of %d/%d partitions", node, pod, led[node], len(t.Partitions)), nil
}
