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

// Cluster controls the Compose-managed Kafka cluster. Broker node N runs as
// the Compose service "kafka-N".
type Cluster struct {
	Root    string
	Brokers []string
	Nodes   int
}

func (c *Cluster) admin() (*kadm.Client, func(), error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...))
	if err != nil {
		return nil, nil, err
	}
	return kadm.NewClient(cl), cl.Close, nil
}

func (c *Cluster) compose(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	cmd.Dir = c.Root
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker compose %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return nil
}

func (c *Cluster) services() []string {
	s := make([]string, c.Nodes)
	for i := range s {
		s[i] = fmt.Sprintf("kafka-%d", i+1)
	}
	return s
}

// StartAll starts any stopped broker and waits until every broker is back
// and every partition of topic (if given) has a full ISR.
func (c *Cluster) StartAll(ctx context.Context, topic string) error {
	if err := c.compose(ctx, append([]string{"start"}, c.services()...)...); err != nil {
		return err
	}
	return c.waitHealthy(ctx, topic, 90*time.Second)
}

func (c *Cluster) waitHealthy(ctx context.Context, topic string, timeout time.Duration) error {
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
			return fmt.Errorf("cluster not healthy after %s: %s", timeout, why)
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
		return c.waitHealthy(ctx, t.Name, 30*time.Second)
	}
}

// KillLeader SIGKILLs the broker that leads the most partitions of topic,
// the way a crashed machine disappears, and returns a description.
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
	svc := fmt.Sprintf("kafka-%d", node)
	if err := c.compose(ctx, "kill", svc); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s killed (leader of %d/%d partitions)", svc, led[node], len(t.Partitions)), nil
}
