package quest

// Act 5's storage quests (run kind "storage", L18): the learner's KafkaTopic
// decides where game.events lives. The SLA asks for a long retention on
// little broker disk, which only tiered storage gives without losing events.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gopkg.in/yaml.v3"

	"kafka101/internal/referee"
)

// StorageSLINames are the SLIs of storage quests.
var StorageSLINames = []string{"local_ratio", "retention_days"}

// earliestLocal is ListOffsets' timestamp for the first offset still on the
// broker's own disk (KIP-1005); earlier offsets are in remote storage only.
const earliestLocal = -4

func (r *Runner) runStorage(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := *q.Run
	path := filepath.Join(r.Root, run.TopicFile)
	topic, ok, err := r.readKafkaTopic(path, run.Topic.Name)
	if !ok || err != nil {
		return false, nil, err
	}
	run.Topic = topic
	if ok, err := r.prepareTopics(ctx, &run); !ok || err != nil {
		return false, nil, err
	}

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	board, err := newBoard(&run)
	if err != nil {
		return false, nil, err
	}
	r.printf("🎮 Game servers send %d events at %.0f/s into %s\n", run.Events, run.Rate, run.Topic.Name)
	runCtx, cancel := context.WithCancel(ctx)
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), nil, board)
		}
	}()
	trafficErr := produceTraffic(runCtx, r.Cluster.Brokers, run.Topic.Name, &run, board, ledgerPath)
	cancel()
	wg.Wait()
	if trafficErr != nil {
		return false, nil, trafficErr
	}
	if err := r.recover(ctx, &run); err != nil {
		return false, nil, err
	}

	r.printf("⏳ Waiting %s for the brokers to move closed segments to remote storage\n", run.Settle.Duration)
	select {
	case <-ctx.Done():
		return false, nil, ctx.Err()
	case <-time.After(run.Settle.Duration):
	}
	local, err := r.localRatio(ctx, run.Topic.Name)
	if err != nil {
		return false, nil, err
	}
	days, err := r.retentionDays(ctx, run.Topic.Name)
	if err != nil {
		return false, nil, err
	}
	r.printf("   records still on the brokers' disks: %.0f%% · retention: %s\n", local*100, daysText(days))

	r.printf("⚖️  Grading: reading %s from the beginning (old segments come from remote storage)\n", run.Topic.Name)
	refCtx, refCancel := context.WithTimeout(ctx, 3*time.Minute)
	defer refCancel()
	rep, err := referee.CheckTopic(refCtx, r.Cluster.Brokers, run.Topic.Name, ledgerPath, nil, referee.JSON)
	if err != nil {
		return false, nil, err
	}
	sli := rep.SLI
	sli["completed"] = 1
	sli["local_ratio"] = local
	sli["retention_days"] = days
	r.printf("\n   events %d · read back %d · lost %d · duplicates %d\n\n", rep.Expected, rep.Records, rep.Lost, rep.Duplicates)
	return r.printSLOs(q, sli), sli, nil
}

// readKafkaTopic reads the learner's KafkaTopic into a topic spec. quest
// creates the topic itself (as it does for every quest), from this file.
func (r *Runner) readKafkaTopic(path, want string) (TopicSpec, bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return TopicSpec{}, false, err
	}
	var f struct {
		Kind     string `yaml:"kind"`
		Metadata struct {
			Name string `yaml:"name"`
		} `yaml:"metadata"`
		Spec struct {
			TopicName  string         `yaml:"topicName"`
			Partitions int32          `yaml:"partitions"`
			Replicas   int16          `yaml:"replicas"`
			Config     map[string]any `yaml:"config"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		r.printf("❌ %s is not valid YAML: %v\n", rel(r.Root, path), err)
		return TopicSpec{}, false, nil
	}
	name := f.Spec.TopicName
	if name == "" {
		name = f.Metadata.Name
	}
	if f.Kind != "KafkaTopic" || name != want || f.Spec.Partitions < 1 || f.Spec.Replicas < 1 {
		r.printf("❌ %s must hold one KafkaTopic named %s with partitions and replicas\n", rel(r.Root, path), want)
		return TopicSpec{}, false, nil
	}
	t := TopicSpec{Name: name, Partitions: f.Spec.Partitions, ReplicationFactor: f.Spec.Replicas, Configs: map[string]string{}}
	for k, v := range f.Spec.Config {
		t.Configs[k] = fmt.Sprint(v)
	}
	// Grading reads the moment each record was stored.
	t.Configs["message.timestamp.type"] = "LogAppendTime"
	return t, true, nil
}

// localRatio is the share of the topic's records that are still on the
// leaders' local disks rather than only in remote storage.
func (r *Runner) localRatio(ctx context.Context, topic string) (float64, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(r.Cluster.Brokers...))
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	req := kmsg.NewPtrListOffsetsRequest()
	rt := kmsg.NewListOffsetsRequestTopic()
	rt.Topic = topic
	ends.Each(func(o kadm.ListedOffset) {
		p := kmsg.NewListOffsetsRequestTopicPartition()
		p.Partition = o.Partition
		p.Timestamp = earliestLocal
		rt.Partitions = append(rt.Partitions, p)
	})
	req.Topics = append(req.Topics, rt)
	local := map[int32]int64{}
	for _, shard := range cl.RequestSharded(ctx, req) {
		if shard.Err != nil {
			return 0, fmt.Errorf("list earliest local offsets: %w", shard.Err)
		}
		for _, t := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode == 0 {
					local[p.Partition] = p.Offset
				}
			}
		}
	}
	var all, onDisk int64
	ends.Each(func(e kadm.ListedOffset) {
		s, _ := starts.Lookup(topic, e.Partition)
		l, ok := local[e.Partition]
		if !ok || l < s.Offset {
			l = s.Offset
		}
		all += e.Offset - s.Offset
		onDisk += e.Offset - l
	})
	if all == 0 {
		return 0, nil
	}
	return float64(onDisk) / float64(all), nil
}

// retentionDays is how long the topic keeps records (retention.ms), in
// days; -1 means forever.
func (r *Runner) retentionDays(ctx context.Context, topic string) (float64, error) {
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return 0, err
	}
	defer done()
	rcs, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return 0, err
	}
	rc, err := rcs.On(topic, nil)
	if err != nil {
		return 0, err
	}
	for _, c := range rc.Configs {
		if c.Key == "retention.ms" {
			ms, err := strconv.ParseFloat(c.MaybeValue(), 64)
			if err != nil {
				return 0, err
			}
			if ms < 0 {
				return 1e6, nil
			}
			return ms / float64(24*time.Hour/time.Millisecond), nil
		}
	}
	return 0, fmt.Errorf("%s has no retention.ms", topic)
}

func daysText(d float64) string {
	if d >= 1e6 {
		return "forever"
	}
	return fmt.Sprintf("%.1f days", d)
}
