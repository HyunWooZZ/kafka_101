package quest

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"kafka101/internal/ledger"
	"kafka101/internal/sim"
)

// prepareShareGroup makes a share group start from the beginning of its
// topics. Share groups start at the latest offset by default, and the
// learner's instances may join after the first events were written.
func (r *Runner) prepareShareGroup(ctx context.Context, group string) error {
	if err := r.alterGroup(ctx, group, map[string]*string{"share.auto.offset.reset": kmsg.StringPtr("earliest")}); err != nil {
		return fmt.Errorf("set share.auto.offset.reset for %s: %w (are share groups enabled? `make status`)", group, err)
	}
	return nil
}

// alterGroup sets a group's configs; a nil value goes back to the default.
func (r *Runner) alterGroup(ctx context.Context, group string, configs map[string]*string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(r.Cluster.Brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()

	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	res := kmsg.NewIncrementalAlterConfigsRequestResource()
	res.ResourceType = kmsg.ConfigResourceTypeGroupConfig
	res.ResourceName = group
	for name, value := range configs {
		cfg := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
		cfg.Name, cfg.Value = name, value
		if value == nil {
			cfg.Op = kmsg.IncrementalAlterConfigOpDelete
		}
		res.Configs = append(res.Configs, cfg)
	}
	req.Resources = append(req.Resources, res)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return err
	}
	for _, rr := range resp.Resources {
		if err := kerr.ErrorForCode(rr.ErrorCode); err != nil {
			if rr.ErrorMessage != nil {
				return fmt.Errorf("%w: %s", err, *rr.ErrorMessage)
			}
			return err
		}
	}
	return nil
}

// The share group settings a broker's dead-letter queue has (KIP-1191).
const (
	groupDLQName = "errors.deadletterqueue.topic.name"
	groupDLQCopy = "errors.deadletterqueue.copy.record.enable"
)

// prepareBrokerDLQ sets up the learner's broker-side dead-letter queue: the
// group's settings, and the topic they name with the topic's settings. ok is
// false when the files do not add up (already reported).
func (r *Runner) prepareBrokerDLQ(ctx context.Context, run *Run) (topic string, ok bool, err error) {
	group, err := readProperties(filepath.Join(r.Root, run.BrokerDLQ.Group))
	if err != nil {
		return "", false, err
	}
	configs, err := readProperties(filepath.Join(r.Root, run.BrokerDLQ.Topic))
	if err != nil {
		return "", false, err
	}
	// What an earlier attempt set must not help this one.
	if err := r.alterGroup(ctx, run.Group, map[string]*string{groupDLQName: nil, groupDLQCopy: nil}); err != nil {
		return "", false, fmt.Errorf("reset the settings of group %s: %w", run.Group, err)
	}
	topic = group[groupDLQName]
	switch {
	case topic == "":
		r.printf("❌ %s names no topic: the broker would drop rejected records\n", run.BrokerDLQ.Group)
		return "", false, nil
	case topic == run.Topic.Name || strings.HasPrefix(topic, "_"):
		r.printf("❌ %s names %s, which is not a dead-letter topic\n", run.BrokerDLQ.Group, topic)
		return "", false, nil
	}
	r.printf("⚙️  Applying %s to share group %s, and creating %s with %s\n", run.BrokerDLQ.Group, run.Group, topic, run.BrokerDLQ.Topic)
	set := map[string]*string{}
	for k, v := range group {
		set[k] = &v
	}
	if err := r.alterGroup(ctx, run.Group, set); err != nil {
		r.printf("❌ The broker refused the group's settings: %v\n", err)
		return "", false, nil
	}
	spec := run.DLQ
	spec.Name, spec.Configs = topic, configs
	if err := r.Cluster.ResetTopic(ctx, spec); err != nil {
		r.printf("❌ %v\n", err)
		return "", false, nil
	}
	return topic, true, nil
}

// expectedEffects counts the effects player_stats must end up with: one per
// distinct purchase or match_end event that is not poison.
func expectedEffects(ledgerPath string) (int64, error) {
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return 0, err
	}
	seen := map[string]bool{}
	var n int64
	for _, row := range rows {
		if row.Kind == ledger.Poison || seen[row.EventID] {
			continue
		}
		seen[row.EventID] = true
		if row.EventType == string(sim.Purchase) || row.EventType == string(sim.MatchEnd) {
			n++
		}
	}
	return n, nil
}

// watchEffects reports on drained once player_stats holds at least want
// effects, checking every second until ctx is done. It is how quest knows a
// pipeline is done when offsets cannot tell: a share group, or work parked
// in a retry topic.
func watchEffects(ctx context.Context, want int64, drained chan<- time.Time) {
	conn, err := pgx.Connect(ctx, DSN)
	if err != nil {
		return
	}
	defer conn.Close(context.WithoutCancel(ctx))
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		var got int64
		err := conn.QueryRow(ctx, `SELECT coalesce(sum(purchases + matches), 0) FROM player_stats`).Scan(&got)
		if err == nil && got >= want {
			drained <- time.Now()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
