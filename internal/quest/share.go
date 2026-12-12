package quest

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/pkg/studio"
)

// prepareShareGroup makes a share group start from the beginning of its
// topics. Share groups start at the latest offset by default, and the
// learner's instances may join after the first events were written.
func (r *Runner) prepareShareGroup(ctx context.Context, group string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(r.Cluster.Brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()

	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	res := kmsg.NewIncrementalAlterConfigsRequestResource()
	res.ResourceType = kmsg.ConfigResourceTypeGroupConfig
	res.ResourceName = group
	cfg := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
	cfg.Name = "share.auto.offset.reset"
	cfg.Value = kmsg.StringPtr("earliest")
	res.Configs = append(res.Configs, cfg)
	req.Resources = append(req.Resources, res)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return fmt.Errorf("set share.auto.offset.reset for %s: %w", group, err)
	}
	for _, rr := range resp.Resources {
		if err := kerr.ErrorForCode(rr.ErrorCode); err != nil {
			return fmt.Errorf("set share.auto.offset.reset for %s: %w (are share groups enabled? `make status`)", group, err)
		}
	}
	return nil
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
	conn, err := pgx.Connect(ctx, studio.DSN)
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
