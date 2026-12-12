package quest

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"kafka101/internal/chaos"
	"kafka101/internal/gen"
	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/internal/sink"
)

// produceTraffic plays the game servers for consumer-side quests: it writes
// events to the topic reliably (idempotent, acks=all) and records every
// acknowledged one in the ledger.
func produceTraffic(ctx context.Context, brokers []string, topic string, run *Run, ledgerPath string) error {
	d := chaos.Dials{Rate: run.Rate, SchemaVersion: 1, DuplicateRatio: run.DuplicateRatio}
	board, err := chaos.NewBoard(d)
	if err != nil {
		return err
	}
	k, err := sink.NewKafka(brokers, topic)
	if err != nil {
		return err
	}
	lw, err := ledger.Open(ledgerPath)
	if err != nil {
		k.Close()
		return err
	}
	g := gen.New(sim.NewWorld(run.Seed, 10000, 8), board, k, lw)
	g.Run(ctx, run.Events)
	cerr := k.Close() // waits for every ack, so the ledger is complete
	if err := lw.Close(); err != nil {
		return err
	}
	if st := g.Stats.View(); st.Failed > 0 {
		return fmt.Errorf("traffic generator failed to write %d events", st.Failed)
	}
	return cerr
}

// lagSampler tracks a consumer group's lag: the records in the topic that the
// group has not committed yet.
type lagSampler struct {
	adm   *kadm.Client
	topic string
	group string
}

func (s *lagSampler) lag(ctx context.Context) (int64, error) {
	ends, err := s.adm.ListEndOffsets(ctx, s.topic)
	if err != nil {
		return 0, err
	}
	committed, err := s.adm.FetchOffsets(ctx, s.group)
	if err != nil {
		return 0, err
	}
	var total int64
	ends.Each(func(o kadm.ListedOffset) {
		c, ok := committed.Lookup(s.topic, o.Partition)
		start := int64(0)
		if ok && c.Err == nil && c.At >= 0 {
			start = c.At
		}
		total += max(o.Offset-start, 0)
	})
	return total, nil
}

// watch samples lag every second until ctx is done, keeping the maximum, and
// reports on drained (non-blocking) each time the lag is zero.
func (s *lagSampler) watch(ctx context.Context, maxLag *atomic.Int64, drained chan<- time.Time) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			l, err := s.lag(ctx)
			if err != nil {
				continue
			}
			if l > maxLag.Load() {
				maxLag.Store(l)
			}
			if l == 0 {
				select {
				case drained <- now:
				default:
				}
			}
		}
	}
}
