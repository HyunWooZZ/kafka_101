package quest

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"kafka101/internal/act2/schema"
	"kafka101/internal/chaos"
	"kafka101/internal/gen"
	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/internal/sink"
)

// newBoard holds the game servers' dials for one run; chaos steps turn them.
func newBoard(run *Run) (*chaos.Board, error) {
	return chaos.NewBoard(chaos.Dials{
		Rate:           run.Rate,
		SchemaVersion:  run.versions()[0],
		DuplicateRatio: run.DuplicateRatio,
		PoisonRatio:    run.PoisonRatio,
		OfflineRatio:   run.OfflineRatio,
		OfflineMaxDays: run.OfflineMaxDays,
		LateRatio:      run.LateRatio,
		LateMaxDelayMs: run.LateMaxDelayMs,
		HotKeyRatio:    run.HotKeyRatio,
		BotRatio:       run.BotRatio,
		AbuseRatio:     run.AbuseRatio,
	})
}

// produceTraffic plays the game servers for consumer-side quests: it writes
// events to the topic reliably (idempotent, acks=all) and records every
// acknowledged one in the ledger.
func produceTraffic(ctx context.Context, brokers []string, topic string, run *Run, board *chaos.Board, ledgerPath string) error {
	var enc gen.Encoding = gen.JSON{}
	if run.avro() {
		e, err := schema.NewEncoder(RegistryURL, schema.Subject(topic))
		if err != nil {
			return err
		}
		// Up front, so a registry outage later in the run does not stop the
		// game servers.
		if err := e.Register(ctx, run.versions()...); err != nil {
			return err
		}
		enc = e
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
	g.Encoding = enc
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
// group has not committed yet. It also measures stalls: how long a partition
// had unread records while its committed offset did not move, for example
// because its owner crashed or nobody was assigned to it yet.
type lagSampler struct {
	adm   *kadm.Client
	topic string
	group string
	// share reads a share group's start offsets (KIP-932) instead of
	// committed offsets: records before it are all done.
	share bool

	mu      sync.Mutex
	parts   map[int32]partitionProgress
	longest time.Duration
}

type partitionProgress struct {
	committed int64
	since     time.Time // when the partition last made progress or had no lag
}

// maxStall returns the longest stall seen so far.
func (s *lagSampler) maxStall() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.longest
}

func (s *lagSampler) lag(ctx context.Context) (int64, error) {
	ends, err := s.adm.ListEndOffsets(ctx, s.topic)
	if err != nil {
		return 0, err
	}
	committed, err := s.offsets(ctx)
	if err != nil {
		return 0, err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.parts == nil {
		s.parts = map[int32]partitionProgress{}
	}
	var total int64
	ends.Each(func(o kadm.ListedOffset) {
		start := committed[o.Partition]
		lag := max(o.Offset-start, 0)
		total += lag
		p, seen := s.parts[o.Partition]
		if !seen || lag == 0 || start != p.committed {
			p = partitionProgress{committed: start, since: now}
		}
		s.parts[o.Partition] = p
		s.longest = max(s.longest, now.Sub(p.since))
	})
	return total, nil
}

// offsets returns how far the group got in each partition of the topic.
func (s *lagSampler) offsets(ctx context.Context) (map[int32]int64, error) {
	out := map[int32]int64{}
	if s.share {
		described, err := s.adm.DescribeShareGroupOffsets(ctx, s.group)
		if err != nil {
			return nil, err
		}
		described[s.group].Offsets.Each(func(o kadm.ShareOffset) {
			if o.Topic == s.topic && o.Err == nil && o.StartOffset >= 0 {
				out[o.Partition] = o.StartOffset
			}
		})
		return out, nil
	}
	committed, err := s.adm.FetchOffsets(ctx, s.group)
	if err != nil {
		return nil, err
	}
	committed.Each(func(o kadm.OffsetResponse) {
		if o.Topic == s.topic && o.Err == nil && o.At >= 0 {
			out[o.Partition] = o.At
		}
	})
	return out, nil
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
