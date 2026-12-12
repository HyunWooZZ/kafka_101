// Package referee measures what a learner's pipeline actually produced and
// turns it into SLIs. It never trusts the learner's own logs: the ledger says
// what should exist, the referee reads what does exist.
package referee

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/ledger"
)

// Report holds raw counts plus the SLI values derived from them. SLI names
// are the keys quests use in their SLO definitions.
type Report struct {
	Expected    int                `json:"expected"`
	Records     int                `json:"records"`
	Lost        int                `json:"lost"`
	Duplicates  int                `json:"duplicates"`
	Unknown     int                `json:"unknown"`
	Unparseable int                `json:"unparseable"`
	LostSample  []string           `json:"lost_sample,omitempty"`
	Partitions  []PartitionStats   `json:"partitions"`
	SLI         map[string]float64 `json:"sli"`
}

// SLINames lists every SLI a Report carries, for validating level files.
var SLINames = []string{
	"lost_events", "duplicate_events", "unparseable_events", "delivered_ratio",
	"latency_p50_ms", "latency_p99_ms", "latency_max_ms",
}

// PartitionStats shows where latency came from: a slow partition usually
// points at its leader broker.
type PartitionStats struct {
	Partition int32   `json:"partition"`
	Leader    int32   `json:"leader"`
	Records   int     `json:"records"`
	P99Ms     float64 `json:"p99_ms"`
	MaxMs     float64 `json:"max_ms"`
}

// CheckTopic reads topic from the beginning up to its current end and
// compares it with the ledger. The topic should use LogAppendTime so record
// timestamps are the moment Kafka stored the record.
func CheckTopic(ctx context.Context, brokers []string, topic, ledgerPath string) (Report, error) {
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return Report{}, fmt.Errorf("read ledger: %w", err)
	}
	expected := make(map[string]time.Time, len(rows))
	for _, r := range rows {
		expected[r.EventID] = r.EventTime
	}

	adm, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return Report{}, err
	}
	ka := kadm.NewClient(adm)
	ends, err := ka.ListEndOffsets(ctx, topic)
	if err != nil {
		adm.Close()
		return Report{}, fmt.Errorf("list end offsets: %w", err)
	}
	md, err := ka.Metadata(ctx, topic)
	adm.Close()
	if err != nil {
		return Report{}, fmt.Errorf("metadata: %w", err)
	}
	leaders := map[int32]int32{}
	for _, p := range md.Topics[topic].Partitions {
		leaders[p.Partition] = p.Leader
	}
	remaining := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Offset > 0 {
			remaining[o.Partition] = o.Offset
		}
	})

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return Report{}, err
	}
	defer cl.Close()

	seen := make(map[string]int, len(expected))
	var latencies []float64
	perPart := map[int32][]float64{}
	rep := Report{Expected: len(expected)}
	for len(remaining) > 0 {
		fs := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return Report{}, fmt.Errorf("reading %s: %w", topic, err)
		}
		fs.EachRecord(func(r *kgo.Record) {
			if end, ok := remaining[r.Partition]; ok && r.Offset >= end-1 {
				delete(remaining, r.Partition)
			}
			rep.Records++
			var v struct {
				EventID   string    `json:"event_id"`
				EventTime time.Time `json:"event_time"`
			}
			if json.Unmarshal(r.Value, &v) != nil || v.EventID == "" {
				rep.Unparseable++
				return
			}
			if _, ok := expected[v.EventID]; !ok {
				rep.Unknown++
				return
			}
			seen[v.EventID]++
			if seen[v.EventID] == 1 {
				ms := float64(r.Timestamp.Sub(v.EventTime).Milliseconds())
				latencies = append(latencies, ms)
				perPart[r.Partition] = append(perPart[r.Partition], ms)
			} else {
				rep.Duplicates++
			}
		})
	}

	for id := range expected {
		if seen[id] == 0 {
			rep.Lost++
			if len(rep.LostSample) < 5 {
				rep.LostSample = append(rep.LostSample, id)
			}
		}
	}
	slices.Sort(rep.LostSample)
	for p, ls := range perPart {
		rep.Partitions = append(rep.Partitions, PartitionStats{
			Partition: p, Leader: leaders[p], Records: len(ls),
			P99Ms: percentile(ls, 0.99), MaxMs: percentile(ls, 1),
		})
	}
	slices.SortFunc(rep.Partitions, func(a, b PartitionStats) int { return int(a.Partition - b.Partition) })

	delivered := 1.0
	if rep.Expected > 0 {
		delivered = float64(rep.Expected-rep.Lost) / float64(rep.Expected)
	}
	rep.SLI = map[string]float64{
		"lost_events":        float64(rep.Lost),
		"duplicate_events":   float64(rep.Duplicates),
		"unparseable_events": float64(rep.Unparseable),
		"delivered_ratio":    delivered,
		"latency_p50_ms":     percentile(latencies, 0.50),
		"latency_p99_ms":     percentile(latencies, 0.99),
		"latency_max_ms":     percentile(latencies, 1),
	}
	return rep, nil
}

func percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	slices.Sort(xs)
	i := int(p*float64(len(xs))+0.5) - 1
	return xs[max(0, min(i, len(xs)-1))]
}
