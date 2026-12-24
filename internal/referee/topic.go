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
	"kafka101/internal/sim"
)

// Decode parses a record value into a game event.
type Decode func(ctx context.Context, value []byte) (sim.Event, error)

// JSON decodes Act 1's JSON events. A nil Decode means JSON.
func JSON(_ context.Context, value []byte) (sim.Event, error) {
	var ev sim.Event
	err := json.Unmarshal(value, &ev)
	return ev, err
}

func orJSON(d Decode) Decode {
	if d == nil {
		return JSON
	}
	return d
}

// Report holds raw counts plus the SLI values derived from them. SLI names
// are the keys quests use in their SLO definitions.
type Report struct {
	Expected    int      `json:"expected"`
	Records     int      `json:"records"`
	Lost        int      `json:"lost"`
	Duplicates  int      `json:"duplicates"`
	Unknown     int      `json:"unknown"`
	Unparseable int      `json:"unparseable"`
	LostSample  []string `json:"lost_sample,omitempty"`
	// SplitMatches counts the matches whose reader cannot rely on order: their
	// events are in different partitions, or the end is stored before the start.
	SplitMatches int                `json:"split_matches"`
	Partitions   []PartitionStats   `json:"partitions"`
	SLI          map[string]float64 `json:"sli"`
}

// SLINames lists every SLI a Report carries, for validating level files.
var SLINames = []string{
	"lost_events", "duplicate_events", "unparseable_events", "delivered_ratio",
	"latency_p50_ms", "latency_p99_ms", "latency_max_ms", "unexpected_records",
	"wrong_subject_records", "busiest_partition_share", "split_matches",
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

// CheckTopic reads topic from the beginning up to its current end, with
// read_committed isolation, and compares it with the ledger rows that keep
// accepts (all rows if keep is nil). Records whose event is not expected are
// counted as Unknown, records decode cannot parse as Unparseable. The topic
// should use LogAppendTime so record timestamps are the moment Kafka stored
// the record.
func CheckTopic(ctx context.Context, brokers []string, topic, ledgerPath string, keep func(ledger.Row) bool, decode Decode) (Report, error) {
	return CheckTopicFrom(ctx, brokers, topic, ledgerPath, keep, nil, decode)
}

// CheckTopicFrom is CheckTopic reading each partition from its offset in
// from, for topics that already held records before the ledger started.
func CheckTopicFrom(ctx context.Context, brokers []string, topic, ledgerPath string, keep func(ledger.Row) bool, from map[int32]int64, decode Decode) (Report, error) {
	decode = orJSON(decode)
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return Report{}, fmt.Errorf("read ledger: %w", err)
	}
	expected := make(map[string]time.Time, len(rows))
	for _, r := range rows {
		if keep == nil || keep(r) {
			expected[r.EventID] = r.EventTime
		}
	}

	adm, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return Report{}, err
	}
	md, err := kadm.NewClient(adm).Metadata(ctx, topic)
	adm.Close()
	if err != nil {
		return Report{}, fmt.Errorf("metadata: %w", err)
	}
	leaders := map[int32]int32{}
	for _, p := range md.Topics[topic].Partitions {
		leaders[p.Partition] = p.Leader
	}

	seen := make(map[string]int, len(expected))
	var latencies []float64
	perPart := map[int32][]float64{}
	perPartRecords := map[int32]int{}
	matches := map[string]*matchOrder{}
	rep := Report{Expected: len(expected)}
	err = ReadTopicFrom(ctx, brokers, topic, from, func(r *kgo.Record) {
		rep.Records++
		perPartRecords[r.Partition]++
		v, err := decode(ctx, r.Value)
		if err != nil || v.EventID == "" {
			rep.Unparseable++
			return
		}
		if _, ok := expected[v.EventID]; !ok {
			rep.Unknown++
			return
		}
		if v.MatchID != "" {
			if matches[v.MatchID] == nil {
				matches[v.MatchID] = &matchOrder{partition: r.Partition}
			}
			matches[v.MatchID].add(r.Partition, v.Type)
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
	if err != nil {
		return Report{}, err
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

	for _, m := range matches {
		if m.broken {
			rep.SplitMatches++
		}
	}
	busiest := 0
	for _, n := range perPartRecords {
		busiest = max(busiest, n)
	}
	busiestShare := 0.0
	if rep.Records > 0 {
		busiestShare = float64(busiest) / float64(rep.Records)
	}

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

		"busiest_partition_share": busiestShare,
		"split_matches":           float64(rep.SplitMatches),
	}
	return rep, nil
}

// matchOrder follows one match through the topic.
type matchOrder struct {
	partition int32
	ended     bool
	broken    bool
}

func (m *matchOrder) add(partition int32, t sim.EventType) {
	if partition != m.partition || (t == sim.MatchStart && m.ended) {
		m.broken = true
	}
	m.ended = m.ended || t == sim.MatchEnd
}

func percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	slices.Sort(xs)
	i := int(p*float64(len(xs))+0.5) - 1
	return xs[max(0, min(i, len(xs)-1))]
}
