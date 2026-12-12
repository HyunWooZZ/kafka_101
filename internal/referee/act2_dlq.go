package referee

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/ledger"
)

// DLQReport compares a dead-letter topic with the poison records in the
// ledger, matched by their exact bytes: a dead letter must carry the record
// as it arrived, so it can be inspected and replayed. A copy of a dead
// letter (written again after a crash) is fine: dead-letter topics are
// at-least-once like everything else.
type DLQReport struct {
	Poison  int // poison records the game servers sent
	Records int // records in the dead-letter topic
	Missing int // poison records not in the dead-letter topic
	Extra   int // dead letters that are not poison: good events lost to the DLQ
	Sample  []string
}

func CheckDLQ(ctx context.Context, brokers []string, topic, ledgerPath string) (DLQReport, error) {
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return DLQReport{}, fmt.Errorf("read ledger: %w", err)
	}
	poison := map[uint64]string{}
	for _, r := range rows {
		if r.Kind == ledger.Poison {
			poison[r.ValueHash] = r.EventID
		}
	}
	rep := DLQReport{Poison: len(poison)}
	seen := map[uint64]bool{}
	err = ReadTopic(ctx, brokers, topic, func(r *kgo.Record) {
		rep.Records++
		h := ledger.Hash(r.Value)
		if _, ok := poison[h]; !ok {
			rep.Extra++
			if len(rep.Sample) < 3 {
				rep.Sample = append(rep.Sample, fmt.Sprintf("dead letter at %d/%d is not poison", r.Partition, r.Offset))
			}
			return
		}
		seen[h] = true
	})
	if err != nil {
		return DLQReport{}, err
	}
	for h, id := range poison {
		if !seen[h] {
			rep.Missing++
			if len(rep.Sample) < 3 {
				rep.Sample = append(rep.Sample, fmt.Sprintf("poison event %s is not in %s", id, topic))
			}
		}
	}
	return rep, nil
}
