package quest

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/referee"
)

// gradeConversions checks that every output record was written with the
// run's output schema version and carries the same amount as its input
// event. SLI: wrong_conversions.
func (r *Runner) gradeConversions(ctx context.Context, run *Run, decodeOut referee.Decode, sli map[string]float64) error {
	decodeIn, _, err := decoder(ctx, run, run.Topic.Name)
	if err != nil {
		return err
	}
	amounts := map[string]int64{}
	err = referee.ReadTopic(ctx, r.Cluster.Brokers, run.Topic.Name, func(rec *kgo.Record) {
		if ev, err := decodeIn(ctx, rec.Value); err == nil {
			amounts[ev.EventID] = ev.Amount
		}
	})
	if err != nil {
		return err
	}
	wrong := 0
	var sample []string
	err = referee.ReadTopic(ctx, r.Cluster.Brokers, run.Output.Name, func(rec *kgo.Record) {
		ev, err := decodeOut(ctx, rec.Value)
		if err != nil {
			return // counted as unexpected records
		}
		in, ok := amounts[ev.EventID]
		if ok && ev.SchemaVersion == run.OutputSchemaVersion && ev.Amount == in {
			return
		}
		wrong++
		if len(sample) < 3 {
			sample = append(sample, fmt.Sprintf("%s: schema v%d, amount %d (input: %d)", ev.EventID, ev.SchemaVersion, ev.Amount, in))
		}
	})
	if err != nil {
		return err
	}
	r.printf("   records not converted to v%d correctly: %d\n", run.OutputSchemaVersion, wrong)
	for _, s := range sample {
		r.printf("   e.g. %s\n", s)
	}
	sli["wrong_conversions"] = float64(wrong)
	return nil
}
