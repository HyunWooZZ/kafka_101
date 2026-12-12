package quest

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// InspectSLINames lists the SLIs inspection quests can use.
var InspectSLINames = []string{
	"partitions", "replication_factor", "keyed_records", "unkeyed_records",
	"answer_partition_correct", "answer_events_correct",
	"min_insync_replicas", "unclean_leader_election", "under_replicated_partitions",
}

// inspect grades a quest by looking at the cluster. prepared reports that the
// quest just set up data for the learner, which is not a failed attempt.
func (r *Runner) inspect(ctx context.Context, l *Level, q *Quest) (passed, prepared bool, sli map[string]float64, err error) {
	in := q.Inspect
	runDir := filepath.Join(r.Root, ".quest", "runs", q.ID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return false, false, nil, err
	}
	if err := r.Cluster.WaitHealthy(ctx, "", 3*time.Minute); err != nil {
		return false, false, nil, err
	}
	switch in.Kind {
	case "topic_setup":
		sli, err = r.inspectTopicSetup(ctx, in)
	case "player_location":
		sli, prepared, err = r.inspectPlayerLocation(ctx, l, in, runDir)
	case "fix_topic":
		sli, prepared, err = r.inspectFixTopic(ctx, in, runDir)
	case "compatibility_gate":
		sli, err = r.inspectCompatibilityGate(ctx, in)
	default:
		err = fmt.Errorf("unknown inspect kind %q", in.Kind)
	}
	if err != nil || prepared {
		return false, prepared, nil, err
	}
	sli["completed"] = 1 // the inspection itself ran to the end
	return r.printSLOs(q, sli), false, sli, nil
}
