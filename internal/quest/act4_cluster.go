package quest

import "context"

// KillTaskManager crashes Flink's TaskManager (k8s/flink.yaml): its pod is
// deleted without a grace period, and the Deployment starts a new one. The
// JobManager restarts the tasks from the last completed checkpoint.
func (c *Cluster) KillTaskManager(ctx context.Context) error {
	return c.kubectl(ctx, "delete", "pod", "-l", "app=flink,component=taskmanager", "--grace-period=0", "--force", "--wait=false")
}

// hasChaos reports whether the quest's chaos includes action.
func (q *Quest) hasChaos(action string) bool {
	for _, s := range q.Chaos {
		if s.Action == action {
			return true
		}
	}
	return false
}
