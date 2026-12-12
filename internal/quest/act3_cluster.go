package quest

import (
	"context"
	"fmt"
)

// KillConnect crashes the Kafka Connect worker (k8s/connect.yaml): its pod
// is deleted without a grace period, so tasks stop without committing, and
// Strimzi starts a new one.
func (c *Cluster) KillConnect(ctx context.Context) error {
	return c.kubectl(ctx, "delete", "pod", "-l", "strimzi.io/cluster=lake,strimzi.io/kind=KafkaConnect", "--grace-period=0", "--force", "--wait=false")
}

// SetConnectorState sets a KafkaConnector's spec.state (running, paused, or
// stopped); Strimzi passes it on to the worker.
func (c *Cluster) SetConnectorState(ctx context.Context, connector, state string) error {
	return c.kubectl(ctx, "patch", "kafkaconnector", connector, "--type=merge", "-p", fmt.Sprintf(`{"spec":{"state":%q}}`, state))
}
