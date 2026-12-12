package quest

import (
	"bytes"
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/referee"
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

// connectOffsetsTopic is where the KafkaConnect cluster "lake" keeps source
// connectors' offsets (offsetStorageTopic in k8s/connect.yaml).
const connectOffsetsTopic = "connect-lake-offsets"

// ClearSourceOffsets deletes a source connector's offsets, the way Kafka
// Connect's own offset reset does: a tombstone for every key of the
// connector, with the same key bytes and partition. Only for a connector
// that is not running; the worker reads the topic to its end before a new
// task starts.
func (c *Cluster) ClearSourceOffsets(ctx context.Context, connector string) error {
	return clearSourceOffsets(ctx, c.Brokers, connectOffsetsTopic, connector)
}

func clearSourceOffsets(ctx context.Context, brokers []string, topic, connector string) error {
	prefix := []byte(fmt.Sprintf("[%q,", connector))
	keys := map[string]int32{}
	err := referee.ReadTopic(ctx, brokers, topic, func(rec *kgo.Record) {
		if bytes.HasPrefix(rec.Key, prefix) {
			if rec.Value == nil {
				delete(keys, string(rec.Key))
			} else {
				keys[string(rec.Key)] = rec.Partition
			}
		}
	})
	if err != nil || len(keys) == 0 {
		return err
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		return err
	}
	defer cl.Close()
	for k, p := range keys {
		rec := &kgo.Record{Topic: topic, Key: []byte(k), Partition: p}
		if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
			return fmt.Errorf("clear offsets of %s: %w", connector, err)
		}
	}
	return nil
}
