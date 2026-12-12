// Package sink delivers generated records somewhere: a Kafka topic, stdout,
// or nowhere (for measuring the generator itself).
package sink

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Ack reports where a record landed, or why it did not.
type Ack func(partition int32, offset int64, err error)

type Sink interface {
	// Send may block when the sink is saturated; that is the generator's
	// backpressure.
	Send(ctx context.Context, key, value []byte, ack Ack)
	// Close waits for in-flight records and their acks.
	Close() error
}

type Kafka struct{ cl *kgo.Client }

func NewKafka(brokers []string, topic string) (*Kafka, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.ClientID("loggen"),
		// The generator must be reliable itself, or the ledger would not be
		// ground truth: idempotent (franz-go default) + acks=all.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		// Refresh metadata every 2 s (the default is 5 min), so the game
		// servers start writing to new partitions soon after they are added.
		kgo.MetadataMinAge(time.Second),
		kgo.MetadataMaxAge(2*time.Second),
	)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.Ping(ctx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("cannot reach brokers %v: %w", brokers, err)
	}
	return &Kafka{cl: cl}, nil
}

func (k *Kafka) Send(ctx context.Context, key, value []byte, ack Ack) {
	k.cl.Produce(ctx, &kgo.Record{Key: key, Value: value}, func(r *kgo.Record, err error) {
		ack(r.Partition, r.Offset, err)
	})
}

func (k *Kafka) Close() error {
	err := k.cl.Flush(context.Background())
	k.cl.Close()
	return err
}

// Stdout writes "key<TAB>value" lines and acks with a running line number.
type Stdout struct {
	mu sync.Mutex
	w  *bufio.Writer
	n  int64
}

func NewStdout() *Stdout { return &Stdout{w: bufio.NewWriter(os.Stdout)} }

func (s *Stdout) Send(_ context.Context, key, value []byte, ack Ack) {
	s.mu.Lock()
	s.w.Write(key)
	s.w.WriteByte('\t')
	s.w.Write(value)
	s.w.WriteByte('\n')
	off := s.n
	s.n++
	s.mu.Unlock()
	ack(0, off, nil)
}

func (s *Stdout) Close() error { return s.w.Flush() }

// Null drops records and acks immediately.
type Null struct{ n int64 }

func (s *Null) Send(_ context.Context, _, _ []byte, ack Ack) {
	ack(0, s.n, nil)
	s.n++
}

func (s *Null) Close() error { return nil }
