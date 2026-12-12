package main

// This file is given: it is the L6 decoder. You do not need to change it.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/sr"
)

// gameEvent is a game event as schema v2 describes it.
type gameEvent struct {
	EventID   string    `avro:"event_id"`
	EventType string    `avro:"event_type"`
	PlayerID  string    `avro:"player_id"`
	ServerID  string    `avro:"server_id"`
	SessionID string    `avro:"session_id"`
	EventTime time.Time `avro:"event_time"`
	MatchID   *string   `avro:"match_id"`
	Result    *string   `avro:"result"`
	ItemID    *string   `avro:"item_id"`
	Amount    int64     `avro:"amount"`
	Platform  string    `avro:"platform"`
}

// errPoison marks a record that no retry can fix.
var errPoison = errors.New("unreadable record")

// decoder reads the Confluent wire format into schema v2's shape, caching
// resolved schemas by ID and waiting out registry outages.
type decoder struct {
	reg    *sr.Client
	reader avro.Schema

	mu       sync.Mutex
	resolved map[int]avro.Schema
}

func newDecoder(registry, readerSchema string) (*decoder, error) {
	reader, err := avro.ParseWithCache(readerSchema, "", &avro.SchemaCache{})
	if err != nil {
		return nil, err
	}
	reg, err := sr.NewClient(sr.URLs(registry))
	if err != nil {
		return nil, err
	}
	return &decoder{reg: reg, reader: reader, resolved: map[int]avro.Schema{}}, nil
}

// decode returns an error wrapping errPoison for records that can never be
// read, and waits (retrying) while the registry is unreachable.
func (d *decoder) decode(ctx context.Context, value []byte) (gameEvent, error) {
	if len(value) < 5 || value[0] != 0 {
		return gameEvent{}, fmt.Errorf("%w: no magic byte", errPoison)
	}
	s, err := d.schema(ctx, int(binary.BigEndian.Uint32(value[1:5])))
	if err != nil {
		return gameEvent{}, err
	}
	var ev gameEvent
	if err := avro.Unmarshal(s, value[5:], &ev); err != nil {
		return gameEvent{}, fmt.Errorf("%w: %v", errPoison, err)
	}
	return ev, nil
}

func (d *decoder) schema(ctx context.Context, id int) (avro.Schema, error) {
	d.mu.Lock()
	s, ok := d.resolved[id]
	d.mu.Unlock()
	if ok {
		return s, nil
	}
	backoff := 100 * time.Millisecond
	for {
		ss, err := d.reg.SchemaByID(ctx, id)
		var re *sr.ResponseError
		switch {
		case err == nil:
			writer, err := avro.ParseWithCache(ss.Schema, "", &avro.SchemaCache{})
			if err != nil {
				return nil, fmt.Errorf("%w: schema %d: %v", errPoison, id, err)
			}
			s, err := avro.NewSchemaCompatibility().Resolve(d.reader, writer)
			if err != nil {
				return nil, fmt.Errorf("%w: schema %d cannot be read as v2: %v", errPoison, id, err)
			}
			d.mu.Lock()
			d.resolved[id] = s
			d.mu.Unlock()
			return s, nil
		case errors.As(err, &re) && re.StatusCode == http.StatusNotFound:
			return nil, fmt.Errorf("%w: schema %d does not exist", errPoison, id)
		case ctx.Err() != nil:
			return nil, ctx.Err()
		}
		log.Printf("schema %d: %v; retrying in %s", id, err, backoff)
		time.Sleep(backoff)
		backoff = min(2*backoff, 2*time.Second)
	}
}
