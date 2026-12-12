// Package schema encodes game events as Avro in the Confluent wire format
// (magic byte 0, a 4-byte schema ID, then the Avro body) and decodes them
// again, looking writer schemas up in Schema Registry by ID.
package schema

import (
	"context"
	"embed"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/sr"

	"kafka101/internal/sim"
)

//go:embed avsc/*.avsc
var files embed.FS

// Versions are the game event schemas the generator can write.
const Versions = 3

// Text returns the Avro schema of game events at version v (1 to Versions).
func Text(v int) (string, error) {
	if v < 1 || v > Versions {
		return "", fmt.Errorf("no game event schema version %d", v)
	}
	b, err := files.ReadFile(fmt.Sprintf("avsc/game_event_v%d.avsc", v))
	return string(b), err
}

// Subject is the TopicNameStrategy subject for record values of topic.
func Subject(topic string) string { return topic + "-value" }

// MicrosPerCent converts v1/v2 amounts (cents) to v3 amount_micros.
const MicrosPerCent = 10_000

// event is the Go shape of every schema version. Fields a version lacks are
// skipped when encoding and keep their zero value when decoding.
type event struct {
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
	Price     *price    `avro:"price"`
}

type price struct {
	AmountMicros int64  `avro:"amount_micros"`
	Currency     string `avro:"currency"`
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func value(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func fromSim(ev sim.Event, v int) event {
	e := event{
		EventID: ev.EventID, EventType: string(ev.Type), PlayerID: ev.PlayerID, ServerID: ev.ServerID,
		SessionID: ev.SessionID, EventTime: ev.EventTime, MatchID: optional(ev.MatchID),
		Result: optional(ev.Result), ItemID: optional(ev.ItemID), Amount: ev.Amount, Platform: ev.Platform,
	}
	if v >= 3 && ev.Type == sim.Purchase {
		e.Price = &price{AmountMicros: ev.Amount * MicrosPerCent, Currency: "USD"}
	}
	return e
}

func (e event) sim(v int) sim.Event {
	ev := sim.Event{
		EventID: e.EventID, SchemaVersion: v, Type: sim.EventType(e.EventType), PlayerID: e.PlayerID,
		ServerID: e.ServerID, SessionID: e.SessionID, EventTime: e.EventTime.UTC(), MatchID: value(e.MatchID),
		Result: value(e.Result), ItemID: value(e.ItemID), Amount: e.Amount, Platform: e.Platform,
	}
	if e.Price != nil {
		ev.Amount = e.Price.AmountMicros / MicrosPerCent
	}
	return ev
}

// parse parses an Avro schema with its own cache: every version is named
// studio.GameEvent, and a shared cache would hand back the first one parsed.
func parse(text string) (avro.Schema, error) {
	return avro.ParseWithCache(text, "", &avro.SchemaCache{})
}

// Encoder writes game events for one subject, registering each schema
// version the first time it is used (like auto.register.schemas in
// Confluent's serializers), or up front with Register.
type Encoder struct {
	reg     *sr.Client
	subject string

	mu      sync.Mutex
	ids     map[int]int
	schemas map[int]avro.Schema
}

func NewEncoder(registryURL, subject string) (*Encoder, error) {
	reg, err := sr.NewClient(sr.URLs(registryURL))
	if err != nil {
		return nil, err
	}
	return &Encoder{reg: reg, subject: subject, ids: map[int]int{}, schemas: map[int]avro.Schema{}}, nil
}

// Register registers schema versions now, so that later encoding never
// waits for (or fails on) the registry.
func (e *Encoder) Register(ctx context.Context, versions ...int) error {
	for _, v := range versions {
		if _, _, err := e.schema(ctx, v); err != nil {
			return err
		}
	}
	return nil
}

func (e *Encoder) schema(ctx context.Context, v int) (int, avro.Schema, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if id, ok := e.ids[v]; ok {
		return id, e.schemas[v], nil
	}
	text, err := Text(v)
	if err != nil {
		return 0, nil, err
	}
	s, err := parse(text)
	if err != nil {
		return 0, nil, err
	}
	ss, err := e.reg.CreateSchema(ctx, e.subject, sr.Schema{Schema: text, Type: sr.TypeAvro})
	if err != nil {
		return 0, nil, fmt.Errorf("register schema v%d under %s: %w", v, e.subject, err)
	}
	e.ids[v], e.schemas[v] = ss.ID, s
	return ss.ID, s, nil
}

// Encode writes ev with schema version v.
func (e *Encoder) Encode(ev sim.Event, v int) ([]byte, error) {
	id, s, err := e.schema(context.Background(), v)
	if err != nil {
		return nil, err
	}
	return encode(id, s, fromSim(ev, v))
}

func encode(id int, s avro.Schema, e event) ([]byte, error) {
	body, err := avro.Marshal(s, e)
	if err != nil {
		return nil, err
	}
	b := make([]byte, 5, 5+len(body))
	binary.BigEndian.PutUint32(b[1:], uint32(id))
	return append(b, body...), nil
}

// UnknownID is the schema ID that poison records claim; no registry in the
// lab gets anywhere near it.
const UnknownID = 1 << 30

// Poison returns a record that a careful consumer must not apply: its
// magic byte is wrong, its schema ID does not exist, or it is a valid
// record of a purchase with a negative amount, which only a check of the
// values catches.
func (e *Encoder) Poison(rng *rand.Rand, ev sim.Event, v int) (b []byte, err error) {
	id, s, err := e.schema(context.Background(), v)
	if err != nil {
		return nil, err
	}
	kind := rng.Intn(3)
	if kind == 2 && ev.Type != sim.Purchase {
		kind = rng.Intn(2)
	}
	switch kind {
	case 0:
		b, err = encode(id, s, fromSim(ev, v))
		if err == nil {
			b[0] = 0xff
		}
		return b, err
	case 1:
		return encode(UnknownID, s, fromSim(ev, v))
	}
	ev.Amount = -ev.Amount
	return encode(id, s, fromSim(ev, v))
}

// ErrNotAvro means a record does not start with the Confluent magic byte.
var ErrNotAvro = errors.New("not in the Confluent wire format (magic byte is not 0)")

// Decoder reads game events of any schema version, fetching each writer
// schema from the registry once and caching it by ID.
type Decoder struct {
	reg *sr.Client

	mu      sync.Mutex
	schemas map[int]writer
}

type writer struct {
	schema  avro.Schema
	version int
}

func NewDecoder(registryURL string) (*Decoder, error) {
	reg, err := sr.NewClient(sr.URLs(registryURL))
	if err != nil {
		return nil, err
	}
	return &Decoder{reg: reg, schemas: map[int]writer{}}, nil
}

// Decode parses a record value. The event's SchemaVersion is the version of
// the schema it was written with, recognized by its fields.
func (d *Decoder) Decode(ctx context.Context, b []byte) (sim.Event, error) {
	if len(b) < 5 || b[0] != 0 {
		return sim.Event{}, ErrNotAvro
	}
	id := int(binary.BigEndian.Uint32(b[1:5]))
	w, err := d.writer(ctx, id)
	if err != nil {
		return sim.Event{}, err
	}
	var e event
	if err := avro.Unmarshal(w.schema, b[5:], &e); err != nil {
		return sim.Event{}, err
	}
	return e.sim(w.version), nil
}

func (d *Decoder) writer(ctx context.Context, id int) (writer, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if w, ok := d.schemas[id]; ok {
		return w, nil
	}
	ss, err := d.reg.SchemaByID(ctx, id)
	if err != nil {
		return writer{}, fmt.Errorf("schema %d: %w", id, err)
	}
	s, err := parse(ss.Schema)
	if err != nil {
		return writer{}, fmt.Errorf("schema %d: %w", id, err)
	}
	w := writer{schema: s, version: versionOf(s)}
	d.schemas[id] = w
	return w, nil
}

// versionOf tells the game event versions apart by their fields.
func versionOf(s avro.Schema) int {
	rec, ok := s.(*avro.RecordSchema)
	if !ok {
		return 0
	}
	has := map[string]bool{}
	for _, f := range rec.Fields() {
		has[f.Name()] = true
	}
	switch {
	case has["price"]:
		return 3
	case has["platform"]:
		return 2
	}
	return 1
}
