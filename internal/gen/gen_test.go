package gen

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/sr/srfake"

	"kafka101/internal/act2/schema"
	"kafka101/internal/chaos"
	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/internal/sink"
)

// memSink keeps every record it is sent.
type memSink struct {
	mu   sync.Mutex
	vals [][]byte
}

func (m *memSink) Send(_ context.Context, _, v []byte, ack sink.Ack) {
	m.mu.Lock()
	m.vals = append(m.vals, v)
	n := int64(len(m.vals))
	m.mu.Unlock()
	ack(0, n, nil)
}

func (m *memSink) Close() error { return nil }

func generate(t *testing.T, d chaos.Dials, limit int64) (*memSink, []ledger.Row) {
	return generateWith(t, JSON{}, d, limit)
}

func generateWith(t *testing.T, enc Encoding, d chaos.Dials, limit int64) (*memSink, []ledger.Row) {
	t.Helper()
	return generateIn(t, sim.NewWorld(1, 100, 2), enc, d, limit)
}

func generateIn(t *testing.T, w *sim.World, enc Encoding, d chaos.Dials, limit int64) (*memSink, []ledger.Row) {
	t.Helper()
	board, err := chaos.NewBoard(d)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "ledger.csv")
	lw, err := ledger.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	s := &memSink{}
	g := New(w, board, s, lw)
	g.Encoding = enc
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g.Run(ctx, limit)
	if err := lw.Close(); err != nil {
		t.Fatal(err)
	}
	rows, err := ledger.Read(p)
	if err != nil {
		t.Fatal(err)
	}
	return s, rows
}

func TestLimitAndLedger(t *testing.T) {
	s, rows := generate(t, chaos.Dials{Rate: 20000, SchemaVersion: 1}, 1000)
	if len(s.vals) != 1000 || len(rows) != 1000 {
		t.Fatalf("sent %d, ledger %d; want 1000 each", len(s.vals), len(rows))
	}
	for i, v := range s.vals {
		if ledger.Hash(v) != rows[i].ValueHash {
			t.Fatalf("row %d: ledger hash does not match the value sent", i)
		}
	}
}

func TestDuplicatesShareEventID(t *testing.T) {
	s, rows := generate(t, chaos.Dials{Rate: 20000, SchemaVersion: 1, DuplicateRatio: 1}, 200)
	if len(s.vals) != 400 {
		t.Fatalf("sent %d records, want 400 (every event twice)", len(s.vals))
	}
	ids := map[string]int{}
	dups := 0
	for _, r := range rows {
		ids[r.EventID]++
		if r.Kind == ledger.Dup {
			dups++
		}
	}
	if len(ids) != 200 || dups != 200 {
		t.Errorf("%d distinct ids and %d dup rows, want 200 and 200", len(ids), dups)
	}
}

func TestPoisonIsUnparseable(t *testing.T) {
	s, rows := generate(t, chaos.Dials{Rate: 20000, SchemaVersion: 1, PoisonRatio: 1}, 50)
	for i, v := range s.vals {
		var ev sim.Event
		if json.Unmarshal(v, &ev) == nil {
			t.Fatalf("record %d parsed as JSON: %s", i, v)
		}
		if rows[i].Kind != ledger.Poison {
			t.Fatalf("row %d kind %s, want poison", i, rows[i].Kind)
		}
	}
}

func TestLateEventsKeepTheirEventTime(t *testing.T) {
	s, rows := generate(t, chaos.Dials{Rate: 2000, SchemaVersion: 1, LateRatio: 1, LateMaxDelayMs: 50}, 100)
	// Run stops at the limit and drops what is still held back, so only the
	// released ones were sent.
	if len(s.vals) == 0 || len(s.vals) != len(rows) {
		t.Fatalf("sent %d, ledger %d", len(s.vals), len(rows))
	}
	for _, r := range rows {
		if r.Kind != ledger.Late {
			t.Fatalf("kind %s, want late", r.Kind)
		}
	}
}

func TestOfflineEventsAreDaysOld(t *testing.T) {
	_, rows := generate(t, chaos.Dials{Rate: 2000, SchemaVersion: 1, OfflineRatio: 1, OfflineMaxDays: 3}, 200)
	days := map[int]bool{}
	for _, r := range rows {
		age := time.Since(r.EventTime)
		if r.Kind != ledger.Late || age < 23*time.Hour || age > 3*24*time.Hour+time.Minute {
			t.Fatalf("kind %s, age %s: want late, between 23h and 3 days old", r.Kind, age)
		}
		days[int(age.Hours()/24)] = true
	}
	if len(days) < 2 {
		t.Fatalf("events span %d day(s), want several", len(days))
	}
}

func TestAvro(t *testing.T) {
	reg := srfake.New()
	defer reg.Close()
	enc, err := schema.NewEncoder(reg.URL(), schema.Subject("game.events"))
	if err != nil {
		t.Fatal(err)
	}
	dec, err := schema.NewDecoder(reg.URL())
	if err != nil {
		t.Fatal(err)
	}
	s, rows := generateWith(t, enc, chaos.Dials{Rate: 20000, SchemaVersion: 2, PoisonRatio: 0.2}, 500)
	poison := 0
	for i, v := range s.vals {
		ev, err := dec.Decode(context.Background(), v)
		switch {
		case rows[i].Kind == ledger.Poison:
			poison++
			if err == nil && ev.Amount >= 0 {
				t.Fatalf("row %d: poison decoded as a sound event: %+v", i, ev)
			}
		case err != nil:
			t.Fatalf("row %d: %v", i, err)
		case ev.EventID != rows[i].EventID || ev.SchemaVersion != 2 || ev.Platform == "":
			t.Fatalf("row %d: decoded %+v, ledger %+v", i, ev, rows[i])
		}
	}
	if poison < 50 || poison > 150 {
		t.Errorf("%d poison records of 500 at ratio 0.2", poison)
	}
}

func TestCheatersPlayOnlyThroughTheirDials(t *testing.T) {
	// 10,000 players hold about 30 bots and 30 abusers.
	_, rows := generateIn(t, sim.NewWorld(1, 10000, 8), JSON{}, chaos.Dials{Rate: 1000, SchemaVersion: 1, BotRatio: 0.05, AbuseRatio: 0.05}, 4000)
	bots, abusers, wins := 0, 0, 0
	for _, r := range rows {
		switch sim.SuspectKind(r.Key) {
		case sim.Bot:
			bots++
			if r.EventType != string(sim.MatchStart) && r.EventType != string(sim.MatchEnd) {
				t.Fatalf("a bot sent %s", r.EventType)
			}
			if r.EventType == string(sim.MatchEnd) {
				wins++
			}
		case sim.Abuser:
			abusers++
			if r.EventType != string(sim.Purchase) {
				t.Fatalf("an abuser sent %s", r.EventType)
			}
		}
	}
	if bots == 0 || abusers == 0 || wins*2 != bots {
		t.Fatalf("bots %d (wins %d), abusers %d", bots, wins, abusers)
	}
}
