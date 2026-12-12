package act4

import (
	"testing"
	"time"

	"kafka101/internal/ledger"
)

func TestGradeWindows(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	rows := []ledger.Row{
		{EventID: "a", EventType: "login", EventTime: t0.Add(1 * time.Second), Kind: ledger.Normal},
		{EventID: "b", EventType: "login", EventTime: t0.Add(2 * time.Second), Kind: ledger.Normal},
		{EventID: "c", EventType: "login", EventTime: t0.Add(9 * time.Second), Kind: ledger.Late},
		{EventID: "b", EventType: "login", EventTime: t0.Add(2 * time.Second), Kind: ledger.Dup},
		{EventID: "d", EventType: "logout", EventTime: t0.Add(12 * time.Second), Kind: ledger.Normal},
	}
	arrived := map[string]time.Duration{"a": 1, "b": 2, "c": 14, "d": 12}
	want, last := Expected(rows, 10*time.Second, func(r ledger.Row) time.Time { return t0.Add(arrived[r.EventID] * time.Second) })
	login := Window{t0, "login"}
	if want[login] != 3 || !last[login].Equal(t0.Add(14*time.Second)) {
		t.Fatalf("Expected = %v %v", want, last)
	}
	b := ReadBoard([]Emit{
		{Key: []byte(`{}`), Value: []byte(`{"window_start":"2026-12-13 10:00:00","event_type":"login","events":2}`), At: t0.Add(10 * time.Second)},
		{Key: []byte(`{}`), Value: []byte(`{"window_start":"2026-12-13T10:00:00Z","event_type":"login","events":3}`), At: t0.Add(15 * time.Second)},
		{Key: []byte(`{}`), Value: []byte(`{"window_start":"2026-12-13 10:00:10.000","event_type":"logout","events":7}`), At: t0.Add(20 * time.Second)},
	})
	r := Grade(b, want, last, 10*time.Second, t0, t0.Add(20*time.Second))
	if r.Windows != 2 || r.Wrong != 1 || r.Delay != time.Second {
		t.Fatalf("Grade = %+v", r)
	}
	if b := ReadBoard([]Emit{{Value: []byte(`{"start":"x"}`)}}); len(b.Missing) != 2 {
		t.Fatalf("Missing = %v", b.Missing)
	}
}
