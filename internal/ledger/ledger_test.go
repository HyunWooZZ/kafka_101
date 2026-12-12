package ledger

import (
	"path/filepath"
	"testing"
	"time"
)

func TestRoundTrip(t *testing.T) {
	p := filepath.Join(t.TempDir(), "ledger.csv")
	w, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	at := time.UnixMilli(1_700_000_000_123)
	rows := []Row{
		{EventID: "a-1", Key: "p1", EventType: "login", EventTime: at, Kind: Normal, Partition: 2, Offset: 10, ValueHash: Hash([]byte("x"))},
		{EventID: "a-2", Key: "p2", EventType: "purchase", EventTime: at, Kind: Dup, Partition: -1, Offset: -1, ValueHash: 0xabc},
	}
	for _, r := range rows {
		w.Append(r)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := Read(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(rows) {
		t.Fatalf("read %d rows, want %d", len(got), len(rows))
	}
	for i := range rows {
		g, w := got[i], rows[i]
		if g.EventID != w.EventID || g.Key != w.Key || g.EventType != w.EventType || g.Kind != w.Kind ||
			g.Partition != w.Partition || g.Offset != w.Offset || g.ValueHash != w.ValueHash || !g.EventTime.Equal(w.EventTime) {
			t.Errorf("row %d = %+v, want %+v", i, g, w)
		}
	}
}

func TestEmptyLedger(t *testing.T) {
	p := filepath.Join(t.TempDir(), "ledger.csv")
	w, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := Read(p)
	if err != nil || len(got) != 0 {
		t.Errorf("got %d rows, err %v; want 0, nil", len(got), err)
	}
}
