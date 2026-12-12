package referee

import (
	"testing"

	"kafka101/internal/ledger"
)

func TestExpectedStatusUsesLastEvent(t *testing.T) {
	rows := []ledger.Row{
		{EventID: "2a-0000000001", Key: "p1", EventType: "login"},
		{EventID: "2a-0000000003", Key: "p1", EventType: "match_start"},
		{EventID: "2a-0000000002", Key: "p2", EventType: "logout"},
		// Ledger rows are in acknowledgement order, not event order: an
		// older event acknowledged later must not win.
		{EventID: "2a-0000000002", Key: "p1", EventType: "purchase"},
		{EventID: "2a-0000000004", Key: "p3", EventType: "purchase"},
	}
	want := map[string]string{"p1": "in_match", "p2": "offline", "p3": "lobby"}
	got := ExpectedStatus(rows)
	for id, w := range want {
		if got[id] != w {
			t.Errorf("%s: got %q, want %q", id, got[id], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("got %d players, want %d", len(got), len(want))
	}
}
