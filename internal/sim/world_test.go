package sim

import (
	"testing"
	"time"
)

func run(seed int64, n int) []Event {
	w := NewWorld(seed, 50, 4)
	now := time.Unix(0, 0)
	out := make([]Event, n)
	for i := range out {
		out[i] = w.Step(w.Rand().Intn(w.NumPlayers()), now, 1)
	}
	return out
}

func TestDeterministic(t *testing.T) {
	a, b := run(42, 500), run(42, 500)
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("event %d differs between runs with the same seed:\n%+v\n%+v", i, a[i], b[i])
		}
	}
	if c := run(43, 500); c[10] == a[10] && c[20] == a[20] {
		t.Error("different seeds produced the same events")
	}
}

// TestSessionsAreConsistent checks the player state machine: every player's
// events form login -> (match_start match_end | purchase)* -> logout.
func TestSessionsAreConsistent(t *testing.T) {
	type state struct {
		online, inMatch bool
		match           string
	}
	players := map[string]*state{}
	for i, ev := range run(7, 5000) {
		s := players[ev.PlayerID]
		if s == nil {
			s = &state{}
			players[ev.PlayerID] = s
		}
		switch ev.Type {
		case Login:
			if s.online {
				t.Fatalf("event %d: %s logged in twice", i, ev.PlayerID)
			}
			s.online = true
		case MatchStart:
			if !s.online || s.inMatch || ev.MatchID == "" {
				t.Fatalf("event %d: bad match_start %+v", i, ev)
			}
			s.inMatch, s.match = true, ev.MatchID
		case MatchEnd:
			if !s.inMatch || ev.MatchID != s.match || (ev.Result != "win" && ev.Result != "lose") {
				t.Fatalf("event %d: bad match_end %+v", i, ev)
			}
			s.inMatch = false
		case Purchase:
			if !s.online || s.inMatch || ev.Amount <= 0 || ev.ItemID == "" {
				t.Fatalf("event %d: bad purchase %+v", i, ev)
			}
		case Logout:
			if !s.online || s.inMatch {
				t.Fatalf("event %d: bad logout %+v", i, ev)
			}
			s.online = false
		}
	}
}

func TestSchemaV2AddsPlatform(t *testing.T) {
	w := NewWorld(1, 5, 1)
	now := time.Unix(0, 0)
	if ev := w.Step(0, now, 1); ev.Platform != "" {
		t.Errorf("v1 event has platform %q", ev.Platform)
	}
	if ev := w.Step(1, now, 2); ev.Platform == "" {
		t.Error("v2 event has no platform")
	}
}
