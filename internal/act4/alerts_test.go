package act4

import (
	"fmt"
	"testing"
	"time"

	"kafka101/internal/ledger"
	"kafka101/internal/sim"
)

// suspectID finds a player ID of the given kind.
func suspectID(t *testing.T, kind string) string {
	for i := 0; i < 100000; i++ {
		if id := fmt.Sprintf("p%07d", i); sim.SuspectKind(id) == kind {
			return id
		}
	}
	t.Fatalf("no %s", kind)
	return ""
}

func TestGradeAlerts(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	bot, abuser := suspectID(t, sim.Bot), suspectID(t, sim.Abuser)
	var rows []ledger.Row
	for i := 0; i < 5; i++ {
		rows = append(rows,
			ledger.Row{Key: bot, EventType: string(sim.MatchStart), EventTime: t0.Add(time.Duration(i) * time.Second)},
			ledger.Row{Key: bot, EventType: string(sim.MatchEnd), EventTime: t0.Add(time.Duration(i) * time.Second)})
	}
	rows = append(rows, ledger.Row{Key: abuser, EventType: string(sim.Purchase), EventTime: t0})
	detectable, tooFew := Truth(rows, 5, func(r ledger.Row) time.Time { return r.EventTime })
	if len(detectable) != 1 || !detectable[Suspect{bot, sim.Bot}].Equal(t0.Add(4*time.Second)) || !tooFew[Suspect{abuser, sim.Abuser}] {
		t.Fatalf("Truth = %v %v", detectable, tooFew)
	}
	r := GradeAlerts([]Emit{
		{Value: []byte(`{"player_id":"p0000001","reason":"bot"}`), At: t0.Add(5 * time.Second)},
		{Value: []byte(fmt.Sprintf(`{"player_id":%q,"reason":"bot"}`, bot)), At: t0.Add(10 * time.Second)},
		{Value: []byte(fmt.Sprintf(`{"player_id":%q,"reason":"bot"}`, bot)), At: t0.Add(15 * time.Second)},
		{Value: []byte(fmt.Sprintf(`{"player_id":%q,"reason":"abuse"}`, abuser)), At: t0.Add(15 * time.Second)},
	}, detectable, tooFew)
	if r.TruePos != 1 || r.Unique != 2 || r.Duplicates != 1 || r.Precision != 0.5 || r.Recall != 1 || r.Delay != 6*time.Second {
		t.Fatalf("GradeAlerts = %+v", r)
	}
}

// Five events spread over more than a minute are not evidence of anything;
// two more make five within a minute (40, 60, 80, 81, 82 s).
func TestTruthWindow(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	abuser := suspectID(t, sim.Abuser)
	var rows []ledger.Row
	for i := range 5 {
		rows = append(rows, ledger.Row{Key: abuser, EventType: string(sim.Purchase), EventTime: t0.Add(time.Duration(i) * 20 * time.Second)})
	}
	arrived := func(r ledger.Row) time.Time { return r.EventTime }
	if detectable, tooFew := Truth(rows, 5, arrived); len(detectable) != 0 || !tooFew[Suspect{abuser, sim.Abuser}] {
		t.Fatalf("spread out: Truth = %v %v", detectable, tooFew)
	}
	for _, sec := range []int{81, 82} {
		rows = append(rows, ledger.Row{Key: abuser, EventType: string(sim.Purchase), EventTime: t0.Add(time.Duration(sec) * time.Second)})
	}
	if detectable, _ := Truth(rows, 5, arrived); !detectable[Suspect{abuser, sim.Abuser}].Equal(t0.Add(82 * time.Second)) {
		t.Fatalf("five within a minute: Truth = %v", detectable)
	}
}
