package act4

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"kafka101/internal/ledger"
	"kafka101/internal/sim"
)

// AlertSLINames are the SLIs of detection quests (L14).
var AlertSLINames = []string{"alert_precision", "alert_recall", "duplicate_alerts", "alert_delay_seconds"}

// Suspect is a cheating player and the kind of cheating (sim.Bot or
// sim.Abuser), the way an alert names it in its reason.
type Suspect struct {
	PlayerID string
	Reason   string
}

func (s Suspect) String() string { return s.PlayerID + " (" + s.Reason + ")" }

// DetectWindow is how close together a cheater's suspicious events must be
// to count as evidence: the levels' rule is "after of them within a minute".
const DetectWindow = time.Minute

// Truth lists the cheaters that sent at least after suspicious events
// within DetectWindow, with when the last of the first such group reached
// Kafka: the earliest a detector can be sure. Cheaters that never did (too
// few events, or too far apart) are left out of both sides of the grade.
func Truth(rows []ledger.Row, after int, arrived func(ledger.Row) time.Time) (detectable map[Suspect]time.Time, tooFew map[Suspect]bool) {
	var times = map[Suspect][]time.Time{}
	for _, r := range rows {
		kind := sim.SuspectKind(r.Key)
		if kind == "" || r.Kind == ledger.Dup || r.Kind == ledger.Poison {
			continue
		}
		// A bot's win is the suspicious part of its match.
		if kind == sim.Bot && r.EventType != string(sim.MatchEnd) {
			continue
		}
		s := Suspect{r.Key, kind}
		times[s] = append(times[s], arrived(r))
	}
	detectable, tooFew = map[Suspect]time.Time{}, map[Suspect]bool{}
	for s, ts := range times {
		if len(ts) < after {
			tooFew[s] = true
			continue
		}
		sort.Slice(ts, func(i, j int) bool { return ts[i].Before(ts[j]) })
		found := false
		for i := after - 1; i < len(ts); i++ {
			if ts[i].Sub(ts[i-after+1]) < DetectWindow {
				detectable[s] = ts[i]
				found = true
				break
			}
		}
		if !found {
			tooFew[s] = true
		}
	}
	return detectable, tooFew
}

// AlertReport grades the alerts topic against the truth.
type AlertReport struct {
	Records, Unique, TruePos, Duplicates int
	Precision, Recall                    float64
	Delay                                time.Duration // worst time from detectable to the first alert
	// Worst is the suspect behind Delay, and WorstAt when it became detectable.
	Worst   Suspect
	WorstAt time.Time
	Sample  []string
	Bad     int // records without player_id and a known reason
}

// GradeAlerts reads the alerts (JSON values with player_id and reason) in
// order and compares the first alert per suspect with the truth.
func GradeAlerts(emits []Emit, detectable map[Suspect]time.Time, tooFew map[Suspect]bool) AlertReport {
	var r AlertReport
	first := map[Suspect]time.Time{}
	var falsePos []string
	for _, e := range emits {
		r.Records++
		var v struct {
			PlayerID string `json:"player_id"`
			Reason   string `json:"reason"`
		}
		if json.Unmarshal(e.Value, &v) != nil || v.PlayerID == "" || (v.Reason != sim.Bot && v.Reason != sim.Abuser) {
			r.Bad++
			if len(r.Sample) < 2 {
				r.Sample = append(r.Sample, fmt.Sprintf("an alert needs player_id and reason (%q or %q): %.80q", sim.Bot, sim.Abuser, e.Value))
			}
			continue
		}
		s := Suspect{v.PlayerID, v.Reason}
		if _, seen := first[s]; seen {
			r.Duplicates++
			continue
		}
		first[s] = e.At
		if tooFew[s] {
			continue
		}
		r.Unique++
		at, ok := detectable[s]
		if !ok {
			falsePos = append(falsePos, s.String())
			continue
		}
		r.TruePos++
		if d := e.At.Sub(at); d > r.Delay {
			r.Delay, r.Worst, r.WorstAt = d, s, at
		}
	}
	var missed []string
	for s := range detectable {
		if _, ok := first[s]; !ok {
			missed = append(missed, s.String())
		}
	}
	sort.Strings(missed)
	sort.Strings(falsePos)
	for i := 0; i < len(missed) && i < 3; i++ {
		r.Sample = append(r.Sample, "missed "+missed[i])
	}
	for i := 0; i < len(falsePos) && i < 3; i++ {
		r.Sample = append(r.Sample, "not a cheater: "+falsePos[i])
	}
	r.Precision, r.Recall = 1, 1
	if r.Unique > 0 {
		r.Precision = float64(r.TruePos) / float64(r.Unique)
	}
	if len(detectable) > 0 {
		r.Recall = float64(r.TruePos) / float64(len(detectable))
	}
	return r
}
