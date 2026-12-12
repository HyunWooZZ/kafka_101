package act5

import (
	"fmt"
	"net/url"
	"sort"
	"time"
)

func urlEscape(s string) string { return url.QueryEscape(s) }

// SLINames are the SLIs of Act 5's incident quests.
var SLINames = []string{"missed_incidents", "false_alerts", "detection_seconds",
	"unauthorized_access", "blocked_access", "backfill_produce_mbps", "live_p99_ms"}

// Window is one incident quest caused: its name (the incident label an
// alert must carry) and when it lasted.
type Window struct {
	Name       string
	Start, End time.Time
}

// Sighting is a firing alert seen at a moment.
type Sighting struct {
	At    time.Time
	Alert Alert
}

// IncidentReport grades the alerts seen during a run.
type IncidentReport struct {
	Missed    []string
	Detection map[string]time.Duration // per caught incident
	False     []string                 // alerts that fired outside their incident
}

// Worst is the slowest detection among the caught incidents.
func (r IncidentReport) Worst() time.Duration {
	var w time.Duration
	for _, d := range r.Detection {
		w = max(w, d)
	}
	return w
}

// GradeIncidents matches sightings with incidents: an incident is caught
// by an alert labelled with its name that fires between its start and
// grace after its end. An alert firing at any other time (or without a
// known incident label) is a false alert.
func GradeIncidents(windows []Window, seen []Sighting, grace time.Duration) IncidentReport {
	r := IncidentReport{Detection: map[string]time.Duration{}}
	falseSet := map[string]bool{}
	for _, s := range seen {
		matched := false
		for _, w := range windows {
			if s.Alert.Labels["incident"] != w.Name || s.At.Before(w.Start) || s.At.After(w.End.Add(grace)) {
				continue
			}
			matched = true
			if d, ok := r.Detection[w.Name]; !ok || s.At.Sub(w.Start) < d {
				r.Detection[w.Name] = s.At.Sub(w.Start)
			}
		}
		if !matched {
			falseSet[fmt.Sprintf("%s at %s", s.Alert.Name(), s.At.UTC().Format("15:04:05"))] = true
		}
	}
	for _, w := range windows {
		if _, ok := r.Detection[w.Name]; !ok {
			r.Missed = append(r.Missed, w.Name)
		}
	}
	// One false alert per alert name, not per poll that saw it.
	byName := map[string]string{}
	for f := range falseSet {
		name := f[:len(f)-len(" at 15:04:05")]
		if old, ok := byName[name]; !ok || f < old {
			byName[name] = f
		}
	}
	for _, f := range byName {
		r.False = append(r.False, f)
	}
	sort.Strings(r.False)
	return r
}
