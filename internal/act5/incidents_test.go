package act5

import (
	"testing"
	"time"
)

func TestGradeIncidents(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	windows := []Window{
		{"broker_down", t0, t0.Add(60 * time.Second)},
		{"consumer_stalled", t0.Add(120 * time.Second), t0.Add(150 * time.Second)},
	}
	alert := func(name, incident string) Alert {
		return Alert{Labels: map[string]string{"alertname": name, "incident": incident}, State: "firing"}
	}
	seen := []Sighting{
		{t0.Add(20 * time.Second), alert("BrokerDown", "broker_down")},
		{t0.Add(90 * time.Second), alert("BrokerDown", "broker_down")}, // within grace
		{t0.Add(100 * time.Second), alert("HighLag", "consumer_stalled")},
		{t0.Add(105 * time.Second), alert("HighLag", "consumer_stalled")},
	}
	r := GradeIncidents(windows, seen, 30*time.Second)
	if len(r.Missed) != 1 || r.Missed[0] != "consumer_stalled" {
		t.Fatalf("Missed = %v", r.Missed)
	}
	if r.Detection["broker_down"] != 20*time.Second {
		t.Fatalf("Detection = %v", r.Detection)
	}
	if len(r.False) != 1 {
		t.Fatalf("False = %v", r.False)
	}
}
