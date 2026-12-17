package quest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPassScoring(t *testing.T) {
	cases := []struct {
		name   string
		points int
		hints  int
		used   int
		want   int
	}{
		{"no hints", 30, 4, 0, 30},
		// 30 points, floor 7: 23 points over weights 0.7, 0.9, 1.1, 1.3.
		{"first hint is cheapest", 30, 4, 1, 26},
		{"two hints", 30, 4, 2, 21},
		{"every hint leaves the floor", 30, 4, 4, 7},
		{"three hints", 50, 3, 3, 12},
		{"one hint", 30, 1, 1, 7},
		{"more used than exist", 30, 3, 10, 7},
	}
	for _, c := range cases {
		r := &QuestRecord{HintsUsed: c.used}
		r.Pass(c.points, c.hints)
		if !r.Passed || r.Score != c.want || r.PassedAt == nil {
			t.Errorf("%s: passed=%v score=%d, want score %d", c.name, r.Passed, r.Score, c.want)
		}
	}
}

func TestHintCostRises(t *testing.T) {
	prev := 0
	for used := 1; used <= 4; used++ {
		step := HintCost(30, 4, used) - HintCost(30, 4, used-1)
		if step < prev {
			t.Errorf("hint %d costs %d, less than the one before (%d)", used, step, prev)
		}
		prev = step
	}
}

func TestPassKeepsBestScore(t *testing.T) {
	r := &QuestRecord{}
	r.Pass(30, 3)
	first := *r.PassedAt
	r.HintsUsed = 3
	r.Pass(30, 3)
	if r.Score != 30 {
		t.Errorf("score dropped to %d after a worse pass", r.Score)
	}
	if !r.PassedAt.Equal(first) {
		t.Errorf("first pass time changed")
	}
}

func TestProgressRoundTrip(t *testing.T) {
	root := t.TempDir()
	p, err := LoadProgress(root)
	if err != nil {
		t.Fatal(err)
	}
	p.NoAI = true
	p.Record("L2-2").Pass(30, 3)
	if err := p.Save(); err != nil {
		t.Fatal(err)
	}
	q, err := LoadProgress(root)
	if err != nil {
		t.Fatal(err)
	}
	if !q.NoAI || q.Total() != 30 || !q.Record("L2-2").Passed {
		t.Errorf("reloaded progress = %+v", q)
	}
}

func TestProgressMovesOldLocation(t *testing.T) {
	root := t.TempDir()
	old := filepath.Join(root, ".quest", "progress.json")
	if err := os.MkdirAll(filepath.Dir(old), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(old, []byte(`{"no_ai":true,"quests":{"L2-2":{"passed":true,"score":30}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := LoadProgress(root)
	if err != nil {
		t.Fatal(err)
	}
	if p.MovedFrom != old || !p.NoAI || p.Total() != 30 {
		t.Errorf("moved=%q progress=%+v", p.MovedFrom, p)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Errorf("old progress file still there: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, RecordDir, "progress.json")); err != nil {
		t.Errorf("record not written: %v", err)
	}
}

func TestLogAppendsHistory(t *testing.T) {
	root := t.TempDir()
	p, err := LoadProgress(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []Event{
		{Kind: "hint", Quest: "L2-2", Hint: 1},
		{Kind: "check", Quest: "L2-2", Result: "pass", Score: 25, SLI: map[string]float64{"lost_events": 0}},
	} {
		if err := p.Log(e); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(filepath.Join(root, RecordDir, "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines:\n%s", len(lines), b)
	}
	var last Event
	if err := json.Unmarshal([]byte(lines[1]), &last); err != nil {
		t.Fatal(err)
	}
	if last.Kind != "check" || last.Result != "pass" || last.Score != 25 || last.Time.IsZero() {
		t.Errorf("last event = %+v", last)
	}
}
