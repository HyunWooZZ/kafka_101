package quest

import "testing"

func TestPassScoring(t *testing.T) {
	cases := []struct {
		name   string
		points int
		hints  int
		want   int
	}{
		{"no hints", 30, 0, 30},
		{"two hints", 30, 2, 20},
		{"floor at a quarter", 30, 10, 7},
	}
	for _, c := range cases {
		r := &QuestRecord{HintsUsed: c.hints}
		r.Pass(c.points)
		if !r.Passed || r.Score != c.want || r.PassedAt == nil {
			t.Errorf("%s: passed=%v score=%d, want score %d", c.name, r.Passed, r.Score, c.want)
		}
	}
}

func TestPassKeepsBestScore(t *testing.T) {
	r := &QuestRecord{}
	r.Pass(30)
	first := *r.PassedAt
	r.HintsUsed = 3
	r.Pass(30)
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
	p.Record("L2-2").Pass(30)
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
