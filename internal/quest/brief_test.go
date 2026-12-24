package quest

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestBriefsMatchFiles checks what a brief points at: steps name real SLOs
// and have a TODO in the starter, headings exist in the guide, and every TODO
// in a level's files belongs to a quest (and step) that would show it.
func TestBriefsMatchFiles(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range levels {
		todos, err := l.Todos(root)
		if err != nil {
			t.Fatal(err)
		}
		guide, err := os.ReadFile(filepath.Join(root, l.Guide))
		if err != nil {
			t.Fatal(err)
		}
		var headings []string
		for _, m := range anyHeading.FindAllStringSubmatch(string(guide), -1) {
			headings = append(headings, m[1])
		}
		known := map[string]bool{}
		for _, q := range l.Quests {
			if len(q.Steps) == 0 {
				known[q.ID] = true
			}
			for _, h := range q.Read {
				if !slices.Contains(headings, h) {
					t.Errorf("%s: read: %s has no heading %q", q.ID, l.Guide, h)
				}
			}
			if q.Type == "quiz" && len(q.Read) > 0 {
				t.Errorf("%s: a quiz is answered before reading", q.ID)
			}
			if len(q.Steps) > 0 && q.Type == "boss" {
				t.Errorf("%s: boss fights have no steps: finding the cause is the exercise", q.ID)
			}
			claimed := map[string]bool{}
			for _, s := range q.Steps {
				tag := q.ID + s.ID
				known[tag] = true
				if s.Title == "" || len(s.SLOs) == 0 {
					t.Errorf("%s: step %q needs a title and slos", q.ID, s.ID)
				}
				if !slices.ContainsFunc(todos, func(td Todo) bool { return td.Tag == tag }) {
					t.Errorf("%s: no TODO(%s) in the level's files", q.ID, tag)
				}
				for _, sli := range s.SLOs {
					if !slices.ContainsFunc(q.SLOs, func(o SLO) bool { return o.SLI == sli }) {
						t.Errorf("%s: step %s names %s, which is not one of the quest's SLOs", q.ID, s.ID, sli)
					}
					if claimed[sli] {
						t.Errorf("%s: two steps name %s", q.ID, sli)
					}
					claimed[sli] = true
				}
			}
			if _, err := Brief(root, l, &q, &QuestRecord{}, true); err != nil {
				t.Errorf("%s: %v", q.ID, err)
			}
		}
		for _, td := range todos {
			if !known[td.Tag] {
				t.Errorf("%s:%d: TODO(%s) belongs to no quest or step", td.File, td.Line, td.Tag)
			}
		}
	}
}

// stepLevel is a level with one two-step mission and one boss on disk.
func stepLevel(t *testing.T) (string, *Level) {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "levels", "L9-x")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, s string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(root, "docs", "levels"), 0o755); err != nil {
		t.Fatal(err)
	}
	guide := "## Core ideas\n\n### 2. What read_committed readers see\n\n## Quests\n\n### 🔵 L9-1 Go\n"
	if err := os.WriteFile(filepath.Join(root, "docs", "levels", "L9-x.md"), []byte(guide), 0o644); err != nil {
		t.Fatal(err)
	}
	write("NOTES.md", "# L9\n\n## L9-1 Prediction\n\n> What will the lag do?\n")
	write("App.java", "class App {\n  // TODO(L9-1a): fast\n  // TODO(L9-1b): once\n  // TODO(L9-1b): and again\n}\n")
	return root, &Level{ID: "L9", Guide: "docs/levels/L9-x.md", Notes: "NOTES.md", SLA: "Never late.", dir: dir, Quests: []Quest{
		{
			ID: "L9-1", Type: "mission", Title: "Go", Goal: "Do it.", Points: 30, Predict: []string{"L9-1 Prediction"},
			Read:  []string{"2. What read_committed readers see"},
			Run:   &Run{Program: "./levels/L9-x/app", Events: 60000, Rate: 3000, DuplicateRatio: 0.02, Instances: 2, Topic: TopicSpec{Partitions: 6}},
			Steps: []Step{{ID: "a", Title: "Keep up", SLOs: []string{"drain_seconds"}}, {ID: "b", Title: "Count once", SLOs: []string{"duplicate_effects"}}},
			SLOs: []SLO{
				{SLI: "missing_effects", Op: "<=", Unit: "events", Why: "count all"},
				{SLI: "duplicate_effects", Op: "<=", Unit: "events", Why: "count once"},
				{SLI: "drain_seconds", Op: "<=", Target: 15, Unit: "s", Why: "half of 30 s"},
			},
		},
		{ID: "L9-2", Type: "boss", Title: "Storm", Goal: "Survive.", Points: 50, SLOs: []SLO{{SLI: "drain_seconds", Op: "<=", Target: 30, Unit: "s", Why: "the SLA allows 30 s"}}},
	}}
}

func TestBrief(t *testing.T) {
	root, l := stepLevel(t)
	got, err := Brief(root, l, &l.Quests[0], &QuestRecord{}, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"No event is counted twice (duplicate_effects <= 0 events)\n",
		"The backlog is gone within 15 s after the traffic ends (drain_seconds <= 15 s)\n",
		"1. Read https://hyunwoozz.github.io/kafka_101/quests/L9-1/\n",
		"2. Predict: ⬜ L9-1 Prediction  levels/L9-x/NOTES.md:3\n",
		"a. Keep up (drain_seconds)\n         levels/L9-x/App.java:2\n",
		"b. Count once (duplicate_effects)\n         levels/L9-x/App.java:3, 4\n",
		"4. Check: quest check L9-1\n",
		"60,000 events at 3,000/s · 2% delivered twice · 6 partitions · 2 instances",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("brief lacks %q:\n%s", want, got)
		}
	}
	for _, hidden := range []string{"Never late.", "half of 30 s", "What will the lag do?"} {
		if strings.Contains(got, hidden) {
			t.Errorf("brief shows %q without --full", hidden)
		}
	}
	// The review and the run's other files.
	l.Quests[1].Review = "Lag in time."
	l.Quests[1].Run = &Run{SQL: "levels/L9-x/App.java", Users: []string{"levels/L9-x/old.yaml"}}
	for passed, want := range map[bool]bool{false: false, true: true} {
		b, err := Brief(root, l, &l.Quests[1], &QuestRecord{Passed: passed}, false)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(b, "Lag in time.") != want {
			t.Errorf("passed=%v: review shown is not %v:\n%s", passed, want, b)
		}
	}
	step := l.Quests[0]
	step.Run = &Run{Program: "levels/L9-x/App.java", Users: []string{"levels/L9-x/old.yaml"}}
	b, err := Brief(root, l, &step, &QuestRecord{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b, "The run also uses levels/L9-x/old.yaml\n") {
		t.Errorf("brief lacks the run's other file:\n%s", b)
	}
	full, err := Brief(root, l, &l.Quests[0], &QuestRecord{}, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Never late.", "half of 30 s", "What will the lag do?", "/levels/L9-x/#2-what-read_committed-readers-see\n"} {
		if !strings.Contains(full, want) {
			t.Errorf("--full lacks %q:\n%s", want, full)
		}
	}
}

func TestActs(t *testing.T) {
	run, setUp := &Run{}, &Inspect{Kind: "fix_topic"}
	notes := []string{"L9-1 Retrospective"}
	for name, c := range map[string]struct {
		q    Quest
		code bool
		want []act
	}{
		"quiz":                   {Quest{Type: "quiz", Answer: notes}, false, []act{actAnswer, actCheck, actCompare}},
		"tutorial":               {Quest{Type: "tutorial", Predict: notes, Answer: notes}, false, []act{actRead, actPredict, actCommands, actWrite, actCheck}},
		"mission in steps":       {Quest{Type: "mission", Run: run, Steps: []Step{{ID: "a"}}}, true, []act{actRead, actSteps, actCheck}},
		"boss with notes":        {Quest{Type: "boss", Run: run, Answer: notes}, true, []act{actRead, actChange, actWrite, actCheck}},
		"notes about the run":    {Quest{Type: "exploration", Run: run, Answer: notes}, true, []act{actRead, actChange, actCheck, actWrite, actAgain}},
		"data first":             {Quest{Type: "mission", Inspect: setUp}, false, []act{actRead, actSetUp, actTask, actAgain}},
		"data first, with notes": {Quest{Type: "mission", Inspect: setUp, Answer: notes}, false, []act{actRead, actSetUp, actTask, actWrite, actAgain}},
	} {
		if got := c.q.acts(c.code); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}

func TestAdvice(t *testing.T) {
	root, l := stepLevel(t)
	mission, boss := &l.Quests[0], &l.Quests[1]
	cases := []struct {
		name string
		q    *Quest
		sli  map[string]float64
		want []string
		not  []string
	}{
		{"nothing measured", mission, nil, nil, []string{"Steps"}},
		{"one step done", mission, map[string]float64{"completed": 1, "missing_effects": 0, "duplicate_effects": 412, "drain_seconds": 9},
			[]string{"✅ a.", "❌ b.", "duplicate_effects is 412 events, want <= 0 events", "App.java:3, 4"}, []string{"App.java:2"}},
		{"a crash proves nothing", mission, map[string]float64{"completed": 0, "missing_effects": 60000, "duplicate_effects": 0, "drain_seconds": 60},
			[]string{"❌ in every step: completed is 0", "❌ in every step: missing_effects is 60000", "❌ a.", "❔ b."}, []string{"✅"}},
		{"a crash without steps", boss, map[string]float64{"completed": 0, "drain_seconds": 0},
			[]string{"completed: the run did not finish cleanly"}, []string{"drain_seconds"}},
		{"a boss names the SLO, not the place", boss, map[string]float64{"completed": 1, "drain_seconds": 45},
			[]string{"drain_seconds: the SLA allows 30 s"}, []string{"App.java"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := Advice(root, l, c.q, c.sli)
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range c.want {
				if !strings.Contains(got, w) {
					t.Errorf("lacks %q:\n%s", w, got)
				}
			}
			for _, w := range c.not {
				if strings.Contains(got, w) {
					t.Errorf("should not say %q:\n%s", w, got)
				}
			}
		})
	}
}

func TestCurrent(t *testing.T) {
	_, l := stepLevel(t)
	l.Quests = append(l.Quests, Quest{ID: "L9-3"})
	levels := []*Level{l}
	p, err := LoadProgress(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	want := func(id string) {
		t.Helper()
		_, q := Current(levels, p)
		if (q == nil && id != "") || (q != nil && q.ID != id) {
			t.Errorf("current quest is %v, want %q", q, id)
		}
	}
	want("L9-1") // nothing played yet
	if err := p.Log(Event{Kind: "check", Quest: "L9-2", Result: "fail"}); err != nil {
		t.Fatal(err)
	}
	want("L9-2") // the last one played
	p.Record("L9-2").Passed = true
	want("L9-3") // the next one after it
	p.Record("L9-3").Passed = true
	want("L9-1") // what was skipped
	p.Record("L9-1").Passed = true
	want("")
}
