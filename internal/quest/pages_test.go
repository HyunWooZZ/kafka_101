package quest

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

// What a learner may be asked to take in at once. Do not raise these to make
// a quest fit: shorten what it shows.
const (
	maxBriefLines = 30
	maxBriefWidth = 100
)

// pageSections is the one order every quest page has.
var pageSections = []string{"## You pass when", "## Do this", "## Details", "## Stuck?"}

// eachQuest runs f for every quest of every level.
func eachQuest(t *testing.T, f func(t *testing.T, root string, l *Level, q *Quest)) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range levels {
		for i := range l.Quests {
			q := &l.Quests[i]
			t.Run(q.ID, func(t *testing.T) { f(t, root, l, q) })
		}
	}
}

// inOrder reports the first of parts that s lacks after the one before it.
func inOrder(s string, parts ...string) error {
	for _, p := range parts {
		_, rest, ok := strings.Cut(s, p)
		if !ok {
			return fmt.Errorf("lacks %q, or has it too early", p)
		}
		s = rest
	}
	return nil
}

// leaks returns the hint or review of q that s gives away, if any.
func leaks(q *Quest, s string) string {
	flat := strings.Join(strings.Fields(s), " ")
	for _, h := range append([]string{q.Review}, q.Hints...) {
		h = strings.Join(strings.Fields(h), " ")
		if h != "" && strings.Contains(flat, h[:min(len(h), 60)]) {
			return h
		}
	}
	return ""
}

// TestQuestPages checks that every quest has a web page, and that every page
// has the same parts in the same order.
func TestQuestPages(t *testing.T) {
	numbered := regexp.MustCompile(`(?m)^(\d+)\. (.+)$`)
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		b, err := os.ReadFile(filepath.Join(root, "docs", "quests", q.ID+".md"))
		if err != nil {
			t.Fatal(err)
		}
		page := string(b)
		title := fmt.Sprintf("# %s %s · %s\n", Icons[q.Type], q.ID, q.Title)
		if err := inOrder(page, append([]string{title}, pageSections...)...); err != nil {
			t.Fatal(err)
		}
		section := func(i int) string {
			_, s, _ := strings.Cut(page, pageSections[i]+"\n")
			if i+1 < len(pageSections) {
				s, _, _ = strings.Cut(s, pageSections[i+1]+"\n")
			}
			return s
		}
		pass := section(0)
		for _, s := range q.SLOs {
			row := regexp.MustCompile("(?m)^\\| (.+?) \\| `" + s.SLI + " ").FindStringSubmatch(pass)
			if row == nil {
				t.Errorf("the pass table lacks %s", s.SLI)
			} else if strings.Contains(row[1], "_") || len(strings.Fields(row[1])) < 3 {
				t.Errorf("%s is not said in plain words: %q", s.SLI, row[1])
			}
		}
		for _, h := range q.Answer {
			if !strings.Contains(pass, h) {
				t.Errorf("the pass section does not say that %q must be written", h)
			}
		}
		steps := numbered.FindAllStringSubmatch(section(1), -1)
		if len(steps) < 2 || steps[0][1] != "1" {
			t.Errorf("Do this needs numbered steps, has %d", len(steps))
		}
		if !strings.Contains(section(1), "quest check "+q.ID) {
			t.Error("the steps do not say how to check")
		}
		if h := leaks(q, page); h != "" {
			t.Errorf("gives away a hint or the review: %q", h)
		}
	})
}

// TestQuestShowFits checks that quest show has the page's order and stays
// short enough to read without scrolling back.
func TestQuestShowFits(t *testing.T) {
	// A line that is only an address cannot be wrapped.
	address := regexp.MustCompile(`^\S*(https://|levels/)\S+$`)
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		got, err := Brief(root, l, q, &QuestRecord{}, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := inOrder(got, q.ID+" · "+q.Title, "You pass when", "Do this", "quest check "+q.ID); err != nil {
			t.Error(err)
		}
		lines := strings.Split(strings.TrimRight(got, "\n"), "\n")
		if len(lines) > maxBriefLines {
			t.Errorf("%d lines, want at most %d", len(lines), maxBriefLines)
		}
		for _, line := range lines {
			if n := utf8.RuneCountInString(line); n > maxBriefWidth && !address.MatchString(strings.TrimSpace(line)) {
				t.Errorf("%d characters wide, want at most %d: %s", n, maxBriefWidth, line)
			}
		}
		if h := leaks(q, got); h != "" {
			t.Errorf("gives away a hint or the review: %q", h)
		}
	})
}
