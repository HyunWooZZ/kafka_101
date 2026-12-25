package quest

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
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

var update = flag.Bool("update", false, "write docs/quests from the levels and guides")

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
		file := filepath.Join(root, "docs", "quests", q.ID+".md")
		want, err := renderPage(root, l, q)
		if err != nil {
			t.Fatal(err)
		}
		if *update {
			if err := os.WriteFile(file, []byte(want), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		page := string(b)
		if page != want {
			t.Error("the page is out of date: go test ./internal/quest -run TestQuestPages -update")
		}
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

// TestNoLeftoverPages checks that every page in docs/quests is a quest's. It
// asks the levels, not the subtests above, which may run for some quests only.
func TestNoLeftoverPages(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	quests := map[string]bool{}
	for _, l := range levels {
		for _, q := range l.Quests {
			quests[q.ID+".md"] = true
		}
	}
	pages, err := os.ReadDir(filepath.Join(root, "docs", "quests"))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pages {
		if !quests[p.Name()] {
			t.Errorf("docs/quests/%s belongs to no quest: delete it", p.Name())
		}
	}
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
		todos, err := l.Todos(root)
		if err != nil {
			t.Fatal(err)
		}
		acts := q.acts(len(places(q, todos, q.ID)) > 0)
		if n := len(regexp.MustCompile(`(?m)^   \d+\. `).FindAllString(got, -1)); n != len(acts) {
			t.Errorf("prints %d steps, want %d: %q", n, len(acts), acts)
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

// TestPlainSLOs checks that the plain sentence of every SLO says what its
// operator and target do: "at least" for a floor, a limit for a ceiling, and
// "no" or "every" only where nothing else is allowed.
func TestPlainSLOs(t *testing.T) {
	floor := regexp.MustCompile(`(?i)\bat least \{`)
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		for _, s := range q.SLOs {
			text, ok := plainSLOs[s.SLI]
			absolute := (s.Op == "<=" && s.Target == 0) || (s.Op == ">=" && s.Target == 1)
			switch {
			case !ok:
				t.Errorf("%s has no sentence in plainSLOs", s.SLI)
			case !strings.Contains(text, "{") && !absolute:
				t.Errorf("%q hides the target of %s", text, s)
			case strings.Contains(text, "{") && floor.MatchString(text) != (s.Op == ">="):
				t.Errorf("%q does not fit %s", text, s)
			}
		}
	})
}

// renderPage writes a quest's web page: the same facts as quest show, plus
// the guide's pictures and commands for it. Everything comes from level.yaml,
// the starter, and the guide, so a page is never edited by hand.
func renderPage(root string, l *Level, q *Quest) (string, error) {
	b, err := os.ReadFile(filepath.Join(root, l.Guide))
	if err != nil {
		return "", err
	}
	guide := string(b)
	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	notes, err := noteHeadings(l.NotesPath())
	if err != nil {
		return "", err
	}
	guideFile := "../levels/" + filepath.Base(l.Guide)
	link := func(heading string) string {
		_, anchor, _ := strings.Cut(guideURL(l.Guide, heading), "#")
		return fmt.Sprintf("[%s](%s#%s)", heading, guideFile, anchor)
	}
	own := guideSection(guide, questHeading(guide, q.ID))

	var p strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&p, format, a...) }
	w("# %s %s · %s\n\n", Icons[q.Type], q.ID, q.Title)
	w("%s%s · %d points · [%s %s](%s)\n\n", strings.ToUpper(q.Type[:1]), q.Type[1:], q.Points, l.ID, l.Title, guideFile)
	goal := markdown(q.Goal)
	if own != "" {
		goal = strings.Replace(goal, "are in the guide.", "are [below](#details).", 1)
	}
	first, rest := firstSentence(goal)
	w("**%s**%s\n", first, rest)

	w("\n%s\n\n", pageSections[0])
	if len(q.SLOs) > 0 {
		w("| Target | Measured as |\n|---|---|\n")
		for _, s := range q.SLOs {
			w("| %s | `%s` |\n", s.Plain(), strings.TrimSpace(s.String()))
		}
	}
	if q.Run != nil {
		w("\nThe run must also finish without an error.\n")
	}
	if len(q.Answer) > 0 {
		if len(q.SLOs) > 0 {
			w("\n")
		}
		if q.Type == "quiz" {
			w("%s: %s.\n", answersNeeded(q), strings.Join(q.Answer, ", "))
		} else {
			w("%s.\n", answersNeeded(q))
		}
	}

	w("\n%s\n\n", pageSections[1])
	step := 0
	next := func(format string, a ...any) {
		step++
		w("%d. %s\n", step, fmt.Sprintf(format, a...))
	}
	inNotes := func(do string, headings []string) {
		next("**%s** in `%s`:\n", do, rel(root, l.NotesPath()))
		for _, h := range headings {
			w("    - *%s*, line %d: %s\n", h, notes[h].line, markdown(notes[h].prompt))
		}
		w("\n")
	}
	pictured := append(slices.Clone(q.Read), sectionsFor(guide, q.ID)...)
	figures := false
	for _, h := range pictured {
		figures = figures || len(guideFigures(guide, h)) > 0
	}
	at := places(q, todos, q.ID)
	for _, a := range q.acts(len(at) > 0) {
		switch a {
		case actAnswer, actWrite:
			inNotes(string(a), q.Answer)
		case actPredict:
			inNotes(string(a), q.Predict)
		case actRead:
			var read []string
			for _, h := range q.Read {
				read = append(read, link(h))
			}
			if len(read) == 0 && own == "" {
				read = []string{fmt.Sprintf("[the guide of %s](%s)", l.ID, guideFile)}
			}
			switch {
			case len(read) > 0 && figures:
				next("**Read** %s. The pictures are [below](#pictures) too.\n", strings.Join(read, " and "))
			case len(read) > 0:
				next("**Read** %s.\n", strings.Join(read, " and "))
			default:
				next("**Read** [the details below](#details).\n")
			}
		case actSteps:
			next("**Change your code**, one step at a time. `quest check` says which steps are done.\n")
			for _, s := range q.Steps {
				w("    - **%s.** %s (`%s`)", s.ID, s.Title, strings.Join(s.SLOs, "`, `"))
				for _, at := range places(q, todos, q.ID+s.ID) {
					w("<br>%s", pagePlace(at))
				}
				w("\n")
			}
			w("\n")
		case actChange:
			next("**Change your code**\n")
			for _, at := range at {
				w("    - %s\n", pagePlace(at))
			}
			w("\n")
		case actCommands:
			next("**Run the commands** [below](#details) and watch what happens.\n")
		case actTask:
			next("**Do the task** with Kafka's command-line tools.\n")
		case actSetUp, actCheck, actAgain:
			next("**%s**\n\n    ```bash\n    quest check %s\n    ```\n", a, q.ID)
		case actCompare:
			next("**Compare** with %s", link(answersHeading))
		default:
			return "", fmt.Errorf("the page does not know the step %q", a)
		}
	}

	w("\n%s\n", pageSections[2])
	if figures {
		w("\n### Pictures\n")
		for _, h := range pictured {
			for i, f := range guideFigures(guide, h) {
				if i == 0 {
					w("\nFrom %s:\n", link(h))
				}
				w("\n%s\n", f)
			}
		}
	}
	if own != "" {
		own = strings.NewReplacer("](#", "]("+guideFile+"#", "](L", "](../levels/L").Replace(own)
		w("\n### Commands and notes\n\n%s\n", own)
	}
	if facts := runFacts(q.Run); len(facts) > 0 {
		w("\n### The run\n\n- %s\n", strings.Join(facts, "\n- "))
		if len(q.Chaos) > 0 {
			w("- failures while it runs\n")
		}
		for _, f := range q.Run.learnerFiles() {
			if !strings.Contains(p.String(), f) {
				w("- it also uses `%s`\n", f)
			}
		}
	}
	if len(q.SLOs) > 0 {
		w("\n### Why these targets\n\n")
		for _, s := range q.SLOs {
			w("- `%s`: %s\n", s.SLI, markdown(s.Why))
		}
		// Markdown needs an empty line before a list.
		w("\nWhat Partition Studio promised (the SLA):\n\n%s\n", strings.Replace(strings.TrimSpace(l.SLA), "\n- ", "\n\n- ", 1))
	}
	if q.Type == "quiz" {
		w("\nThe questions are the kind an interviewer asks. Writing the answer yourself, before you look, is the exercise.\n")
	}

	w("\n%s\n\n", pageSections[3])
	if n := len(q.Hints); n > 0 {
		w("- `quest hint %s` shows the next of %d hints. Each costs points when you pass, later ones more.\n", q.ID, n)
	}
	if len(q.Hints) == 0 && q.Type != "quiz" {
		w("- This quest has no hints. The ideas behind it are in [the guide of %s](%s).\n", l.ID, guideFile)
	}
	if q.Run != nil || q.Inspect != nil {
		w("- A check that does not pass says which target it missed.\n")
	}
	if q.Type != "quiz" {
		w("- `quest doctor` says whether the lab is healthy.\n")
	}
	w("- `quest show %s` prints this page's short version in the terminal. New to SLOs? [How grading works](../slo.md)\n", q.ID)
	// At the end: MkDocs takes a page's menu title only from a first line.
	w("\n<!-- Made from %s and %s. Do not edit; run: go test ./internal/quest -run TestQuestPages -update -->\n",
		rel(root, filepath.Join(l.dir, "level.yaml")), l.Guide)
	return p.String(), nil
}

// markdown puts a plain text on one line and escapes what a page would take
// for HTML or emphasis, except in code spans.
func markdown(s string) string {
	parts := strings.Split(strings.Join(strings.Fields(s), " "), "`")
	for i := 0; i < len(parts); i += 2 {
		parts[i] = strings.NewReplacer("<", "&lt;", "*", `\*`).Replace(parts[i])
	}
	return strings.Join(parts, "`")
}

// pagePlace formats a place in the starter: `file`, line 76.
func pagePlace(at string) string {
	file, line, ok := strings.Cut(at, ":")
	switch {
	case !ok:
		return "`" + file + "`"
	case strings.Contains(line, ","):
		return "`" + file + "`, lines " + line
	}
	return "`" + file + "`, line " + line
}

// firstSentence splits a goal after its first sentence.
func firstSentence(s string) (first, rest string) {
	for i := 0; i+2 < len(s); i++ {
		if strings.IndexByte(".?!", s[i]) >= 0 && s[i+1] == ' ' && s[i+2] >= 'A' && s[i+2] <= 'Z' {
			return s[:i+1], s[i+1:]
		}
	}
	return s, ""
}

// guideSection returns the text below a heading of a guide, up to the next
// heading of the same or a higher level.
func guideSection(guide, heading string) string {
	if heading == "" {
		return ""
	}
	var out []string
	level, code := 0, false
	for _, line := range strings.Split(guide, "\n") {
		if strings.HasPrefix(line, "```") {
			code = !code
		}
		marks := len(line) - len(strings.TrimLeft(line, "#"))
		isHeading := !code && marks > 0 && strings.HasPrefix(line[marks:], " ")
		switch {
		case isHeading && level == 0 && line[marks+1:] == heading:
			level = marks
		case isHeading && level > 0 && marks <= level:
			return strings.TrimSpace(strings.Join(out, "\n"))
		case level > 0:
			out = append(out, line)
		}
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

// picturesFor is a guide's heading followed by a comment that names a quest:
// <!-- pictures for L18-2 -->. It is for a section with a picture that a quest
// needs but does not list in its reading.
var picturesFor = regexp.MustCompile(`(?m)^### (.+)\n\n<!-- pictures for (L\d+-\d+) -->$`)

// sectionsFor returns the headings whose comment names the quest.
func sectionsFor(guide, id string) []string {
	var out []string
	for _, m := range picturesFor.FindAllStringSubmatch(guide, -1) {
		if m[2] == id {
			out = append(out, m[1])
		}
	}
	return out
}

// guideFigure is a picture in a guide and the numbered list that explains it.
var guideFigure = regexp.MustCompile(`(?m)^!\[[^\]]+\]\(\.\./figures/[\w-]+\.svg\)\n\n(?:\d+\. .+\n)+`)

// guideFigures returns the pictures of the guide's section under heading, each
// with its list.
func guideFigures(guide, heading string) []string {
	figures := guideFigure.FindAllString(guideSection(guide, heading)+"\n", -1)
	for i := range figures {
		figures[i] = strings.TrimSpace(figures[i])
	}
	return figures
}
