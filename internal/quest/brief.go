package quest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A brief is what `quest show` prints: everything a learner needs while
// working on one quest, on one screen. What can be read from the level files
// (traffic, SLOs, where the TODOs are) is, so it cannot drift from what
// `quest check` plays and grades.

// guideSite is where the docs workflow publishes docs/ (mkdocs.yml, site_url).
const guideSite = "https://hyunwoozz.github.io/kafka_101/"

// Icons mark quest types in `quest status` and `quest show`.
var Icons = map[string]string{"tutorial": "🟢", "mission": "🔵", "boss": "💀", "quiz": "🧠", "exploration": "🗺️"}

// Todo is one TODO(<tag>) comment in a level's files.
type Todo struct {
	Tag  string // quest ID, plus the step's ID if it has one: L3-2b
	File string // relative to the repository root
	Line int
}

var todoTag = regexp.MustCompile(`TODO\((L\d+-\d+)([a-z]?)\)`)

// Todos lists the TODOs left in the level's files, in file and line order.
// Learners delete them as they go, so a quest may have none.
func (l *Level) Todos(root string) ([]Todo, error) {
	var todos []Todo
	err := filepath.WalkDir(l.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "build" || d.Name() == "bin" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() == "level.yaml" || d.Name() == l.Notes {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(b), "\n") {
			for _, m := range todoTag.FindAllStringSubmatch(line, -1) {
				todos = append(todos, Todo{Tag: m[1] + m[2], File: rel(root, p), Line: i + 1})
			}
		}
		return nil
	})
	return todos, err
}

// places returns where tag's TODOs are, one entry per file: "File.java:62, 113".
// If none is left, it falls back to the learner's files in the run.
func places(q *Quest, todos []Todo, tag string) []string {
	var at []string
	file := ""
	for _, t := range todos {
		if t.Tag != tag {
			continue
		}
		if t.File == file {
			at[len(at)-1] += fmt.Sprintf(", %d", t.Line)
			continue
		}
		file = t.File
		at = append(at, fmt.Sprintf("%s:%d", t.File, t.Line))
	}
	if len(at) == 0 && q.Run != nil {
		at = q.Run.learnerFiles()
	}
	return at
}

// learnerFiles are the files a run takes from the learner.
func (r *Run) learnerFiles() []string {
	var out []string
	for _, f := range slices.Concat([]string{r.Program, r.SQL, r.Rules, r.Connector, r.Rebalance, r.TopicFile, r.Mirror, r.ConsumerConfig}, r.Connectors, r.Users) {
		if f != "" {
			out = append(out, strings.TrimPrefix(f, "./"))
		}
	}
	return out
}

// Brief renders a quest for `quest show`. full adds the level's SLA and why
// each SLO has its target.
func Brief(root string, l *Level, q *Quest, rec *QuestRecord, full bool) (string, error) {
	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	notes, err := noteHeadings(l.NotesPath())
	if err != nil {
		return "", err
	}
	written, err := readNotes(l.NotesPath())
	if err != nil {
		return "", err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s · %s (%s, %d pts)\n\n%s\n", Icons[q.Type], q.ID, q.Title, q.Type, q.Points, strings.TrimSpace(q.Goal))
	if facts := runFacts(q.Run); len(facts) > 0 {
		fmt.Fprintf(&b, "\n🎮 The run: %s\n", strings.Join(facts, " · "))
		if len(q.Chaos) > 0 {
			b.WriteString("💀 Failures are injected while your program runs.\n")
		}
	}

	guide, err := os.ReadFile(filepath.Join(root, l.Guide))
	if err != nil {
		return "", err
	}
	own := questHeading(string(guide), q.ID)
	switch {
	case q.Type == "quiz":
		fmt.Fprintf(&b, "\n📖 Answer first, then compare with\n   %s\n", guideURL(l.Guide, "Why this way? / Other options"))
	case len(q.Read) > 0:
		b.WriteString("\n📖 Read first\n")
		for _, h := range q.Read {
			fmt.Fprintf(&b, "   %s\n      %s\n", h, guideURL(l.Guide, h))
		}
	case own == "":
		fmt.Fprintf(&b, "\n📖 Read first\n   %s\n", guideURL(l.Guide, ""))
	}
	if own != "" {
		fmt.Fprintf(&b, "\n🧰 In the guide for this quest: commands and details\n   %s\n", guideURL(l.Guide, own))
	}

	writeNotes := func(title string, headings []string, prompt bool) {
		if len(headings) > 0 {
			b.WriteString(title)
		}
		for _, h := range headings {
			mark := "⬜"
			if written[h] != "" {
				mark = "✅"
			}
			fmt.Fprintf(&b, "   %s %s  %s:%d\n", mark, h, rel(root, l.NotesPath()), notes[h].line)
			if prompt && written[h] == "" && notes[h].prompt != "" {
				fmt.Fprintf(&b, "      %s\n", strings.ReplaceAll(notes[h].prompt, "\n", "\n      "))
			}
		}
	}
	writeNotes("\n📝 Predict before you run\n", q.Predict, true)

	why := func(s SLO) {
		if full {
			fmt.Fprintf(&b, "        why: %s\n", s.Why)
		}
	}
	if len(q.Steps) > 0 {
		b.WriteString("\n🪜 Steps (quest check after each one shows which are done)\n")
		for _, s := range q.Steps {
			fmt.Fprintf(&b, "   %s. %s\n", s.ID, s.Title)
			for _, slo := range q.SLOs {
				if slices.Contains(s.SLOs, slo.SLI) {
					fmt.Fprintf(&b, "      🎯 %s\n", slo)
					why(slo)
				}
			}
			for _, at := range places(q, todos, q.ID+s.ID) {
				fmt.Fprintf(&b, "      ✏️  %s\n", at)
			}
		}
		if shared := q.sharedSLOs(); len(shared) > 0 {
			b.WriteString("   In every step\n")
			for _, slo := range shared {
				fmt.Fprintf(&b, "      🎯 %s\n", slo)
				why(slo)
			}
		}
	} else {
		if len(q.SLOs) > 0 {
			b.WriteString("\n🎯 SLOs (how you are graded)\n")
			for _, slo := range q.SLOs {
				fmt.Fprintf(&b, "   %s\n", slo)
				why(slo)
			}
		}
		if at := places(q, todos, q.ID); len(at) > 0 {
			fmt.Fprintf(&b, "\n✏️  Your code\n   %s\n", strings.Join(at, "\n   "))
		}
	}

	// What else the run takes, such as the file of an earlier quest.
	var also []string
	if q.Run != nil {
		shown := b.String()
		for _, f := range q.Run.learnerFiles() {
			if !strings.Contains(shown, f) {
				also = append(also, f)
			}
		}
	}
	if len(also) > 0 {
		fmt.Fprintf(&b, "\n📎 The run also uses\n   %s\n", strings.Join(also, "\n   "))
	}

	if full && l.SLA != "" {
		fmt.Fprintf(&b, "\n📜 SLA (the promise this level must keep)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(l.SLA), "\n", "\n   "))
	}

	writeNotes("\n📝 Write to pass\n", q.Answer, false)

	if rec.HintsUsed > 0 {
		b.WriteString("\n💡 Hints revealed so far\n")
		for i := 0; i < rec.HintsUsed && i < len(q.Hints); i++ {
			fmt.Fprintf(&b, "   %d. %s\n", i+1, strings.TrimSpace(q.Hints[i]))
		}
	}
	if rec.Passed && q.Review != "" {
		fmt.Fprintf(&b, "\n🔍 Review (you passed)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(q.Review), "\n", "\n   "))
	}
	fmt.Fprintf(&b, "\n▶ quest check %s", q.ID)
	if len(q.Hints) > rec.HintsUsed {
		fmt.Fprintf(&b, "\n  Stuck: quest hint %s", q.ID)
	}
	if !full && (l.SLA != "" || len(q.SLOs) > 0) {
		fmt.Fprintf(&b, "\n  The SLA, and why each SLO: quest show %s --full", q.ID)
	}
	b.WriteString("\n")
	return b.String(), nil
}

// Advice says what to look at after a check that did not pass: for a quest
// with steps, which are done and where the next one's code is; otherwise why
// each missed SLO matters. Boss fights have no steps on purpose: finding the
// cause is the exercise. It is empty when nothing was measured.
func Advice(root string, l *Level, q *Quest, sli map[string]float64) (string, error) {
	if sli == nil {
		return "", nil
	}
	missed := func(slos []SLO) (out []SLO) {
		for _, s := range slos {
			if v, ok := sli[s.SLI]; !ok || !s.Met(v) {
				out = append(out, s)
			}
		}
		return out
	}
	var b strings.Builder
	if len(q.Steps) == 0 {
		if m := missed(append([]SLO{completedSLO}, q.SLOs...)); len(m) > 0 {
			b.WriteString("\n🎯 Missed\n")
			for _, s := range m {
				if s.SLI == completedSLO.SLI {
					fmt.Fprintf(&b, "   %s: the run did not finish cleanly; the output above says where\n", s.SLI)
					continue
				}
				fmt.Fprintf(&b, "   %s: %s\n", s.SLI, s.Why)
			}
		}
		return b.String(), nil
	}

	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	// A step whose own SLO holds is only done if the run as a whole is sound:
	// a consumer that reads nothing duplicates nothing either.
	shared := missed(append([]SLO{completedSLO}, q.sharedSLOs()...))
	b.WriteString("\n🪜 Steps\n")
	for _, s := range shared {
		fmt.Fprintf(&b, "   ❌ in every step: %s\n", s.measured(sli))
	}
	for _, st := range q.Steps {
		var own []SLO
		for _, s := range q.SLOs {
			if slices.Contains(st.SLOs, s.SLI) {
				own = append(own, s)
			}
		}
		m := missed(own)
		switch {
		case len(m) > 0:
			fmt.Fprintf(&b, "   ❌ %s. %s\n", st.ID, st.Title)
			for _, s := range m {
				fmt.Fprintf(&b, "      %s\n", s.measured(sli))
			}
			for _, at := range places(q, todos, q.ID+st.ID) {
				fmt.Fprintf(&b, "      ✏️  %s\n", at)
			}
		case len(shared) > 0:
			fmt.Fprintf(&b, "   ❔ %s. %s (not proven until every step's SLOs hold)\n", st.ID, st.Title)
		default:
			fmt.Fprintf(&b, "   ✅ %s. %s\n", st.ID, st.Title)
		}
	}
	return b.String(), nil
}

// Current returns the quest the learner is on: the one they last checked or
// took a hint for, or, once that is passed, the next one not passed yet. It
// is nil when every quest is passed.
func Current(levels []*Level, p *Progress) (*Level, *Quest) {
	last := p.lastQuest()
	var firstL *Level
	var firstQ *Quest
	after := false
	for _, l := range levels {
		for i := range l.Quests {
			q := &l.Quests[i]
			after = after || q.ID == last
			if p.Record(q.ID).Passed {
				continue
			}
			if after {
				return l, q
			}
			if firstQ == nil {
				firstL, firstQ = l, q
			}
		}
	}
	return firstL, firstQ
}

// lastQuest returns the quest of the newest event in history.jsonl.
func (p *Progress) lastQuest() string {
	f, err := os.Open(filepath.Join(filepath.Dir(p.path), "history.jsonl"))
	if err != nil {
		return ""
	}
	defer f.Close()
	last := ""
	for sc := bufio.NewScanner(f); sc.Scan(); {
		var e Event
		if json.Unmarshal(sc.Bytes(), &e) == nil && e.Quest != "" {
			last = e.Quest
		}
	}
	return last
}

// sharedSLOs are the SLOs no step claims: they must hold in every step.
func (q *Quest) sharedSLOs() []SLO {
	var out []SLO
	for _, s := range q.SLOs {
		if !slices.ContainsFunc(q.Steps, func(st Step) bool { return slices.Contains(st.SLOs, s.SLI) }) {
			out = append(out, s)
		}
	}
	return out
}

func (s SLO) String() string {
	return fmt.Sprintf("%s %s %s", s.SLI, s.Op, fmtNum(s.Target, s.Unit))
}

func (s SLO) measured(sli map[string]float64) string {
	v, ok := sli[s.SLI]
	if !ok {
		return fmt.Sprintf("%s was not measured, want %s %s", s.SLI, s.Op, fmtNum(s.Target, s.Unit))
	}
	return fmt.Sprintf("%s is %s, want %s %s", s.SLI, fmtNum(v, s.Unit), s.Op, fmtNum(s.Target, s.Unit))
}

// runFacts describes a run's traffic and scale from its definition.
func runFacts(r *Run) []string {
	if r == nil {
		return nil
	}
	var f []string
	switch {
	case r.Kind == "cdc" || r.Kind == "masking":
		f = append(f, fmt.Sprintf("%s rows, %s changes at %s/s", thousands(int64(r.Players)), thousands(int64(r.Changes)), thousands(int64(r.Rate))))
	case r.Kind == "active_active":
		f = append(f, fmt.Sprintf("%s events at %s/s in each region", thousands(r.Events), thousands(int64(r.Rate))))
	case r.Events > 1:
		f = append(f, fmt.Sprintf("%s events at %s/s", thousands(r.Events), thousands(int64(r.Rate))))
	case r.Rate > 0: // runs that last as long as their incidents, not a number of events
		f = append(f, fmt.Sprintf("%s events/s", thousands(int64(r.Rate))))
	}
	if r.DuplicateRatio > 0 {
		f = append(f, percent(r.DuplicateRatio)+" delivered twice")
	}
	if r.LateRatio > 0 {
		f = append(f, fmt.Sprintf("%s up to %s late", percent(r.LateRatio), time.Duration(r.LateMaxDelayMs)*time.Millisecond))
	}
	if r.HotKeyRatio > 0 {
		f = append(f, percent(r.HotKeyRatio)+" from three players")
	}
	if r.BotRatio > 0 {
		f = append(f, percent(r.BotRatio)+" from bots")
	}
	if r.PoisonRatio > 0 {
		f = append(f, percent(r.PoisonRatio)+" poison")
	}
	if r.FraudFailureRatio > 0 {
		f = append(f, percent(r.FraudFailureRatio)+" told to try again later")
	}
	if r.FraudCheckMs > 0 {
		f = append(f, fmt.Sprintf("%d ms per fraud check", r.FraudCheckMs))
	}
	if r.DeclineRatio > 0 {
		f = append(f, percent(r.DeclineRatio)+" of payments declined")
	}
	if r.Topic.Partitions > 0 {
		f = append(f, fmt.Sprintf("%d partitions", r.Topic.Partitions))
	}
	if r.Instances > 0 {
		f = append(f, fmt.Sprintf("%d instances of your program", r.Instances))
	}
	if r.JobEvery.Duration > 0 {
		f = append(f, fmt.Sprintf("your job runs every %s", r.JobEvery.Duration))
	}
	if len(r.GroupProtocols) > 0 {
		f = append(f, "played once per protocol: "+strings.Join(r.GroupProtocols, ", "))
	}
	return f
}

func percent(ratio float64) string { return strconv.FormatFloat(ratio*100, 'g', 4, 64) + "%" }

func thousands(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

var notSlug = regexp.MustCompile(`[^\w\s-]`)
var slugSpace = regexp.MustCompile(`[-\s]+`)

// guideURL is the published page of a guide, at a heading if one is given
// (with the anchor MkDocs makes from it).
func guideURL(guide, heading string) string {
	u := guideSite + strings.TrimSuffix(strings.TrimPrefix(guide, "docs/"), ".md") + "/"
	if heading == "" {
		return u
	}
	slug := strings.ToLower(strings.TrimSpace(notSlug.ReplaceAllString(heading, "")))
	return u + "#" + slugSpace.ReplaceAllString(slug, "-")
}

var anyHeading = regexp.MustCompile(`(?m)^#{2,3} (.+)$`)

// questHeading returns the guide's heading for quest id ("🔵 L4-2 Fix the
// payment topic"), or "" if the guide has nothing beyond the brief.
func questHeading(guide, id string) string {
	named := regexp.MustCompile(`\b` + regexp.QuoteMeta(id) + `\b`)
	for _, m := range anyHeading.FindAllStringSubmatch(guide, -1) {
		if named.MatchString(m[1]) {
			return m[1]
		}
	}
	return ""
}

type noteHeading struct {
	line   int
	prompt string // the section's ">" lines
}

// noteHeadings returns where each section of NOTES.md starts and what it asks.
func noteHeadings(path string) (map[string]noteHeading, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]noteHeading{}
	cur := ""
	for i, line := range strings.Split(string(b), "\n") {
		t := strings.TrimSpace(line)
		if h, ok := strings.CutPrefix(t, "## "); ok {
			cur = strings.TrimSpace(h)
			out[cur] = noteHeading{line: i + 1}
		} else if p, ok := strings.CutPrefix(t, ">"); ok && cur != "" {
			n := out[cur]
			n.prompt = strings.TrimSpace(n.prompt + "\n" + strings.TrimSpace(p))
			out[cur] = n
		}
	}
	return out, nil
}
