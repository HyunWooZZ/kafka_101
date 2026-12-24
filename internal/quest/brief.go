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
	"unicode/utf8"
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

// Brief renders a quest for `quest show`: what counts as passing, then what to
// do, in the order of the quest's web page (docs/quests), which holds the
// reading, the pictures, and the commands. full adds those links, the
// prediction's question, the level's SLA, and why each SLO has its target.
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
	fmt.Fprintf(&b, "%s %s · %s (%s, %d pts)\n\n%s\n", Icons[q.Type], q.ID, q.Title, q.Type, q.Points, wrap("", "", q.Goal))

	b.WriteString("\n🎯 You pass when\n")
	for _, s := range q.SLOs {
		b.WriteString(wrap("   ", "   ", fmt.Sprintf("%s (%s)", s.Plain(), s)) + "\n")
		if full {
			b.WriteString(wrap("     why: ", "     ", s.Why) + "\n")
		}
	}
	if len(q.Answer) > 0 {
		fmt.Fprintf(&b, "   %s\n", answersNeeded(q))
	}

	b.WriteString("\n👉 Do this\n")
	step := 0
	next := func(format string, a ...any) {
		step++
		fmt.Fprintf(&b, "   %d. %s\n", step, fmt.Sprintf(format, a...))
	}
	// inNotes is a step that writes sections of NOTES.md.
	inNotes := func(do string, headings []string) {
		if len(headings) > 1 {
			next("%s", do)
		}
		for _, h := range headings {
			mark := "⬜"
			if written[h] != "" {
				mark = "✅"
			}
			at := fmt.Sprintf("%s %s  %s:%d", mark, h, rel(root, l.NotesPath()), notes[h].line)
			if len(headings) == 1 {
				next("%s: %s", do, at)
			} else {
				fmt.Fprintf(&b, "      %s\n", at)
			}
			if full && written[h] == "" {
				b.WriteString(wrap("         ", "         ", notes[h].prompt) + "\n")
			}
		}
	}
	at := places(q, todos, q.ID)
	for _, a := range q.acts(len(at) > 0) {
		switch a {
		case actAnswer, actWrite:
			inNotes(string(a), q.Answer)
		case actPredict:
			inNotes(string(a), q.Predict)
		case actRead:
			next("%s %s", a, pageURL(q.ID))
			if full {
				for _, h := range q.Read {
					fmt.Fprintf(&b, "      %s\n         %s\n", h, guideURL(l.Guide, h))
				}
			}
		case actSteps:
			next("%s", a)
			for _, s := range q.Steps {
				b.WriteString(wrap("      "+s.ID+". ", "         ", fmt.Sprintf("%s (%s)", s.Title, strings.Join(s.SLOs, ", "))) + "\n")
				for _, at := range places(q, todos, q.ID+s.ID) {
					b.WriteString(wrap("         ", "         ", at) + "\n")
				}
			}
			alsoUsed(&b, q)
		case actChange:
			next("%s", a)
			for _, at := range at {
				b.WriteString(wrap("      ", "      ", at) + "\n")
			}
			alsoUsed(&b, q)
		case actCommands, actTask:
			next("%s", a)
		case actSetUp, actCheck, actAgain:
			next("%s: quest check %s", a, q.ID)
		case actCompare:
			next("%s with the guide\n      %s", a, guideURL(l.Guide, answersHeading))
		}
	}

	facts := runFacts(q.Run)
	if len(facts) > 0 {
		if len(q.Chaos) > 0 {
			facts = append(facts, "failures while it runs")
		}
		b.WriteString("\n" + wrap("🎮 The run: ", "   ", strings.Join(facts, " · ")) + "\n")
	}
	if full && l.SLA != "" {
		fmt.Fprintf(&b, "\n📜 SLA (the promise this level must keep)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(l.SLA), "\n", "\n   "))
	}
	if rec.HintsUsed > 0 {
		b.WriteString("\n💡 Hints revealed so far\n")
		for i := 0; i < rec.HintsUsed && i < len(q.Hints); i++ {
			fmt.Fprintf(&b, "   %d. %s\n", i+1, strings.TrimSpace(q.Hints[i]))
		}
	}
	if rec.Passed && q.Review != "" {
		fmt.Fprintf(&b, "\n🔍 Review (you passed)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(q.Review), "\n", "\n   "))
	}
	var more []string
	if len(q.Hints) > rec.HintsUsed {
		more = append(more, "Stuck? quest hint "+q.ID)
	}
	if !full && len(q.SLOs) > 0 {
		more = append(more, "Why these targets? quest show "+q.ID+" --full")
	}
	if len(more) > 0 {
		if len(facts) == 0 { // nothing separates this from the last step yet
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "💡 %s\n", strings.Join(more, " · "))
	}
	return b.String(), nil
}

// answersHeading is the guide's section that a quiz is compared with.
const answersHeading = "Why this way? / Other options"

// act is a step under "Do this". Its text is what quest show prints.
type act string

const (
	actAnswer   act = "Answer before you read anything"
	actRead     act = "Read"
	actPredict  act = "Predict"
	actSetUp    act = "Set up the data"
	actSteps    act = "Change your code, one step at a time"
	actChange   act = "Change your code"
	actCommands act = "Run the page's commands and watch what happens"
	actTask     act = "Do the task with Kafka's command-line tools"
	actWrite    act = "Write"
	actCheck    act = "Check"
	actAgain    act = "Check again"
	actCompare  act = "Compare"
)

// acts returns what to do in a quest, in order. quest show and the quest's
// page both print this list, each in its own form. code reports whether the
// quest has a place in the learner's files.
func (q *Quest) acts(code bool) []act {
	if q.Type == "quiz" {
		return []act{actAnswer, actCheck, actCompare}
	}
	out := []act{actRead}
	if len(q.Predict) > 0 {
		out = append(out, actPredict)
	}
	if q.prepares() {
		out = append(out, actSetUp)
	}
	switch {
	case len(q.Steps) > 0:
		out = append(out, actSteps)
	case code:
		out = append(out, actChange)
	case q.Type == "tutorial":
		out = append(out, actCommands)
	case q.prepares():
		out = append(out, actTask)
	}
	check := actCheck
	if q.prepares() {
		check = actAgain
	}
	switch {
	case len(q.Answer) == 0:
		return append(out, check)
	case q.Type == "exploration" && q.Run != nil:
		// These notes compare what the run measured. Other notes can be
		// written before the check, which saves a second run.
		return append(out, check, actWrite, actAgain)
	}
	return append(out, actWrite, check)
}

// alsoUsed adds what else the run takes, such as the file of an earlier quest.
func alsoUsed(b *strings.Builder, q *Quest) {
	if q.Run == nil {
		return
	}
	shown := b.String()
	for _, f := range q.Run.learnerFiles() {
		if !strings.Contains(shown, f) {
			fmt.Fprintf(b, "      The run also uses %s\n", f)
		}
	}
}

// prepares reports whether the first check only sets up the data that the
// learner then works on (see Runner.inspect).
func (q *Quest) prepares() bool {
	return q.Inspect != nil && (q.Inspect.Kind == "player_location" || q.Inspect.Kind == "fix_topic")
}

// answersNeeded says which NOTES.md sections must be written to pass.
func answersNeeded(q *Quest) string {
	if q.Type == "quiz" {
		return fmt.Sprintf("All %d answers are written in NOTES.md, in your own words", len(q.Answer))
	}
	return "Your " + strings.Join(q.Answer, " and ") + " is written in NOTES.md"
}

// wrap breaks text into lines of at most 100 characters: the first starts with
// first, the others with rest.
func wrap(first, rest, text string) string {
	const width = 100
	line := first
	var b strings.Builder
	for i, w := range strings.Fields(text) {
		switch {
		case i == 0:
		case utf8.RuneCountInString(line)+1+utf8.RuneCountInString(w) > width:
			b.WriteString(line + "\n")
			line = rest
		default:
			line += " "
		}
		line += w
	}
	return b.String() + line
}

// plainSLOs says what an SLI's target means in plain words. {n} is the
// target, {pct} the target as a percentage, {s} a target in milliseconds
// given in seconds.
var plainSLOs = map[string]string{
	"completed":                   "The run finishes without an error",
	"partitions":                  "The topic has at least {n} partitions",
	"replication_factor":          "Every partition has at least {n} replicas",
	"keyed_records":               "At least {n} records have a key",
	"unkeyed_records":             "No record is without a key",
	"answer_partition_correct":    "You named the partition that holds the player's events",
	"answer_events_correct":       "You counted the player's events correctly",
	"lost_events":                 "No event is lost",
	"duplicate_events":            "No event shows up twice",
	"latency_p99_ms":              "99 of 100 events reach Kafka within {s} s",
	"latency_max_ms":              "Even the slowest event reaches Kafka within {s} s",
	"busiest_partition_share":     "The busiest partition gets at most {pct} of the events",
	"split_matches":               "Every match has its start and end in one partition",
	"missing_effects":             "No event is missing from the result",
	"duplicate_effects":           "No event is counted twice",
	"drain_seconds":               "The backlog is gone within {n} s after the traffic ends",
	"wrong_player_status":         "Every player's status matches their latest event",
	"max_partition_stall_seconds": "No partition waits longer than {n} s with unread records",
	"max_lag_records":             "The group is never more than {n} records behind",
	"min_insync_replicas":         "A write needs at least {n} in-sync replicas",
	"unclean_leader_election":     "An out-of-sync replica can never become leader",
	"under_replicated_partitions": "Every replica has caught up with its leader",
	"cross_zone_read_ratio":       "At most {pct} of the bytes read come from another zone",
	"unexpected_records":          "The output topic holds nothing that does not belong there",
	"unparseable_events":          "Every record can be read through the registry",
	"wrong_subject_records":       "Every record's schema is registered under the topic's subject",
	"wrong_platform":              "Every player has the right platform",
	"unsafe_accepted":             "The registry accepts no unsafe change",
	"safe_rejected":               "The registry rejects no safe change",
	"wrong_verdicts":              "Your check gives the right answer in every case",
	"wrong_conversions":           "Every record is v3, with the same money as its source",
	"dlq_missing":                 "Every bad record is in the dead-letter topic",
	"dlq_extra":                   "No good event is in the dead-letter topic",
	"lost_rows":                   "No event is missing from the table",
	"duplicate_rows":              "No event is in the table twice",
	"freshness_seconds":           "The table is at most {n} s behind",
	"wrong_partitioning":          "The table is partitioned by day",
	"missing_columns":             "The result has every column its readers need",
	"max_files_per_partition":     "No partition has more than {n} data files",
	"snapshots":                   "The table keeps at most {n} snapshots",
	"failed_job_runs":             "Every run of your job succeeds",
	"mismatched_keys":             "Every player's row is exactly right",
	"retained_wal_mb":             "The replication slot holds back at most {n} MB of WAL",
	"raw_pii_records":             "No record in the topic shows personal data in the clear",
	"raw_pii_rows":                "No row in the table shows personal data in the clear",
	"broken_pseudonyms":           "Equal addresses have equal pseudonyms",
	"guessable_pseudonyms":        "No pseudonym can be found by hashing a list of addresses",
	"wrong_windows":               "Every window shows the right count",
	"result_delay_seconds":        "Every window is out within {n} s of its last event",
	"alert_precision":             "At least {pct} of your alerts name a real cheater",
	"alert_recall":                "At least {pct} of the cheaters get an alert",
	"alert_delay_seconds":         "Alerts come within {n} s of the evidence",
	"duplicate_alerts":            "No cheater is reported twice for the same reason",
	"missed_incidents":            "Every incident fires its alert",
	"false_alerts":                "No alert fires without its incident",
	"detection_seconds":           "Every alert fires within {n} s of the incident's start",
	"unauthorized_access":         "No team can read or write what is not theirs",
	"blocked_access":              "Every team can do its own job",
	"backfill_produce_mbps":       "The backfill writes at most {n} MB/s",
	"live_p99_ms":                 "99 of 100 live events are read within {s} s",
	"new_broker_share":            "The new broker holds at least {pct} of the replicas",
	"rebalance_seconds":           "The move is done within {n} s",
	"broker_removed":              "Broker 4 is gone from the cluster",
	"local_ratio":                 "At most {pct} of the topic is still on the brokers' disks",
	"retention_days":              "The topic keeps its events for at least {n} days",
	"skipped_events":              "No event is skipped after the failover",
	"reprocessed_events":          "At most {n} events are processed again",
}

// Plain says in plain words what the SLO asks for.
func (s SLO) Plain() string {
	return strings.NewReplacer(
		"{n}", thousands(int64(s.Target)),
		"{pct}", percent(s.Target),
		"{s}", strconv.FormatFloat(s.Target/1000, 'g', 4, 64),
	).Replace(plainSLOs[s.SLI])
}

// pageURL is the published web page of a quest.
func pageURL(id string) string { return guideSite + "quests/" + id + "/" }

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
