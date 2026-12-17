// quest is the learner's companion in the terminal.
//
//	quest status          levels, quests, and progress
//	quest show <id>       goal, SLA, and SLOs of a quest
//	quest check <id>      run and grade a quest
//	quest hint <id>       reveal the next hint (costs points)
//	quest pledge          declare a no-AI run
//	quest doctor          diagnose the lab environment
//	quest reset <level>   restore a level's starter code (add --notes to reset notes too)
//	quest save            commit your record (record/) to push to your own repository
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"kafka101/internal/quest"
)

// errNotPassed makes `quest check` exit with status 2 when the quest ran but
// did not pass, so scripts and CI can tell it apart from a broken environment.
var errNotPassed = errors.New("quest not passed")

// errPrepared makes `quest check` exit with status 3 when it only set up
// something for the learner to do (or asked for a prediction first).
var errPrepared = errors.New("quest prepared")

// Per-broker NodePorts of the lab cluster (see k8s/kafka.yaml).
var brokers = []string{"localhost:30093", "localhost:30094", "localhost:30095"}

func newCluster() *quest.Cluster {
	return &quest.Cluster{
		Brokers: brokers, Namespace: "kafka", Name: "studio", Pool: "broker", Nodes: 3,
		Logf: func(format string, a ...any) { fmt.Printf(format, a...) },
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, errNotPassed) {
			os.Exit(2)
		}
		if errors.Is(err, errPrepared) {
			os.Exit(3)
		}
		fmt.Fprintln(os.Stderr, "quest:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	root, err := findRoot()
	if err != nil {
		return err
	}
	levels, err := quest.LoadLevels(root)
	if err != nil {
		return err
	}
	prog, err := quest.LoadProgress(root)
	if err != nil {
		return err
	}
	if prog.MovedFrom != "" {
		fmt.Printf("📦 Moved your progress from %s to %s/. `quest save` keeps it in your own repository.\n\n",
			rel(root, prog.MovedFrom), quest.RecordDir)
	}
	cmd := "status"
	if len(args) > 0 {
		cmd = args[0]
	}
	needID := func() (*quest.Level, *quest.Quest, error) {
		if len(args) < 2 {
			return nil, nil, fmt.Errorf("usage: quest %s <quest-id>", cmd)
		}
		return quest.Find(levels, args[1])
	}

	switch cmd {
	case "status":
		status(levels, prog)
		return nil
	case "show":
		l, q, err := needID()
		if err != nil {
			return err
		}
		show(root, l, q, prog.Record(q.ID))
		return nil
	case "hint":
		_, q, err := needID()
		if err != nil {
			return err
		}
		return hint(q, prog)
	case "pledge":
		prog.NoAI = true
		fmt.Println("🧠 Pledged: you solve these quests without AI assistance. When stuck, use `quest hint` and the official docs.")
		if err := prog.Save(); err != nil {
			return err
		}
		return prog.Log(quest.Event{Kind: "pledge"})
	case "check":
		l, q, err := needID()
		if err != nil {
			return err
		}
		return check(root, l, q, prog)
	case "doctor":
		return doctor()
	case "reset":
		if len(args) < 2 {
			return errors.New("usage: quest reset <level-id> [--notes]")
		}
		l, err := quest.FindLevel(levels, args[1])
		if err != nil {
			return err
		}
		withNotes := len(args) > 2 && args[2] == "--notes"
		backup, err := quest.Reset(root, l, withNotes)
		if err != nil {
			return err
		}
		what := "code"
		if withNotes {
			what = "code and notes"
		}
		fmt.Printf("↩️  %s %s restored to the last commit. Your previous files are in %s\n", l.ID, what, rel(root, backup))
		return nil
	case "save":
		return save(root, prog)
	default:
		return fmt.Errorf("unknown command %q (status | show | check | hint | pledge | doctor | reset | save)", cmd)
	}
}

func status(levels []*quest.Level, prog *quest.Progress) {
	badge := ""
	if prog.NoAI {
		badge = "  🧠 no-AI run"
	}
	fmt.Printf("Partition Studio · score %d%s\n\n", prog.Total(), badge)
	icons := map[string]string{"tutorial": "🟢", "mission": "🔵", "boss": "💀", "quiz": "🧠"}
	for _, l := range levels {
		fmt.Printf("Act %d · %s %s  (📖 %s)\n", l.Act, l.ID, l.Title, l.Book)
		for _, q := range l.Quests {
			r := prog.Record(q.ID)
			mark := "⬜"
			if r.Passed {
				mark = "✅"
			}
			fmt.Printf("  %s %s %-6s %s  [%d/%d pts]\n", mark, icons[q.Type], q.ID, q.Title, r.Score, q.Points)
		}
		fmt.Println()
	}
	fmt.Println("Next: quest show <id> -> read the guide -> write your prediction in NOTES.md -> quest check <id>")
}

func show(root string, l *quest.Level, q *quest.Quest, r *quest.QuestRecord) {
	fmt.Printf("%s · %s (%s, %d pts)\n\n", q.ID, q.Title, q.Type, q.Points)
	fmt.Println(strings.TrimSpace(q.Goal))
	if l.SLA != "" {
		fmt.Printf("\n📜 SLA (the promise this level must keep)\n%s\n", indent(strings.TrimSpace(l.SLA)))
	}
	if len(q.SLOs) > 0 {
		fmt.Println("\n🎯 SLOs (how you are graded)")
		for _, s := range q.SLOs {
			fmt.Printf("  - %s %s %v %s\n      why: %s\n", s.SLI, s.Op, s.Target, s.Unit, s.Why)
		}
	}
	if len(q.Chaos) > 0 {
		fmt.Println("\n💀 Failures will be injected while your program runs.")
	}
	fmt.Printf("\n📖 Guide: %s\n📝 Notes: %s\n", l.Guide, rel(root, l.NotesPath()))
	if len(q.Predict) > 0 {
		fmt.Printf("   Fill before running: %s\n", strings.Join(q.Predict, ", "))
	}
	if len(q.Answer) > 0 {
		fmt.Printf("   Fill to pass: %s\n", strings.Join(q.Answer, ", "))
	}
	if r.HintsUsed > 0 {
		fmt.Printf("\n💡 Hints revealed so far:\n")
		for i := 0; i < r.HintsUsed && i < len(q.Hints); i++ {
			fmt.Printf("  %d. %s\n", i+1, strings.TrimSpace(q.Hints[i]))
		}
	}
}

func hint(q *quest.Quest, prog *quest.Progress) error {
	r := prog.Record(q.ID)
	if r.HintsUsed >= len(q.Hints) {
		fmt.Println("No more hints. Follow the official docs links in the guide.")
		return nil
	}
	r.HintsUsed++
	n := len(q.Hints)
	cost := quest.HintCost(q.Points, n, r.HintsUsed) - quest.HintCost(q.Points, n, r.HintsUsed-1)
	fmt.Printf("💡 Hint %d/%d (-%d pts when you pass)\n%s\n", r.HintsUsed, n, cost, strings.TrimSpace(q.Hints[r.HintsUsed-1]))
	if err := prog.Save(); err != nil {
		return err
	}
	return prog.Log(quest.Event{Kind: "hint", Quest: q.ID, Hint: r.HintsUsed})
}

func check(root string, l *quest.Level, q *quest.Quest, prog *quest.Progress) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runner := &quest.Runner{
		Root:    root,
		Cluster: newCluster(),
		Out:     os.Stdout,
	}
	r := prog.Record(q.ID)
	passed, prepared, sli, err := runner.Check(ctx, l, q)
	if err != nil {
		return err
	}
	if prepared {
		return errPrepared
	}
	r.Attempts++
	if sli != nil {
		r.LastSLI = sli
	}
	if passed {
		r.Pass(q.Points, len(q.Hints))
		fmt.Printf("\n🏆 %s passed! %d pts (%d hints used)\n", q.ID, r.Score, r.HintsUsed)
		if q.Review != "" {
			fmt.Printf("\n🔍 Review\n%s\n", indent(strings.TrimSpace(q.Review)))
		}
	} else {
		fmt.Printf("\n🔁 Not yet. Attempt %d. Stuck? `quest hint %s`\n", r.Attempts, q.ID)
	}
	if err := prog.Save(); err != nil {
		return err
	}
	result := "fail"
	if passed {
		result = "pass"
	}
	if err := prog.Log(quest.Event{Kind: "check", Quest: q.ID, Result: result, Score: r.Score, SLI: sli}); err != nil {
		return err
	}
	if !passed {
		return errNotPassed
	}
	return nil
}

// save commits the record so the learner can push it to their own
// repository. The course repository never receives it.
func save(root string, prog *quest.Progress) error {
	passed := 0
	for _, r := range prog.Quests {
		if r.Passed {
			passed++
		}
	}
	hash, err := quest.SaveRecord(root, fmt.Sprintf("Quest record: %d pts, %d passed", prog.Total(), passed))
	if errors.Is(err, quest.ErrNothingToSave) {
		fmt.Println("📦 Your record has not changed since the last save.")
		return nil
	}
	if err != nil {
		return err
	}
	fmt.Printf("📦 Saved your record (%s/) in commit %s. Push it to your own repository to keep it:\n", quest.RecordDir, hash)
	fmt.Println("     git push                                 if this repository is your fork")
	fmt.Println("     gh repo fork --remote && git push -u origin HEAD")
	fmt.Println("                                              if you opened the course repository itself")
	return nil
}

func doctor() error {
	ok := true
	for _, c := range quest.Doctor(context.Background(), newCluster()) {
		mark := "✅"
		if !c.OK {
			mark, ok = "❌", false
		}
		fmt.Printf("%s %-20s %s\n", mark, c.Name, c.Detail)
		if !c.OK && c.Fix != "" {
			fmt.Printf("   ↳ %s\n", c.Fix)
		}
	}
	if !ok {
		return errors.New("some checks failed")
	}
	fmt.Println("\nAll good. Happy questing.")
	return nil
}

func findRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "k8s", "kafka.yaml")); err == nil {
			if _, err := os.Stat(filepath.Join(dir, "levels")); err == nil {
				return dir, nil
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("run quest inside the Kafka Quest repository (k8s/kafka.yaml and levels/ not found)")
		}
		dir = parent
	}
}

func indent(s string) string {
	return "  " + strings.ReplaceAll(s, "\n", "\n  ")
}

func rel(root, p string) string {
	if r, err := filepath.Rel(root, p); err == nil {
		return r
	}
	return p
}
