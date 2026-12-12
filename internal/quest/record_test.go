package quest

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSaveRecordCommitsOnlyTheRecord(t *testing.T) {
	root := t.TempDir()
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(name, body string) {
		t.Helper()
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run("init", "-q")
	run("config", "user.email", "learner@example.com")
	run("config", "user.name", "Learner")
	write(".gitignore", "record/\n")
	write("main.go", "package main\n")
	run("add", ".")
	run("commit", "-qm", "course")

	// Work in progress that must not end up in the record commit.
	write("main.go", "package main // half done\n")
	run("add", "main.go")
	write("record/progress.json", `{"quests":{}}`)

	if _, err := SaveRecord(root, "Quest record"); err != nil {
		t.Fatal(err)
	}
	if got := run("show", "--name-only", "--format=", "HEAD"); got != "record/progress.json" {
		t.Errorf("record commit contains %q", got)
	}
	if got := run("diff", "--cached", "--name-only"); got != "main.go" {
		t.Errorf("staged changes after save = %q, want main.go still staged", got)
	}
	if _, err := SaveRecord(root, "Quest record"); !errors.Is(err, ErrNothingToSave) {
		t.Errorf("second save: err = %v, want ErrNothingToSave", err)
	}

	write("record/history.jsonl", "{}\n")
	if _, err := SaveRecord(root, "Quest record"); err != nil {
		t.Fatal(err)
	}
	if got := run("show", "--name-only", "--format=", "HEAD"); got != "record/history.jsonl" {
		t.Errorf("second record commit contains %q", got)
	}
}
