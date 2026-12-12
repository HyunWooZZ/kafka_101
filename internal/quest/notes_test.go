package quest

import (
	"os"
	"path/filepath"
	"testing"
)

func writeNotes(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "NOTES.md")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadNotesIgnoresPromptsAndComments(t *testing.T) {
	p := writeNotes(t, `# Title

> intro prompt

## Empty
> question only

<!-- a hint
spanning lines -->

## Inline comment
<!-- one line -->

## Answered
> question
My answer.

## Last
text at the end`)
	got, err := readNotes(p)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"Empty":          "",
		"Inline comment": "",
		"Answered":       "My answer.",
		"Last":           "text at the end",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("section %q = %q, want %q", k, got[k], v)
		}
	}
}

func TestMissingSections(t *testing.T) {
	p := writeNotes(t, "## A\n> q\n\n## B\n> q\nanswer\n")
	missing, err := missingSections(p, []string{"A", "B", "C"})
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 2 || missing[0] != "A" || missing[1] != "C" {
		t.Errorf("missing = %v, want [A C]", missing)
	}
}
