package figures

import (
	"flag"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "write the .svg files")

// TestFigures checks that nothing in a picture overlaps or is cut off, and
// that the .svg files are current.
func TestFigures(t *testing.T) {
	for _, f := range All() {
		t.Run(f.Name, func(t *testing.T) {
			for _, e := range f.errs {
				t.Error(e)
			}
			for i, a := range f.boxes {
				if a.x0 < 4 || a.x1 > width-4 || a.y0 < 2 || a.y1 > f.h-2 {
					t.Errorf("%q is cut off", a.what)
				}
				for _, l := range f.lines {
					if a.crosses(l) {
						t.Errorf("%s crosses %q", l.what, a.what)
					}
				}
				for _, b := range f.boxes[i+1:] {
					if a.overlaps(b) {
						t.Errorf("%q overlaps %q", a.what, b.what)
					}
				}
			}
			for i, a := range f.bars {
				for _, b := range f.bars[i+1:] {
					if a.overlaps(b) {
						t.Errorf("%s overlaps %s", a.what, b.what)
					}
				}
			}
			if *update {
				if err := os.WriteFile(f.Name+".svg", []byte(f.SVG()), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			b, err := os.ReadFile(f.Name + ".svg")
			if err != nil {
				t.Fatal(err)
			}
			if string(b) != f.SVG() {
				t.Error("out of date: go test ./docs/figures -update")
			}
		})
	}
}

// TestFiguresAreExplained checks how pictures are used: each one is in exactly
// one guide, with an alternative text and a list whose numbers are the
// picture's, it marks where things go wrong, and a quest page shows it.
func TestFiguresAreExplained(t *testing.T) {
	read := func(pattern string) string {
		files, err := filepath.Glob(pattern)
		if err != nil || len(files) == 0 {
			t.Fatalf("no %s: %v", pattern, err)
		}
		var all strings.Builder
		for _, name := range files {
			b, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			all.Write(b)
			all.WriteString("\n")
		}
		return all.String()
	}
	guides, quests := read("../levels/*.md"), read("../quests/*.md")
	use := regexp.MustCompile(`(?m)^!\[([^\]]*)\]\(\.\./figures/([\w-]+)\.svg\)\n\n((?:\d+\. .+\n)*)`)
	used := map[string][][]string{}
	for _, m := range use.FindAllStringSubmatch(guides, -1) {
		used[m[2]] = append(used[m[2]], m)
	}
	drawn := map[string]bool{}
	for _, f := range All() {
		drawn[f.Name] = true
		t.Run(f.Name, func(t *testing.T) {
			last, seen := 0, map[int]bool{}
			for _, n := range f.marks {
				if seen[n] {
					t.Errorf("number %d is there twice", n)
				}
				seen[n], last = true, max(last, n)
			}
			if len(seen) != last || last < 2 {
				t.Errorf("the numbers are not 1 to %d: %v", last, f.marks)
			}
			if !f.wrong {
				t.Error("does not show where it goes wrong")
			}
			if len(used[f.Name]) != 1 {
				t.Fatalf("is in %d guides, want 1", len(used[f.Name]))
			}
			alt, list := used[f.Name][0][1], used[f.Name][0][3]
			if len(alt) < 60 {
				t.Errorf("alternative text says too little: %q", alt)
			}
			if n := strings.Count(list, "\n"); n != last {
				t.Errorf("the guide explains %d steps, the picture has %d", n, last)
			}
			if !strings.Contains(quests, "../figures/"+f.Name+".svg") {
				t.Error("no quest page shows it: is its section in a quest's read list?")
			}
		})
	}
	for name := range used {
		if !drawn[name] {
			t.Errorf("a guide uses %s, which nobody draws", name)
		}
	}
	files, err := filepath.Glob("*.svg")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		if !drawn[strings.TrimSuffix(name, ".svg")] {
			t.Errorf("nobody draws %s any more: delete it", name)
		}
	}
}

// The site's script finds the dark colors by the text of their media query. If
// the two differ, Safari shows every picture in light colors and Chrome hides it.
func TestScriptFindsTheDarkColors(t *testing.T) {
	js, err := os.ReadFile("../assets/pictures.js")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`\.svg\.replace\("([^"]+)"`).FindSubmatch(js)
	if m == nil {
		t.Fatal("pictures.js no longer replaces the media query of the dark colors; update this test")
	}
	// The script replaces the first one only.
	if query := string(m[1]); strings.Count(style, query) != 1 || strings.Count(style, "prefers-color-scheme") != 1 {
		t.Errorf("the style in draw.go must have %q exactly once, and no other color scheme query", query)
	}
}
