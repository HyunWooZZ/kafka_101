package figures

import (
	"flag"
	"os"
	"testing"
)

var update = flag.Bool("update", false, "write the .svg files")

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
					if a.x0 < b.x1 && b.x0 < a.x1 && a.y0 < b.y1 && b.y0 < a.y1 {
						t.Errorf("%q overlaps %q", a.what, b.what)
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
