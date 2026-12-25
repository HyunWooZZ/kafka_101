// Package figures draws the pictures in the guides: who does what, in which
// order, and where it goes wrong. Each picture is a function in l*.go; the
// numbered circles in it match the numbered list below it in the guide.
//
//	go test ./docs/figures -update    draw docs/figures/*.svg again
package figures

import (
	"fmt"
	"html"
	"math"
	"strings"
	"unicode/utf8"
)

// Tone is what a color means, in every picture.
type Tone string

const (
	Blue   Tone = "blue"   // work of the first actor
	Orange Tone = "orange" // work of the second actor
	Green  Tone = "green"  // done, safe
	Red    Tone = "red"    // goes wrong
	Gray   Tone = "gray"   // waits, idle, or gone
)

// Sizes in the SVG's own units.
const (
	width     = 800.0
	left      = 150.0 // where time 0 is; lane names are to the left
	right     = 780.0 // where time 100 is
	laneH     = 74.0
	mapH      = 60.0
	headH     = 38.0
	barH      = 26.0
	markR     = 11.0
	fontSize  = 14.0
	charWidth = 0.56 // of the font size, for an average letter
)

// Fig is one picture: rows from top to bottom, time from left (0) to right
// (100). In a map (NewMap) rows are places or things, and left to right is
// where something goes.
type Fig struct {
	Name  string // file name, without .svg
	Title string // for screen readers
	rows  map[string]float64
	h     float64
	lane  float64         // height of a row
	back  strings.Builder // regions and lane lines, behind everything
	body  strings.Builder
	boxes []box // texts and circles
	bars  []box // bars and the cells of logs, without their texts
	lines []box // arrows, from (x0, y0) to (x1, y1)
	marks []int
	errs  []string
	wrong bool // shows where it goes wrong
}

type box struct {
	what           string
	x0, y0, x1, y1 float64
}

// New starts a picture. A row that begins with "# " is a heading that
// separates two cases; the others are actors.
func New(name, title string, rows ...string) *Fig {
	return newFig(name, title, laneH, true, rows)
}

// NewMap starts a picture of what is where: like New, without time lines.
func NewMap(name, title string, rows ...string) *Fig {
	return newFig(name, title, mapH, false, rows)
}

func newFig(name, title string, lane float64, lines bool, rows []string) *Fig {
	f := &Fig{Name: name, Title: title, rows: map[string]float64{}, h: 12, lane: lane}
	for _, r := range rows {
		if head, ok := strings.CutPrefix(r, "# "); ok {
			f.text(16, f.h+24, "start", "head", head)
			f.h += headH
			continue
		}
		id, label, ok := strings.Cut(r, "=")
		if !ok {
			label = id
		}
		y := f.h + lane/2
		f.rows[id] = y
		if lines {
			fmt.Fprintf(&f.back, `<line class="lane" x1="%g" y1="%g" x2="%g" y2="%g"/>`+"\n", left, y, right, y)
		}
		main, small, _ := strings.Cut(label, "|")
		if small == "" {
			f.text(16, y+5, "start", "name", main)
		} else {
			f.text(16, y-3, "start", "name", main)
			f.text(16, y+14, "start", "small", small)
		}
		f.h += lane
	}
	f.h += 12
	return f
}

func at(t float64) float64 { return lerp(left, right, t/100) }

// lerp is the point t of the way from a to b. The conversion matters: without
// it, Go may fuse the multiplication and the addition on arm64 but not on
// amd64, and the last digit of a picture would depend on who drew it.
func lerp(a, b, t float64) float64 { return a + float64((b-a)*t) }

func (f *Fig) y(row string) float64 {
	y, ok := f.rows[row]
	if !ok {
		panic(f.Name + ": no row " + row)
	}
	return y
}

func textWidth(s, class string) float64 {
	size := fontSize
	switch class {
	case "small":
		size = 12
	case "head":
		size = 15
	}
	w := charWidth
	if class == "head" || class == "name" {
		w = 0.6
	}
	return float64(utf8.RuneCountInString(s)) * size * w
}

func (f *Fig) text(x, y float64, anchor, class, s string) {
	w := textWidth(s, class)
	x0 := x
	switch anchor {
	case "middle":
		x0 = x - w/2
	case "end":
		x0 = x - w
	}
	f.boxes = append(f.boxes, box{s, x0, y - 11, x0 + w, y + 3})
	fmt.Fprintf(&f.body, `<text class="%s" x="%g" y="%g" text-anchor="%s">%s</text>`+"\n", class, round(x), y, anchor, html.EscapeString(s))
}

// overlaps reports whether two boxes share more than an edge.
func (b box) overlaps(o box) bool {
	const edge = 0.01 // neighbors may touch
	return b.x0 < o.x1-edge && o.x0 < b.x1-edge && b.y0 < o.y1-edge && o.y0 < b.y1-edge
}

// crosses reports whether line l touches the text in b.
func (b box) crosses(l box) bool {
	for i := range 101 {
		t := float64(i) / 100
		x, y := lerp(l.x0, l.x1, t), lerp(l.y0, l.y1, t)
		if x > b.x0-2 && x < b.x1+2 && y > b.y0-1 && y < b.y1+1 {
			return true
		}
	}
	return false
}

func round(x float64) float64 { return math.Round(float64(x*10)) / 10 }

// Bar is something that takes time, from t0 to t1, with a label inside.
func (f *Fig) Bar(row string, t0, t1 float64, tone Tone, label string) *Fig {
	y, x0, x1 := f.y(row), at(t0), at(t1)
	fmt.Fprintf(&f.body, `<rect class="%s" x="%g" y="%g" width="%g" height="%g" rx="5"/>`+"\n", tone, round(x0), y-barH/2, round(x1-x0), barH)
	f.bars = append(f.bars, box{fmt.Sprintf("bar %q on %s", label, row), x0, y - barH/2, x1, y + barH/2})
	if label != "" {
		if w := textWidth(label, "label"); w > x1-x0 {
			f.errs = append(f.errs, fmt.Sprintf("%q does not fit its bar: %.0f units more", label, (w-x1+x0)*100/(right-left)))
		}
		f.text((x0+x1)/2, y+5, "middle", "label", label)
	}
	f.wrong = f.wrong || tone == Red
	return f
}

// Step is the numbered circle n on a row at time t. Its label is above the
// row, or below it if it starts with "_"; a leading "<" or ">" puts it to the
// left or right of that point instead of centering it. A label that starts with
// "=" is on the row, right of the circle.
func (f *Fig) Step(n int, row string, t float64, tone Tone, label string) *Fig {
	x, y := at(t), f.y(row)
	f.marks = append(f.marks, n)
	f.boxes = append(f.boxes, box{fmt.Sprintf("step %d", n), x - markR, y - markR, x + markR, y + markR})
	fmt.Fprintf(&f.body, `<circle class="mark %s" cx="%g" cy="%g" r="%g"/><text class="num" x="%g" y="%g" text-anchor="middle">%d</text>`+"\n",
		tone, round(x), y, markR, round(x), y+4.5, n)
	f.wrong = f.wrong || tone == Red
	f.label(x, y, label)
	return f
}

func (f *Fig) label(x, y float64, label string) {
	if strings.Trim(label, "_<>") == "" {
		return
	}
	if s, ok := strings.CutPrefix(label, "="); ok {
		f.text(x+markR+6, y+5, "start", "label", s)
		return
	}
	dy := -19.0
	if s, ok := strings.CutPrefix(label, "_"); ok {
		label, dy = s, 29
	}
	anchor := "middle"
	switch label[0] {
	case '<':
		label, anchor, x = label[1:], "end", x+markR
	case '>':
		label, anchor, x = label[1:], "start", x-markR
	}
	f.text(x, y+dy, anchor, "label", label)
}

// Note is a label without a circle, placed like a Step's.
func (f *Fig) Note(row string, t float64, label string) *Fig {
	f.label(at(t), f.y(row), label)
	return f
}

// Crash is a red cross on a row.
func (f *Fig) Crash(row string, t float64, label string) *Fig {
	x, y := at(t), f.y(row)
	f.wrong = true
	fmt.Fprintf(&f.body, `<path class="cross" d="M%g %gl16 16m0 -16l-16 16"/>`+"\n", round(x-8), y-8)
	f.boxes = append(f.boxes, box{"crash", x - 8, y - 8, x + 8, y + 8})
	f.label(x, y, label)
	return f
}

// Arrow goes from one row to another.
func (f *Fig) Arrow(row0 string, t0 float64, row1 string, t1 float64, tone Tone) *Fig {
	l := f.between(row0, t0, row1, t1)
	f.wrong = f.wrong || tone == Red
	fmt.Fprintf(&f.body, `<path class="line %s" d="M%g %gL%g %g" marker-end="url(#%s-%s)"/>`+"\n", tone, l.x0, l.y0, l.x1, l.y1, f.Name, tone)
	return f
}

// Lost is an arrow that never arrives: it ends in a cross on its way.
func (f *Fig) Lost(row0 string, t0 float64, row1 string, t1 float64) *Fig {
	l := f.between(row0, t0, row1, t1)
	x, y := round(lerp(l.x0, l.x1, 0.8)), round(lerp(l.y0, l.y1, 0.8))
	f.wrong = true
	fmt.Fprintf(&f.body, `<path class="line red" d="M%g %gL%g %g"/><path class="cross thin" d="M%g %gl10 10m0 -10l-10 10"/>`+"\n", l.x0, l.y0, x, y, x-5, y-5)
	return f
}

// Flow is an arrow along a row, from t0 to t1, with a label above it.
func (f *Fig) Flow(row string, t0, t1 float64, tone Tone, label string) *Fig {
	x0, x1, y := round(at(t0)), round(at(t1)), f.y(row)
	f.wrong = f.wrong || tone == Red
	f.lines = append(f.lines, box{"flow on " + row, x0, y, x1, y})
	fmt.Fprintf(&f.body, `<path class="line %s" d="M%g %gL%g %g" marker-end="url(#%s-%s)"/>`+"\n", tone, x0, y, x1, y, f.Name, tone)
	if label != "" {
		f.text((x0+x1)/2, y-8, "middle", "small", label)
	}
	return f
}

// between is the line from one row to another, clear of what is on them.
func (f *Fig) between(row0 string, t0 float64, row1 string, t1 float64) box {
	gap := barH/2 + 2
	y0, y1 := f.y(row0), f.y(row1)
	if y1 < y0 {
		gap = -gap
	}
	l := box{fmt.Sprintf("arrow %s-%s", row0, row1), round(at(t0)), y0 + gap, round(at(t1)), y1 - gap}
	f.lines = append(f.lines, l)
	return l
}

// Ticks are n small dots on a row from t0 to t1: something that repeats.
func (f *Fig) Ticks(row string, t0, t1 float64, n int, tone Tone) *Fig {
	for i := range n {
		fmt.Fprintf(&f.body, `<circle class="%s" cx="%g" cy="%g" r="5"/>`+"\n", tone, round(at(lerp(t0, t1, float64(i)/float64(n-1)))), f.y(row))
	}
	return f
}

// Span shades the time from t0 to t1 on the rows from first to last, with a
// label at its top.
func (f *Fig) Span(first, last string, t0, t1 float64, tone Tone, label string) *Fig {
	x0, x1, y0, y1 := at(t0), at(t1), f.y(first)-f.lane/2+3, f.y(last)+f.lane/2-3
	fmt.Fprintf(&f.back, `<rect class="span %s" x="%g" y="%g" width="%g" height="%g" rx="4"/>`+"\n", tone, round(x0), y0, round(x1-x0), y1-y0)
	if label != "" {
		f.text((x0+x1)/2, y0+13, "middle", "small", label)
	}
	f.wrong = f.wrong || tone == Red
	return f
}

// Cell is one record of a Log.
type Cell struct {
	Label string
	Tone  Tone
}

const cellW = 34.0

// Log draws records side by side, starting at time t.
func (f *Fig) Log(row string, t float64, cells ...Cell) *Fig {
	x, y := at(t), f.y(row)
	for _, c := range cells {
		w := max(cellW, textWidth(c.Label, "label")+12)
		fmt.Fprintf(&f.body, `<rect class="cell %s" x="%g" y="%g" width="%g" height="%g"/>`+"\n", c.Tone, round(x), y-barH/2, round(w), barH)
		f.bars = append(f.bars, box{fmt.Sprintf("cell %q on %s", c.Label, row), x, y - barH/2, x + w, y + barH/2})
		f.text(x+w/2, y+5, "middle", "label", c.Label)
		x += w
		f.wrong = f.wrong || c.Tone == Red
	}
	return f
}

const style = `
.card{fill:#fff;stroke:#d0d7de}
text{font-family:system-ui,-apple-system,"Segoe UI",Roboto,"Noto Sans",sans-serif;font-size:14px;fill:#1f2328}
.head{font-size:15px;font-weight:700}.name{font-weight:600}.small{font-size:12px;fill:#59636e}
.num{font-size:13px;font-weight:700;fill:#fff}
.lane{stroke:#d0d7de;stroke-width:2}
rect.blue{fill:#d6e6ff;stroke:#2f6fd8}rect.orange{fill:#ffe3c7;stroke:#c2620c}rect.green{fill:#cdeed5;stroke:#23833f}
rect.red{fill:#ffd7d5;stroke:#c9302c}rect.gray{fill:#eceff2;stroke:#8b949e}
rect.span{stroke:none;opacity:.55}
.mark{stroke:none}circle.blue{fill:#2f6fd8}circle.orange{fill:#b85a08}circle.green{fill:#23833f}circle.red{fill:#c9302c}circle.gray{fill:#59636e}
.line{fill:none;stroke-width:2}
path.blue{stroke:#2f6fd8}path.orange{stroke:#b85a08}path.green{stroke:#23833f}path.red{stroke:#c9302c}path.gray{stroke:#59636e}
.tip-blue{fill:#2f6fd8}.tip-orange{fill:#b85a08}.tip-green{fill:#23833f}.tip-red{fill:#c9302c}.tip-gray{fill:#59636e}
.cross{fill:none;stroke:#c9302c;stroke-width:4;stroke-linecap:round}.thin{stroke-width:3}
@media (prefers-color-scheme:dark){
.card{fill:#1b2028;stroke:#3d444d}
text{fill:#e6edf3}.small{fill:#a5aeb8}.num{fill:#fff}
.lane{stroke:#3d444d}
rect.blue{fill:#1c3a66;stroke:#6ea8ff}rect.orange{fill:#5a3413;stroke:#f0a35e}rect.green{fill:#1a4a2a;stroke:#5ccb7b}
rect.red{fill:#642422;stroke:#ff8a84}rect.gray{fill:#30363d;stroke:#8b949e}
path.blue{stroke:#6ea8ff}path.orange{stroke:#f0a35e}path.green{stroke:#5ccb7b}path.red{stroke:#ff8a84}path.gray{stroke:#a5aeb8}
.tip-blue{fill:#6ea8ff}.tip-orange{fill:#f0a35e}.tip-green{fill:#5ccb7b}.tip-red{fill:#ff8a84}.tip-gray{fill:#a5aeb8}
.cross{stroke:#ff8a84}
}
`

// SVG returns the finished picture.
func (f *Fig) SVG() string {
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %g %g" width="%g" height="%g" role="img" aria-label="%s">`+"\n", width, f.h, width, f.h, html.EscapeString(f.Title))
	fmt.Fprintf(&b, "<title>%s</title>\n<style>%s</style>\n<defs>\n", html.EscapeString(f.Title), style)
	for _, t := range []Tone{Blue, Orange, Green, Red, Gray} {
		fmt.Fprintf(&b, `<marker id="%s-%s" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path class="tip-%s" d="M0 0L10 5L0 10z"/></marker>`+"\n", f.Name, t, t)
	}
	fmt.Fprintf(&b, "</defs>\n"+`<rect class="card" x="0.5" y="0.5" width="%g" height="%g" rx="8"/>`+"\n", width-1, f.h-1)
	b.WriteString(f.back.String())
	b.WriteString(f.body.String())
	b.WriteString("</svg>\n")
	return b.String()
}
