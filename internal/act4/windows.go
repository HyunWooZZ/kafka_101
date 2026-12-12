package act4

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"kafka101/internal/ledger"
)

// SLINames are the SLIs Act 4's quests report.
var SLINames = []string{"wrong_windows", "result_delay_seconds"}

// Window is one cell of the dashboard: an event type in one tumbling
// window, by event time.
type Window struct {
	Start     time.Time
	EventType string
}

func (w Window) String() string {
	return w.Start.UTC().Format("15:04:05") + " " + w.EventType
}

// Expected counts the ledger's events per window of the given width, and
// notes when the last event of each window reached Kafka (arrived: event ID
// to the record's timestamp). Duplicates and poison records do not count.
func Expected(rows []ledger.Row, width time.Duration, arrived func(ledger.Row) time.Time) (map[Window]int, map[Window]time.Time) {
	counts := map[Window]int{}
	last := map[Window]time.Time{}
	for _, r := range rows {
		if r.Kind == ledger.Dup || r.Kind == ledger.Poison {
			continue
		}
		w := Window{r.EventTime.UTC().Truncate(width), r.EventType}
		counts[w]++
		if t := arrived(r); t.After(last[w]) {
			last[w] = t
		}
	}
	return counts, last
}

// Emit is one record of the dashboard's output topic.
type Emit struct {
	Key, Value []byte
	At         time.Time // the record's timestamp: when Flink wrote it
}

// Board is the dashboard as the output topic tells it: the latest count
// per window, and since when each window has shown its latest count.
type Board struct {
	Counts  map[Window]int
	Since   map[Window]time.Time
	Records int
	Bad     []string // records that are not a window's count
	Missing []string // value columns the records lack
}

// ReadBoard folds the output topic's records (in offset order per key)
// into the latest count per window. A record with no value deletes its
// window (an upsert sink's retraction).
func ReadBoard(emits []Emit) Board {
	b := Board{Counts: map[Window]int{}, Since: map[Window]time.Time{}}
	missing := map[string]bool{}
	for _, e := range emits {
		b.Records++
		if e.Value == nil {
			w, err := parseWindow(e.Key, missing)
			if err == nil {
				delete(b.Counts, w)
				b.Since[w] = e.At
			}
			continue
		}
		w, err := parseWindow(e.Value, missing)
		if err != nil {
			if len(b.Bad) < 3 {
				b.Bad = append(b.Bad, err.Error())
			}
			continue
		}
		var v map[string]any
		json.Unmarshal(e.Value, &v)
		n, ok := number(v["events"])
		if !ok {
			missing["events"] = true
			continue
		}
		if old, had := b.Counts[w]; !had || old != n {
			b.Since[w] = e.At
		}
		b.Counts[w] = n
	}
	for c := range missing {
		b.Missing = append(b.Missing, c)
	}
	sort.Strings(b.Missing)
	return b
}

func parseWindow(raw []byte, missing map[string]bool) (Window, error) {
	var v map[string]any
	if err := json.Unmarshal(raw, &v); err != nil {
		return Window{}, fmt.Errorf("not JSON: %.60q", raw)
	}
	start, ok1 := v["window_start"].(string)
	typ, ok2 := v["event_type"].(string)
	if !ok1 {
		missing["window_start"] = true
	}
	if !ok2 {
		missing["event_type"] = true
	}
	if !ok1 || !ok2 {
		return Window{}, fmt.Errorf("no window_start or event_type: %.60q", raw)
	}
	t, err := ParseTimestamp(start)
	if err != nil {
		return Window{}, err
	}
	return Window{t, typ}, nil
}

// ParseTimestamp reads a timestamp as Flink's JSON format writes it, in
// SQL ("2026-12-13 10:00:00") or ISO-8601 ("2026-12-13T10:00:00Z") style,
// as UTC.
func ParseTimestamp(s string) (time.Time, error) {
	s = strings.TrimSuffix(strings.Replace(s, "T", " ", 1), "Z")
	t, err := time.Parse("2006-01-02 15:04:05.999999999", s)
	if err != nil {
		return time.Time{}, fmt.Errorf("window_start %q is not a timestamp", s)
	}
	return t, nil
}

func number(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case string:
		i, err := strconv.Atoi(n)
		return i, err == nil
	}
	return 0, false
}

// Report compares the board with the expected counts over the windows that
// start at or after from and end at or before to.
type Report struct {
	Windows int           // windows graded
	Wrong   int           // graded windows whose latest count is wrong or missing
	Delay   time.Duration // worst time from a window's last event to its right count
	Sample  []string
}

// Grade compares the board with want, for the windows inside [from, to).
func Grade(b Board, want map[Window]int, lastArrival map[Window]time.Time, width time.Duration, from, to time.Time) Report {
	var r Report
	var keys []Window
	for w := range want {
		if !w.Start.Before(from) && !w.Start.Add(width).After(to) {
			keys = append(keys, w)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if !keys[i].Start.Equal(keys[j].Start) {
			return keys[i].Start.Before(keys[j].Start)
		}
		return keys[i].EventType < keys[j].EventType
	})
	for _, w := range keys {
		r.Windows++
		got, ok := b.Counts[w]
		if !ok || got != want[w] {
			r.Wrong++
			if len(r.Sample) < 5 {
				if ok {
					r.Sample = append(r.Sample, fmt.Sprintf("%s: shows %d, want %d", w, got, want[w]))
				} else {
					r.Sample = append(r.Sample, fmt.Sprintf("%s: missing, want %d", w, want[w]))
				}
			}
			continue
		}
		if d := b.Since[w].Sub(lastArrival[w]); d > r.Delay {
			r.Delay = d
		}
	}
	return r
}
