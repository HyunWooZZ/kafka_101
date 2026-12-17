package quest

import (
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"time"
)

// RecordDir holds the learner's record: progress.json (best result per quest)
// and history.jsonl (every check, hint, and pledge). It is git-ignored so it
// never mixes with the course repository; `quest save` commits it on purpose,
// for the learner to push to their own repository.
const RecordDir = "record"

type Progress struct {
	// NoAI is the learner's declaration that they solve quests without AI
	// assistance. It cannot be enforced; it is shown as a badge.
	NoAI   bool                    `json:"no_ai"`
	Quests map[string]*QuestRecord `json:"quests"`

	path string
	// MovedFrom is set when progress was found at its old location
	// (.quest/progress.json) and moved into RecordDir.
	MovedFrom string `json:"-"`
}

type QuestRecord struct {
	Passed    bool               `json:"passed"`
	Score     int                `json:"score"`
	Attempts  int                `json:"attempts"`
	HintsUsed int                `json:"hints_used"`
	PassedAt  *time.Time         `json:"passed_at,omitempty"`
	LastSLI   map[string]float64 `json:"last_sli,omitempty"`
}

// Hints cost the points between the full score and the floor (a quarter of
// the points), spread over a quest's hints with weights rising linearly from
// 0.7 to 1.3: later hints give more away, so they cost more. Opening every
// hint leaves exactly the floor.
const (
	firstHintWeight = 0.7
	lastHintWeight  = 1.3
)

// HintCost is the points lost after opening the first used of n hints.
func HintCost(points, n, used int) int {
	used = min(used, n)
	if used <= 0 {
		return 0
	}
	sum := 0.0
	for i := range used {
		w := 1.0
		if n > 1 {
			w = firstHintWeight + (lastHintWeight-firstHintWeight)*float64(i)/float64(n-1)
		}
		sum += w
	}
	return int(math.Round(float64(points-floorScore(points)) * sum / float64(n)))
}

func floorScore(points int) int { return points / 4 }

func LoadProgress(root string) (*Progress, error) {
	p := &Progress{Quests: map[string]*QuestRecord{}, path: filepath.Join(root, RecordDir, "progress.json")}
	if err := p.moveOld(filepath.Join(root, ".quest", "progress.json")); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(p.path)
	if errors.Is(err, fs.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, p); err != nil {
		return nil, err
	}
	if p.Quests == nil {
		p.Quests = map[string]*QuestRecord{}
	}
	return p, nil
}

// moveOld moves progress saved by earlier versions, which kept it with the
// caches in .quest/, unless the record already exists.
func (p *Progress) moveOld(old string) error {
	if _, err := os.Stat(p.path); err == nil {
		return nil
	}
	if _, err := os.Stat(old); err != nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(p.path), 0o755); err != nil {
		return err
	}
	if err := os.Rename(old, p.path); err != nil {
		return err
	}
	p.MovedFrom = old
	return nil
}

func (p *Progress) Record(id string) *QuestRecord {
	r, ok := p.Quests[id]
	if !ok {
		r = &QuestRecord{}
		p.Quests[id] = r
	}
	return r
}

func (p *Progress) Save() error {
	if err := os.MkdirAll(filepath.Dir(p.path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(p.path, b, 0o644)
}

func (p *Progress) Total() int {
	t := 0
	for _, r := range p.Quests {
		t += r.Score
	}
	return t
}

// Pass marks the quest passed and keeps the best score. hints is the
// quest's number of hints.
func (r *QuestRecord) Pass(points, hints int) {
	score := points - HintCost(points, hints, r.HintsUsed)
	if !r.Passed || score > r.Score {
		r.Score = score
	}
	if !r.Passed {
		now := time.Now()
		r.PassedAt = &now
	}
	r.Passed = true
}

// Event is one line of history.jsonl.
type Event struct {
	Time  time.Time `json:"time"`
	Kind  string    `json:"kind"` // check, hint, or pledge
	Quest string    `json:"quest,omitempty"`
	// For checks: pass or fail, the quest's score afterwards, and the SLIs.
	Result string             `json:"result,omitempty"`
	Score  int                `json:"score,omitempty"`
	SLI    map[string]float64 `json:"sli,omitempty"`
	// For hints: which hint was revealed.
	Hint int `json:"hint,omitempty"`
}

// Log appends e to history.jsonl next to progress.json.
func (p *Progress) Log(e Event) error {
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p.path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(filepath.Dir(p.path), "history.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
