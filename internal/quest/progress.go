package quest

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

type Progress struct {
	// NoAI is the learner's declaration that they solve quests without AI
	// assistance. It cannot be enforced; it is shown as a badge.
	NoAI   bool                    `json:"no_ai"`
	Quests map[string]*QuestRecord `json:"quests"`

	path string
}

type QuestRecord struct {
	Passed    bool               `json:"passed"`
	Score     int                `json:"score"`
	Attempts  int                `json:"attempts"`
	HintsUsed int                `json:"hints_used"`
	PassedAt  *time.Time         `json:"passed_at,omitempty"`
	LastSLI   map[string]float64 `json:"last_sli,omitempty"`
}

const hintPenalty = 5

func LoadProgress(root string) (*Progress, error) {
	p := &Progress{Quests: map[string]*QuestRecord{}, path: filepath.Join(root, ".quest", "progress.json")}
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

// Pass marks the quest passed and keeps the best score.
func (r *QuestRecord) Pass(points int) {
	score := max(points-r.HintsUsed*hintPenalty, points/4)
	if !r.Passed || score > r.Score {
		r.Score = score
	}
	if !r.Passed {
		now := time.Now()
		r.PassedAt = &now
	}
	r.Passed = true
}
