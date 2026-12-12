// Package chaos holds the runtime-adjustable knobs that quests turn to create
// trouble in the event stream.
package chaos

import (
	"encoding/json"
	"fmt"
	"sync"
)

type Dials struct {
	// Rate is the target number of events per second.
	Rate float64 `json:"rate"`
	// DuplicateRatio is the share of events sent twice with the same event_id.
	DuplicateRatio float64 `json:"duplicate_ratio"`
	// LateRatio is the share of events held back and sent up to LateMaxDelayMs later.
	LateRatio      float64 `json:"late_ratio"`
	LateMaxDelayMs int     `json:"late_max_delay_ms"`
	// HotKeyRatio is the share of events produced by a handful of hot players,
	// which piles traffic onto a few partitions.
	HotKeyRatio float64 `json:"hot_key_ratio"`
	// PoisonRatio is the share of records a careful consumer must not apply:
	// they do not parse, or (in Avro) carry an impossible value.
	PoisonRatio float64 `json:"poison_ratio"`
	// OfflineRatio is the share of events from clients that played offline
	// and sync now: their event_time is up to OfflineMaxDays days old, so
	// they land in old partitions of a table.
	OfflineRatio   float64 `json:"offline_ratio"`
	OfflineMaxDays int     `json:"offline_max_days"`
	// BotRatio is the share of events that come from bots (sim.Bot players):
	// a match they win at once. AbuseRatio is the share that comes from
	// payment abusers (sim.Abuser players): a cheap purchase. Both groups
	// play only through these dials while either is on.
	BotRatio   float64 `json:"bot_ratio"`
	AbuseRatio float64 `json:"abuse_ratio"`
	// SchemaVersion is the game event schema to write: 2 adds platform, 3
	// replaces amount with price (Avro only; JSON writes v2 for it).
	SchemaVersion int  `json:"schema_version"`
	Paused        bool `json:"paused"`
}

func (d Dials) Validate() error {
	if d.Rate < 0 {
		return fmt.Errorf("rate must be >= 0")
	}
	for name, v := range map[string]float64{
		"duplicate_ratio": d.DuplicateRatio,
		"late_ratio":      d.LateRatio,
		"hot_key_ratio":   d.HotKeyRatio,
		"poison_ratio":    d.PoisonRatio,
		"offline_ratio":   d.OfflineRatio,
		"bot_ratio":       d.BotRatio,
		"abuse_ratio":     d.AbuseRatio,
	} {
		if v < 0 || v > 1 {
			return fmt.Errorf("%s must be within [0, 1]", name)
		}
	}
	if d.LateMaxDelayMs < 0 {
		return fmt.Errorf("late_max_delay_ms must be >= 0")
	}
	if d.OfflineRatio > 0 && d.OfflineMaxDays < 1 {
		return fmt.Errorf("offline_max_days must be >= 1 when offline_ratio is set")
	}
	if d.SchemaVersion < 1 || d.SchemaVersion > 3 {
		return fmt.Errorf("schema_version must be 1, 2, or 3")
	}
	return nil
}

// Board is a concurrency-safe holder for the current dials.
type Board struct {
	mu sync.RWMutex
	d  Dials
}

func NewBoard(d Dials) (*Board, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return &Board{d: d}, nil
}

func (b *Board) Get() Dials {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.d
}

// Patch merges a partial JSON object into the current dials. Fields absent
// from the patch keep their values; an invalid result is rejected as a whole.
func (b *Board) Patch(patch []byte) (Dials, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	next := b.d
	if err := json.Unmarshal(patch, &next); err != nil {
		return b.d, err
	}
	if err := next.Validate(); err != nil {
		return b.d, err
	}
	b.d = next
	return next, nil
}
