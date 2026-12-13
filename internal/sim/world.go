// Package sim simulates players of a fictional online game and turns their
// state transitions into events. The world is driven by a single seeded RNG,
// so the same seed and the same sequence of dial changes yield the same
// sequence of events (event_time aside, which follows the wall clock).
package sim

import (
	"fmt"
	"hash/fnv"
	"math/rand"
	"time"
)

type EventType string

const (
	Login      EventType = "login"
	MatchStart EventType = "match_start"
	MatchEnd   EventType = "match_end"
	Purchase   EventType = "purchase"
	Logout     EventType = "logout"
)

// Player statuses, as the live-ops dashboard shows them.
const (
	StatusOffline = "offline"
	StatusLobby   = "lobby"
	StatusInMatch = "in_match"
)

// StatusAfter is a player's status right after an event of type t.
func StatusAfter(t EventType) string {
	switch t {
	case Logout:
		return StatusOffline
	case MatchStart:
		return StatusInMatch
	}
	return StatusLobby // login, match_end, purchase
}

// Event is the record value sent to Kafka. Schema v2 adds Platform.
type Event struct {
	EventID       string    `json:"event_id"`
	SchemaVersion int       `json:"schema_version"`
	Type          EventType `json:"event_type"`
	PlayerID      string    `json:"player_id"`
	ServerID      string    `json:"server_id"`
	SessionID     string    `json:"session_id"`
	EventTime     time.Time `json:"event_time"`
	MatchID       string    `json:"match_id,omitempty"`
	Result        string    `json:"result,omitempty"`
	ItemID        string    `json:"item_id,omitempty"`
	Amount        int64     `json:"amount,omitempty"`
	Platform      string    `json:"platform,omitempty"`
}

type state uint8

const (
	offline state = iota
	lobby
	inMatch
)

type player struct {
	id       string
	server   string
	platform string
	st       state
	session  string
	match    string
	sessions int
}

type item struct {
	id    string
	price int64
}

var items = []item{
	{"gem_100", 1200}, {"gem_550", 5900}, {"gem_1200", 11000},
	{"battle_pass", 9900}, {"skin_dragon", 15000}, {"booster_xp", 2500},
}

var platforms = []string{"pc", "ios", "android"}

// Suspect kinds: the cheating players of generator v4 (Act 4). Each player
// is one or neither, fixed by its ID, so a referee knows the truth without
// a log of who cheated.
const (
	Bot    = "bot"
	Abuser = "abuse"
)

// SuspectKind returns Bot for 0.3% of player IDs, Abuser for another 0.3%,
// and "" for everyone else: FNV-1a 64 of the ID, modulo 1000.
func SuspectKind(playerID string) string {
	h := fnv.New64a()
	h.Write([]byte(playerID))
	switch n := h.Sum64() % 1000; {
	case n < 3:
		return Bot
	case n < 6:
		return Abuser
	}
	return ""
}

// Suspects lists the indexes of the world's players of the given kind.
func (w *World) Suspects(kind string) []int {
	var out []int
	for i := range w.players {
		if SuspectKind(w.players[i].id) == kind {
			out = append(out, i)
		}
	}
	return out
}

// BotMatch plays one match of bot i: it starts and wins at once.
func (w *World) BotMatch(i int, now time.Time, schemaVersion int) [2]Event {
	p := &w.players[i]
	if p.st == offline {
		p.sessions++
		p.session = fmt.Sprintf("%s-%d", p.id, p.sessions)
	}
	p.st = lobby
	w.matches++
	match := fmt.Sprintf("m%09d", w.matches)
	start := w.event(p, now, schemaVersion)
	start.Type, start.MatchID = MatchStart, match
	end := w.event(p, now, schemaVersion)
	end.Type, end.MatchID, end.Result = MatchEnd, match, "win"
	return [2]Event{start, end}
}

// AbusePurchase makes abuser i buy the cheapest item, as card testers do.
func (w *World) AbusePurchase(i int, now time.Time, schemaVersion int) Event {
	p := &w.players[i]
	if p.st == offline {
		p.sessions++
		p.session = fmt.Sprintf("%s-%d", p.id, p.sessions)
	}
	p.st = lobby
	ev := w.event(p, now, schemaVersion)
	ev.Type, ev.ItemID, ev.Amount = Purchase, items[0].id, items[0].price
	return ev
}

func (w *World) event(p *player, now time.Time, schemaVersion int) Event {
	w.seq++
	ev := Event{
		EventID:       fmt.Sprintf("%x-%010d", uint32(w.seed), w.seq),
		SchemaVersion: schemaVersion,
		PlayerID:      p.id,
		ServerID:      p.server,
		SessionID:     p.session,
		EventTime:     now,
	}
	if schemaVersion >= 2 {
		ev.Platform = p.platform
	}
	return ev
}

type World struct {
	rng     *rand.Rand
	players []player
	seed    int64
	seq     uint64
	matches uint64
}

func NewWorld(seed int64, nPlayers, nServers int) *World {
	rng := rand.New(rand.NewSource(seed))
	ps := make([]player, nPlayers)
	for i := range ps {
		ps[i] = player{
			id:       fmt.Sprintf("p%07d", i),
			server:   fmt.Sprintf("s%02d", rng.Intn(nServers)),
			platform: platforms[rng.Intn(len(platforms))],
		}
	}
	return &World{rng: rng, players: ps, seed: seed}
}

// Rand exposes the world's RNG so that chaos decisions stay on the same
// deterministic stream.
func (w *World) Rand() *rand.Rand { return w.rng }

func (w *World) NumPlayers() int { return len(w.players) }

// Step advances player i by one transition and returns the resulting event.
func (w *World) Step(i int, now time.Time, schemaVersion int) Event {
	p := &w.players[i]
	w.seq++
	ev := Event{
		EventID:       fmt.Sprintf("%x-%010d", uint32(w.seed), w.seq),
		SchemaVersion: schemaVersion,
		PlayerID:      p.id,
		ServerID:      p.server,
		EventTime:     now,
	}
	if schemaVersion >= 2 {
		ev.Platform = p.platform
	}

	switch p.st {
	case offline:
		p.sessions++
		p.session = fmt.Sprintf("%s-%d", p.id, p.sessions)
		p.st = lobby
		ev.Type = Login
	case lobby:
		switch r := w.rng.Intn(100); {
		case r < 60:
			w.matches++
			p.match = fmt.Sprintf("m%09d", w.matches)
			p.st = inMatch
			ev.Type = MatchStart
			ev.MatchID = p.match
		case r < 75:
			it := items[w.rng.Intn(len(items))]
			ev.Type = Purchase
			ev.ItemID = it.id
			ev.Amount = it.price
		default:
			p.st = offline
			ev.Type = Logout
		}
	case inMatch:
		ev.Type = MatchEnd
		ev.MatchID = p.match
		ev.Result = "lose"
		if w.rng.Intn(2) == 0 {
			ev.Result = "win"
		}
		p.st = lobby
		p.match = ""
	}
	ev.SessionID = p.session
	return ev
}
