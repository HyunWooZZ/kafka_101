package schema

import (
	"context"
	"errors"
	"math/rand"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/sr/srfake"

	"kafka101/internal/sim"
)

func purchase() sim.Event {
	return sim.Event{
		EventID: "e1", Type: sim.Purchase, PlayerID: "p0000001", ServerID: "s01", SessionID: "p0000001-1",
		EventTime: time.UnixMilli(1_800_000_000_123).UTC(), ItemID: "gem_100", Amount: 1200, Platform: "ios",
	}
}

func TestRoundTrip(t *testing.T) {
	reg := srfake.New()
	defer reg.Close()
	enc, err := NewEncoder(reg.URL(), Subject("game.events"))
	if err != nil {
		t.Fatal(err)
	}
	dec, err := NewDecoder(reg.URL())
	if err != nil {
		t.Fatal(err)
	}
	for v := 1; v <= Versions; v++ {
		b, err := enc.Encode(purchase(), v)
		if err != nil {
			t.Fatalf("v%d: encode: %v", v, err)
		}
		if b[0] != 0 {
			t.Fatalf("v%d: magic byte %d, want 0", v, b[0])
		}
		got, err := dec.Decode(context.Background(), b)
		if err != nil {
			t.Fatalf("v%d: decode: %v", v, err)
		}
		want := purchase()
		want.SchemaVersion = v
		if v < 2 {
			want.Platform = "" // v1 has no platform
		}
		if got != want {
			t.Errorf("v%d: got %+v\nwant %+v", v, got, want)
		}
	}
}

func TestVersionsCompatibleUnderDefault(t *testing.T) {
	// Confluent's default, BACKWARD, accepts v2 and v3 after v1. That v3
	// gets in, although it breaks readers of amount, is L7's lesson.
	reg := srfake.New()
	defer reg.Close()
	enc, _ := NewEncoder(reg.URL(), Subject("game.events"))
	if err := enc.Register(context.Background(), 1, 2, 3); err != nil {
		t.Fatal(err)
	}
}

func TestPoison(t *testing.T) {
	reg := srfake.New()
	defer reg.Close()
	enc, _ := NewEncoder(reg.URL(), Subject("game.events"))
	dec, _ := NewDecoder(reg.URL())
	rng := rand.New(rand.NewSource(1))
	kinds := map[string]int{}
	for i := 0; i < 300; i++ {
		b, err := enc.Poison(rng, purchase(), 2)
		if err != nil {
			t.Fatal(err)
		}
		ev, err := dec.Decode(context.Background(), b)
		switch {
		case err == nil && ev.Amount < 0:
			kinds["negative amount"]++
		case errors.Is(err, ErrNotAvro):
			kinds["magic byte"]++
		case err != nil:
			kinds["unknown schema"]++
		default:
			t.Fatalf("poison decoded without error: %+v", ev)
		}
	}
	if len(kinds) != 3 {
		t.Errorf("poison kinds %v, want all three", kinds)
	}

	// A non-purchase has no amount to corrupt.
	login := purchase()
	login.Type, login.Amount, login.ItemID = sim.Login, 0, ""
	for i := 0; i < 50; i++ {
		b, _ := enc.Poison(rng, login, 1)
		if _, err := dec.Decode(context.Background(), b); err == nil {
			t.Fatal("a login cannot be value poison")
		}
	}
}
