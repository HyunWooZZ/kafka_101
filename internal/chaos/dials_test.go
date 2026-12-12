package chaos

import "testing"

func TestValidate(t *testing.T) {
	ok := Dials{Rate: 10, SchemaVersion: 1}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid dials rejected: %v", err)
	}
	bad := []Dials{
		{Rate: -1, SchemaVersion: 1},
		{Rate: 1, SchemaVersion: 4},
		{Rate: 1, SchemaVersion: 1, DuplicateRatio: 1.5},
		{Rate: 1, SchemaVersion: 1, PoisonRatio: -0.1},
		{Rate: 1, SchemaVersion: 1, LateMaxDelayMs: -5},
	}
	for _, d := range bad {
		if d.Validate() == nil {
			t.Errorf("invalid dials accepted: %+v", d)
		}
	}
}

func TestPatchMergesAndRejectsAtomically(t *testing.T) {
	b, err := NewBoard(Dials{Rate: 100, SchemaVersion: 1, HotKeyRatio: 0.2})
	if err != nil {
		t.Fatal(err)
	}
	d, err := b.Patch([]byte(`{"rate": 500}`))
	if err != nil {
		t.Fatal(err)
	}
	if d.Rate != 500 || d.HotKeyRatio != 0.2 {
		t.Errorf("patch did not merge: %+v", d)
	}
	if _, err := b.Patch([]byte(`{"rate": 1, "poison_ratio": 2}`)); err == nil {
		t.Fatal("invalid patch accepted")
	}
	if got := b.Get(); got.Rate != 500 {
		t.Errorf("rejected patch partially applied: %+v", got)
	}
}
