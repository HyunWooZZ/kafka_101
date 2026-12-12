package studio

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestCheckFraud(t *testing.T) {
	fraudSettings()
	fraud.ratio, fraud.cost = 0.1, 0
	defer func() { fraud.ratio = 0 }()

	failing := 0
	for i := range 1000 {
		ev := GameEvent{EventID: fmt.Sprintf("e%d", i), EventTime: time.Now()}
		first := CheckFraud(ev)
		if first != nil && !errors.Is(first, ErrTryAgain) {
			t.Fatal(first)
		}
		if (CheckFraud(ev) == nil) != (first == nil) {
			t.Fatalf("%s: answers differ within the outage", ev.EventID)
		}
		if first != nil {
			failing++
			ev.EventTime = ev.EventTime.Add(-outage)
			if err := CheckFraud(ev); err != nil {
				t.Fatalf("%s still failing after the outage: %v", ev.EventID, err)
			}
		}
	}
	if failing < 50 || failing > 150 {
		t.Errorf("%d of 1000 events failing at ratio 0.1", failing)
	}
}
