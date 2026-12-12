package studio

import (
	"errors"
	"hash/fnv"
	"os"
	"strconv"
	"sync"
	"time"
)

// Environment variables quest sets for quests that need a different fraud
// service. Learner programs do not read them; FraudCheck and CheckFraud do.
const (
	EnvFraudFailureRatio = "STUDIO_FRAUD_FAILURE_RATIO"
	EnvFraudCheckMs      = "STUDIO_FRAUD_CHECK_MS"
)

// ErrTryAgain means the fraud service could not decide right now. The same
// call succeeds later; retrying immediately does not help.
var ErrTryAgain = errors.New("fraud service busy, try again later")

// outage is how long CheckFraud keeps failing for an affected event,
// counted from the event's own event_time.
const outage = 10 * time.Second

var fraud = struct {
	once  sync.Once
	ratio float64
	cost  time.Duration
}{cost: time.Millisecond}

func fraudSettings() {
	fraud.once.Do(func() {
		if v, err := strconv.ParseFloat(os.Getenv(EnvFraudFailureRatio), 64); err == nil {
			fraud.ratio = v
		}
		if v, err := strconv.Atoi(os.Getenv(EnvFraudCheckMs)); err == nil && v >= 0 {
			fraud.cost = time.Duration(v) * time.Millisecond
		}
	})
}

// FraudCheck stands in for a call every event must go through before it
// counts (in a real studio, an anti-cheat or payment-risk service). It takes
// about a millisecond. Do not remove it: the quests measure whether your
// consumer keeps up with it in place.
func FraudCheck(ev GameEvent) {
	fraudSettings()
	time.Sleep(fraud.cost)
}

// CheckFraud is FraudCheck as the service really behaves from L8 on: for a
// small share of events it returns ErrTryAgain until ten seconds after
// the event happened (its event_time), so pass the whole event. Which events
// are affected, and until when, depends only on the event, so every
// instance gives the same answer.
func CheckFraud(ev GameEvent) error {
	FraudCheck(ev)
	if fraud.ratio <= 0 {
		return nil
	}
	h := fnv.New64a()
	h.Write([]byte(ev.EventID))
	if float64(h.Sum64()%1_000_000)/1_000_000 >= fraud.ratio {
		return nil
	}
	if time.Since(ev.EventTime) < outage {
		return ErrTryAgain
	}
	return nil
}
