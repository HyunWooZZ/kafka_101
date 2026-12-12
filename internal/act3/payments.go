package act3

import "hash/fnv"

// EnvDeclineRatio tells the learner's purchase service (Payments.java in
// L11) which share of payments the payment provider declines.
const EnvDeclineRatio = "KAFKA_QUEST_DECLINE_RATIO"

// Declined reports whether the payment for a purchase is declined: the same
// deterministic choice as Payments.java, by FNV-1a 64 of the event ID.
func Declined(eventID string, ratio float64) bool {
	h := fnv.New64a()
	h.Write([]byte(eventID))
	return float64(h.Sum64()%1000) < ratio*1000
}
