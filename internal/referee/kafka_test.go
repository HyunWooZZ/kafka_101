package referee

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/ledger"
	"kafka101/internal/sim"
)

// fakeKafka starts an in-memory Kafka with the given topics (three
// partitions each) and returns its addresses and a client.
func fakeKafka(t *testing.T, topics ...string) ([]string, *kgo.Client) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topics...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return c.ListenAddrs(), cl
}

func send(t *testing.T, cl *kgo.Client, topic, key string, value []byte) {
	t.Helper()
	r := &kgo.Record{Topic: topic, Key: []byte(key), Value: value}
	if err := cl.ProduceSync(t.Context(), r).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func event(id string, at time.Time) []byte {
	b, _ := json.Marshal(sim.Event{EventID: id, PlayerID: "p1", Type: sim.Login, EventTime: at})
	return b
}

func writeLedger(t *testing.T, rows ...ledger.Row) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ledger.csv")
	w, err := ledger.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		w.Append(r)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCheckTopicCountsEveryKindOfDamage(t *testing.T) {
	brokers, cl := fakeKafka(t, "game.events")
	at := time.Now().Add(-time.Second).Truncate(time.Millisecond)
	var rows []ledger.Row
	for i := range 5 {
		rows = append(rows, ledger.Row{EventID: fmt.Sprintf("e%d", i), Key: "p1", EventTime: at})
	}
	path := writeLedger(t, rows...)
	// e0 to e2 arrive, e1 three times; e3 and e4 are lost.
	for _, id := range []string{"e0", "e1", "e1", "e2", "e1"} {
		send(t, cl, "game.events", id, event(id, at))
	}
	send(t, cl, "game.events", "x", event("never-sent", at))
	send(t, cl, "game.events", "x", []byte("{not json"))

	rep, err := CheckTopic(t.Context(), brokers, "game.events", path, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Expected != 5 || rep.Records != 7 || rep.Lost != 2 || rep.Duplicates != 2 || rep.Unknown != 1 || rep.Unparseable != 1 {
		t.Errorf("report %+v, want 5 expected, 7 records, 2 lost, 2 duplicates, 1 unknown, 1 unparseable", rep)
	}
	if fmt.Sprint(rep.LostSample) != "[e3 e4]" {
		t.Errorf("lost sample %v, want e3 and e4", rep.LostSample)
	}
	if got := rep.SLI["delivered_ratio"]; got != 0.6 {
		t.Errorf("delivered_ratio = %v, want 0.6", got)
	}
}

func TestCheckTopicKeep(t *testing.T) {
	brokers, cl := fakeKafka(t, "game.purchases")
	at := time.Now()
	path := writeLedger(t,
		ledger.Row{EventID: "buy", EventType: string(sim.Purchase), EventTime: at},
		ledger.Row{EventID: "login", EventType: string(sim.Login), EventTime: at})
	send(t, cl, "game.purchases", "p1", event("buy", at))
	purchases := func(r ledger.Row) bool { return r.EventType == string(sim.Purchase) }
	rep, err := CheckTopic(t.Context(), brokers, "game.purchases", path, purchases, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Expected != 1 || rep.Lost != 0 || rep.Unknown != 0 {
		t.Errorf("report %+v: an event keep refuses must not count as lost", rep)
	}
}

func TestReadTopic(t *testing.T) {
	brokers, cl := fakeKafka(t, "full", "empty")
	for i := range 50 {
		send(t, cl, "full", fmt.Sprint(i), []byte{byte(i)})
	}
	read := func(topic string, from map[int32]int64) int {
		n := 0
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		if err := ReadTopicFrom(ctx, brokers, topic, from, func(*kgo.Record) { n++ }); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := read("full", nil); n != 50 {
		t.Errorf("read %d of 50 records", n)
	}
	if n := read("empty", nil); n != 0 {
		t.Errorf("read %d records from an empty topic", n)
	}
	perPartition := map[int32]int64{}
	if err := ReadTopic(t.Context(), brokers, "full", func(r *kgo.Record) { perPartition[r.Partition] = r.Offset + 1 }); err != nil {
		t.Fatal(err)
	}
	if n := read("full", perPartition); n != 0 {
		t.Errorf("read %d records from the end offsets on", n)
	}
}

func TestCheckDLQ(t *testing.T) {
	brokers, cl := fakeKafka(t, "game.events.dlq")
	poison := func(id, v string) ledger.Row {
		return ledger.Row{EventID: id, Kind: ledger.Poison, ValueHash: ledger.Hash([]byte(v))}
	}
	path := writeLedger(t, poison("bad1", "broken-1"), poison("bad2", "broken-2"), ledger.Row{EventID: "good", ValueHash: ledger.Hash([]byte("fine"))})
	send(t, cl, "game.events.dlq", "k", []byte("broken-1"))
	send(t, cl, "game.events.dlq", "k", []byte("broken-1")) // a copy after a crash is fine
	send(t, cl, "game.events.dlq", "k", []byte("fine"))     // a good event is not
	rep, err := CheckDLQ(t.Context(), brokers, "game.events.dlq", path)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Poison != 2 || rep.Records != 3 || rep.Missing != 1 || rep.Extra != 1 {
		t.Errorf("report %+v, want 2 poison, 3 records, 1 missing, 1 extra", rep)
	}
}

func TestCompareStats(t *testing.T) {
	want := map[string]*stats{
		"right":  {purchases: 2, spent: 20, matches: 1, wins: 1},
		"lost":   {purchases: 3, spent: 30, matches: 2},
		"twice":  {matches: 1, wins: 1},
		"amount": {purchases: 1, spent: 10},
		"absent": {matches: 2},
	}
	got := map[string]*stats{
		"right":  {purchases: 2, spent: 20, matches: 1, wins: 1},
		"lost":   {purchases: 2, spent: 20, matches: 2},
		"twice":  {matches: 2, wins: 2},
		"amount": {purchases: 1, spent: 11},
		"ghost":  {matches: 1},
	}
	rep := compareStats(want, got)
	// Missing: one purchase, two matches. Too many: a match and a win, and ghost's match.
	if rep.WrongPlayers != 5 || rep.MissingEffects != 3 || rep.DuplicateEffects != 3 {
		t.Errorf("report %+v, want 5 wrong players, 3 missing, 3 duplicate effects", rep)
	}
	// One lost and one doubled effect of the same player must not cancel out.
	rep = compareStats(map[string]*stats{"p": {purchases: 1, matches: 1}}, map[string]*stats{"p": {purchases: 0, matches: 2}})
	if rep.MissingEffects != 1 || rep.DuplicateEffects != 1 {
		t.Errorf("report %+v, want 1 missing and 1 duplicate", rep)
	}
}

func TestCheckTopicMatchOrderAndSkew(t *testing.T) {
	brokers, cl := fakeKafka(t, "game.events")
	at := time.Now()
	var rows []ledger.Row
	put := func(partition int32, id, match string, typ sim.EventType) {
		rows = append(rows, ledger.Row{EventID: id, EventTime: at})
		b, _ := json.Marshal(sim.Event{EventID: id, PlayerID: "p1", Type: typ, MatchID: match, EventTime: at})
		r := &kgo.Record{Topic: "game.events", Partition: partition, Value: b}
		if err := cl.ProduceSync(t.Context(), r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	put(0, "a1", "together", sim.MatchStart)
	put(0, "a2", "together", sim.MatchEnd)
	put(0, "b1", "split", sim.MatchStart)
	put(1, "b2", "split", sim.MatchEnd)
	put(0, "c2", "backwards", sim.MatchEnd)
	put(0, "c1", "backwards", sim.MatchStart)
	put(2, "d", "", sim.Login)
	put(0, "e1", "running", sim.MatchStart)
	rep, err := CheckTopic(t.Context(), brokers, "game.events", writeLedger(t, rows...), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.SplitMatches != 2 {
		t.Errorf("split matches = %d, want split and backwards", rep.SplitMatches)
	}
	if got := rep.SLI["busiest_partition_share"]; got != 0.75 {
		t.Errorf("busiest_partition_share = %v, want 0.75 (6 of 8)", got)
	}
}
