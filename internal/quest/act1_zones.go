package quest

// Act 1's zone quest (run kind "zones", L4): a dashboard in zone-a reads
// game.events from the three-zone cluster (k8s/zones.yaml). Every byte a
// broker in another zone serves crosses zones, which clouds bill. The
// learner's broker.properties and consumer.properties decide whether the
// dashboard can read from the replica in its own zone (KIP-392).

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/referee"
)

// ZonesBrokers is the three-zone cluster's bootstrap from the dev container.
var ZonesBrokers = []string{"localhost:30292"}

// ZoneSLINames are the SLIs of zone quests.
var ZoneSLINames = []string{"cross_zone_read_ratio"}

// zoneOf is where node runs: node N in the Nth zone (k8s/zones.yaml). It is
// the truth the quest grades against, whatever the brokers say about
// themselves.
func zoneOf(node int32) string {
	return "zone-" + string(rune('a'+node))
}

func (r *Runner) runZones(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	path := filepath.Join(r.Root, run.ConsumerConfig)
	props, err := readProperties(path)
	if err != nil {
		return false, nil, err
	}
	opts, err := zoneConsumerOpts(props)
	if err != nil {
		r.printf("❌ %s: %v\n", rel(r.Root, path), err)
		return false, map[string]float64{"completed": 0}, nil
	}

	// cluster.sh restarts the nodes if broker.properties changed.
	if err := r.start(ctx, "zones"); err != nil {
		return false, nil, err
	}
	zones := &Cluster{Brokers: ZonesBrokers, Namespace: r.Cluster.Namespace, Name: "zones", Nodes: 3, Logf: r.Cluster.Logf}
	if err := zones.WaitHealthy(ctx, "", 3*time.Minute); err != nil {
		return false, nil, err
	}
	r.printZones(ctx)
	if err := zones.ResetTopic(ctx, run.Topic); err != nil {
		return false, nil, err
	}

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	r.printf("🎮 Game servers send %d events at %.0f/s; the dashboard in %s reads them as they arrive\n",
		run.Events, run.Rate, run.Zone)
	served := &servedBytes{byNode: map[int32]int64{}}
	readCtx, stopReading := context.WithCancel(ctx)
	defer stopReading()
	until := make(chan map[int32]int64, 1)
	var readErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		readErr = readFromZone(readCtx, opts, served, run.Topic.Name, until)
	}()
	if err := produceTraffic(ctx, ZonesBrokers, run.Topic.Name, run, board, ledgerPath); err != nil {
		return false, nil, err
	}
	ends, err := zoneEndOffsets(ctx, run.Topic.Name)
	if err != nil {
		return false, nil, err
	}
	until <- ends
	drained := make(chan struct{})
	go func() { wg.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(run.DrainTimeout.Duration):
		r.printf("⏰ The dashboard had not read every event %s after the last one was sent\n", run.DrainTimeout.Duration)
		stopReading()
		<-drained
	}
	if readErr != nil && readCtx.Err() == nil {
		return false, nil, readErr
	}

	sli := map[string]float64{"completed": 1}
	total, cross := int64(0), int64(0)
	nodes := make([]int32, 0, len(served.byNode))
	for n := range served.byNode {
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	r.printf("📦 Bytes the dashboard read, by the broker that served them:\n")
	for _, n := range nodes {
		b := served.byNode[n]
		total += b
		where := "same zone"
		if zoneOf(n) != run.Zone {
			cross += b
			where = "another zone"
		}
		r.printf("   node %d (%s): %s (%s)\n", n, zoneOf(n), mib(b), where)
	}
	if total == 0 {
		r.printf("❌ The dashboard read nothing\n")
		sli["completed"] = 0
		return r.printSLOs(q, sli), sli, nil
	}
	sli["cross_zone_read_ratio"] = float64(cross) / float64(total)

	r.printf("⚖️  Grading: %s against the game servers' events\n", run.Topic.Name)
	rep, err := referee.CheckTopic(ctx, ZonesBrokers, run.Topic.Name, ledgerPath, nil, referee.JSON)
	if err != nil {
		return false, nil, err
	}
	sli["lost_events"] = float64(rep.Lost)
	r.printf("\n   events %d · lost %d · read across zones %.0f%%\n\n", rep.Expected, rep.Lost, sli["cross_zone_read_ratio"]*100)
	return r.printSLOs(q, sli), sli, nil
}

// printZones shows the racks the brokers report, which come from the
// learner's broker.rack.
func (r *Runner) printZones(ctx context.Context) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(ZonesBrokers...))
	if err != nil {
		return
	}
	defer cl.Close()
	md, err := kadm.NewClient(cl).BrokerMetadata(ctx)
	if err != nil {
		return
	}
	for _, b := range md.Brokers {
		rack := "(no broker.rack)"
		if b.Rack != nil {
			rack = "broker.rack=" + *b.Rack
		}
		r.printf("🗺️  node %d runs in %s: %s\n", b.NodeID, zoneOf(b.NodeID), rack)
	}
}

// servedBytes counts, per broker, the record bytes it served to the client.
type servedBytes struct {
	mu     sync.Mutex
	byNode map[int32]int64
}

func (s *servedBytes) OnFetchBatchRead(meta kgo.BrokerMetadata, _ string, _ int32, m kgo.FetchBatchMetrics) {
	s.mu.Lock()
	s.byNode[meta.NodeID] += int64(m.UncompressedBytes)
	s.mu.Unlock()
}

// readFromZone is the dashboard: it reads every partition from the start
// with the learner's consumer settings, until it reaches the end offsets
// sent on until (once the game servers stopped).
func readFromZone(ctx context.Context, opts []kgo.Opt, served *servedBytes, topic string, until <-chan map[int32]int64) error {
	cl, err := kgo.NewClient(append(opts,
		kgo.SeedBrokers(ZonesBrokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.WithHooks(served),
	)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	next := map[int32]int64{}
	var ends map[int32]int64
	for {
		select {
		case ends = <-until:
		default:
		}
		if ends != nil && reached(next, ends) {
			return nil
		}
		pollCtx, cancel := context.WithTimeout(ctx, time.Second)
		fs := cl.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fs.EachRecord(func(rec *kgo.Record) { next[rec.Partition] = rec.Offset + 1 })
	}
}

func reached(next, ends map[int32]int64) bool {
	for p, end := range ends {
		if next[p] < end {
			return false
		}
	}
	return true
}

func zoneEndOffsets(ctx context.Context, topic string) (map[int32]int64, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(ZonesBrokers...))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	listed, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	ends := map[int32]int64{}
	listed.Each(func(o kadm.ListedOffset) { ends[o.Partition] = o.Offset })
	return ends, nil
}

// zoneConsumerOpts turns the learner's consumer.properties into options for
// quest's dashboard consumer. It knows the settings this quest is about and
// rejects the rest, so nothing is silently ignored.
func zoneConsumerOpts(props map[string]string) ([]kgo.Opt, error) {
	var opts []kgo.Opt
	for k, v := range props {
		switch k {
		case "client.rack":
			opts = append(opts, kgo.Rack(v))
		default:
			return nil, fmt.Errorf("quest's dashboard consumer does not support %s (only client.rack)", k)
		}
	}
	return opts, nil
}

// readProperties reads a Java properties file of key=value lines; # and !
// start comments.
func readProperties(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	props := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "!") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			k, v, ok = strings.Cut(line, ":")
		}
		if !ok {
			return nil, fmt.Errorf("%s: %q is not key=value", path, line)
		}
		props[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return props, sc.Err()
}

func mib(b int64) string {
	return fmt.Sprintf("%.1f MiB", float64(b)/(1<<20))
}
