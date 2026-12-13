package quest

// Act 5's incident quests (run kind "incidents", L15): the learner's
// Prometheus alert rules must catch every incident quest causes, and fire
// at no other time.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"gopkg.in/yaml.v3"

	"kafka101/internal/act5"
	"kafka101/internal/chaos"
)

// Incident is one failure an incident quest causes, At after the start,
// For long.
type Incident struct {
	Name string   `yaml:"name"`
	At   Duration `yaml:"at"`
	For  Duration `yaml:"for"`
}

// incidentWarmup is how long after the start of the traffic quest ignores
// alerts: the exporter and rate() windows need it to see the new traffic.
// The first incident comes later.
const incidentWarmup = 30 * time.Second

// incidentNames are the incidents startIncident knows.
var incidentNames = []string{"broker_down", "consumer_stalled", "consumer_gone", "producers_stopped", "hot_partition"}

// liveOps is the live-ops team's consumer group, played by quest: it reads
// the topic, and incidents stall it or take it away.
type liveOps struct {
	brokers      []string
	topic, group string
	stalled      atomic.Bool

	mu     sync.Mutex
	cl     *kgo.Client
	cancel context.CancelFunc
	done   chan struct{}
}

func (l *liveOps) start(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	cl, err := kgo.NewClient(kgo.SeedBrokers(l.brokers...), kgo.ConsumerGroup(l.group),
		kgo.ConsumeTopics(l.topic), kgo.AutoCommitInterval(time.Second))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	l.cl, l.cancel, l.done = cl, cancel, make(chan struct{})
	go func() {
		defer close(l.done)
		for ctx.Err() == nil {
			if l.stalled.Load() {
				// Still in the group (heartbeats go on), reading nothing.
				time.Sleep(200 * time.Millisecond)
				continue
			}
			cl.PollFetches(ctx)
		}
	}()
	return nil
}

// stop leaves the group, as when every live-ops instance is down.
func (l *liveOps) stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cl == nil {
		return
	}
	l.cancel()
	<-l.done
	l.cl.Close()
	l.cl = nil
}

func (r *Runner) runIncidents(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	if ok, err := r.loadRules(ctx, filepath.Join(r.Root, run.Rules)); !ok || err != nil {
		return false, nil, err
	}
	r.printf("⏳ Waiting for Prometheus to scrape the Kafka Exporter\n")
	if err := waitFor(ctx, 3*time.Minute, func() (bool, error) {
		v, ok, err := act5.Query(ctx, `min(up{job="kafka-exporter"})`)
		return err == nil && ok && v == 1, nil
	}); err != nil {
		return false, nil, fmt.Errorf("Prometheus does not scrape the Kafka Exporter: %w (try `make monitoring`)", err)
	}

	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	var end time.Duration
	for _, in := range run.Incidents {
		end = max(end, in.At.Duration+in.For.Duration)
	}
	end += run.Grace.Duration
	runCtx, cancel := context.WithTimeout(ctx, end)
	defer cancel()

	live := &liveOps{brokers: r.Cluster.Brokers, topic: run.Topic.Name, group: "live-ops"}
	if err := live.start(runCtx); err != nil {
		return false, nil, err
	}
	defer live.stop()

	r.printf("🎮 Game servers send %.0f events/s into %s; group live-ops reads them. %d incidents in the next %s\n",
		run.Rate, run.Topic.Name, len(run.Incidents), end.Round(time.Second))
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		run := *run
		run.Events = 1 << 40 // until the incidents are over
		produceTraffic(runCtx, r.Cluster.Brokers, run.Topic.Name, &run, board, filepath.Join(runDir, "ledger.csv"))
	}()

	var mu sync.Mutex
	var seen []act5.Sighting
	wg.Add(1)
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			firing, err := act5.Firing(runCtx)
			if err == nil {
				mu.Lock()
				for _, a := range firing {
					if time.Since(start) > incidentWarmup {
						seen = append(seen, act5.Sighting{At: time.Now(), Alert: a})
					}
				}
				mu.Unlock()
			}
			select {
			case <-runCtx.Done():
			case <-time.After(2 * time.Second):
			}
		}
	}()

	var windows []act5.Window
	for _, in := range run.Incidents {
		select {
		case <-runCtx.Done():
		case <-time.After(time.Until(start.Add(in.At.Duration))):
		}
		if runCtx.Err() != nil {
			break
		}
		begin := time.Now()
		r.printf("💥 t+%s incident %s (for %s)\n", time.Since(start).Round(time.Second), in.Name, in.For.Duration)
		stop := r.startIncident(runCtx, in.Name, live, board)
		select {
		case <-runCtx.Done():
		case <-time.After(in.For.Duration):
		}
		stop()
		windows = append(windows, act5.Window{Name: in.Name, Start: begin, End: time.Now()})
		r.printf("🩹 t+%s incident %s over\n", time.Since(start).Round(time.Second), in.Name)
	}
	<-runCtx.Done()
	wg.Wait()
	live.stop()
	if err := r.recover(ctx, run); err != nil {
		return false, nil, err
	}

	r.printf("⚖️  Grading: your alerts against the incidents\n")
	mu.Lock()
	rep := act5.GradeIncidents(windows, seen, run.Grace.Duration)
	mu.Unlock()
	r.printf("\n   incidents %d · caught %d · false alerts %d · slowest detection %.0fs\n",
		len(windows), len(windows)-len(rep.Missed), len(rep.False), rep.Worst().Seconds())
	for _, w := range windows {
		if d, ok := rep.Detection[w.Name]; ok {
			r.printf("   ✅ %s caught after %.0fs\n", w.Name, d.Seconds())
		} else {
			r.printf("   ❌ %s: no alert with incident=%q fired\n", w.Name, w.Name)
		}
	}
	for _, f := range rep.False {
		r.printf("   🔕 false alert: %s\n", f)
	}
	r.printf("\n")
	detection := rep.Worst().Seconds()
	if len(rep.Missed) > 0 {
		detection = end.Seconds()
	}
	sli := map[string]float64{
		"completed":         1,
		"missed_incidents":  float64(len(rep.Missed)),
		"false_alerts":      float64(len(rep.False)),
		"detection_seconds": detection,
	}
	return r.printSLOs(q, sli), sli, nil
}

// startIncident causes an incident and returns how to end it.
func (r *Runner) startIncident(ctx context.Context, name string, live *liveOps, board *chaos.Board) func() {
	setDials := func(patch string) {
		if _, err := board.Patch([]byte(patch)); err != nil {
			r.printf("   could not set dials %s: %v\n", patch, err)
		}
	}
	switch name {
	case "broker_down":
		// Frozen, not killed: a killed broker's container restarts within
		// seconds, sometimes before the cluster (and the exporter) notice.
		// A frozen one stops answering, the controller fences it after its
		// session timeout, and it stays out until the incident ends.
		if err := r.Cluster.SignalBrokers(ctx, "STOP", []int32{2}); err != nil {
			r.printf("   could not freeze broker 2: %v\n", err)
		}
		return func() {
			if err := r.Cluster.SignalBrokers(context.WithoutCancel(ctx), "CONT", []int32{2}); err != nil {
				r.printf("   could not resume broker 2: %v\n", err)
			}
		}
	case "consumer_stalled":
		live.stalled.Store(true)
		return func() { live.stalled.Store(false) }
	case "consumer_gone":
		live.stop()
		return func() {
			if err := live.start(ctx); err != nil {
				r.printf("   could not restart live-ops: %v\n", err)
			}
		}
	case "producers_stopped":
		setDials(`{"paused": true}`)
		return func() { setDials(`{"paused": false}`) }
	case "hot_partition":
		setDials(`{"hot_key_ratio": 0.95}`)
		return func() { setDials(`{"hot_key_ratio": 0}`) }
	}
	r.printf("   unknown incident %q\n", name)
	return func() {}
}

// loadRules copies the learner's rule file into Prometheus and reloads it.
// ok is false (and the reason printed) when Prometheus rejects it.
func (r *Runner) loadRules(ctx context.Context, path string) (bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	var f struct {
		Groups []any `yaml:"groups"`
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		r.printf("❌ %s is not valid YAML: %v\n", rel(r.Root, path), err)
		return false, nil
	}
	r.printf("📜 Loading %s into Prometheus\n", rel(r.Root, path))
	cmd := exec.CommandContext(ctx, "kubectl", "-n", r.Cluster.Namespace, "exec", "-i", "deploy/prometheus", "--",
		"sh", "-c", "cat > /etc/prometheus/rules/rules.yaml")
	cmd.Stdin = bytes.NewReader(b)
	if out, err := cmd.CombinedOutput(); err != nil {
		return false, fmt.Errorf("copy rules into Prometheus: %v: %s (try `make monitoring`)", err, out)
	}
	if err := act5.Reload(ctx); err != nil {
		r.printf("❌ Prometheus rejected %s: %v\n", rel(r.Root, path), err)
		return false, nil
	}
	n, err := act5.RuleCount(ctx)
	if err != nil {
		return false, err
	}
	if n == 0 {
		r.printf("❌ %s has no alerting rules.\n", rel(r.Root, path))
		return false, nil
	}
	r.printf("✅ Prometheus loaded %d alerting rules: http://localhost:30990/rules\n", n)
	return true, nil
}
