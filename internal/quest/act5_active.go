package quest

// Act 5's active-active quest (run kind "active_active", L19): game servers
// in both regions write game.events to their own cluster, and the learner's
// two KafkaMirrorMaker2 resources mirror each region to the other. While
// the game runs, the studio's region drops off the network and comes back.
// In the end each region must hold every event of both regions exactly
// once, across its own topic and the copy of the other region's.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"gopkg.in/yaml.v3"

	"kafka101/internal/ledger"
	"kafka101/internal/referee"
)

// activeRegion is one region of an active-active run: its cluster, and the
// seed of its game servers (event IDs carry the seed, so regions never share
// one).
type activeRegion struct {
	name    string
	brokers []string
	seed    int64
}

func (r *Runner) runActiveActive(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	path := filepath.Join(r.Root, run.Mirror)
	names, ok, err := r.readMirrors(path)
	if !ok || err != nil {
		return false, nil, err
	}
	if err := r.resetMirror(ctx, run); err != nil {
		return false, nil, err
	}
	if ok, err := r.prepareTopics(ctx, run); !ok || err != nil {
		return false, nil, err
	}
	dr := &Cluster{Brokers: DRBrokers, Namespace: r.Cluster.Namespace, Name: "dr", Nodes: 1, Logf: r.Cluster.Logf}
	drTopic := run.Topic
	drTopic.ReplicationFactor = 1 // the DR cluster has one node
	r.printf("🧹 Resetting topic %s on the DR cluster\n", drTopic.Name)
	if err := dr.ResetTopic(ctx, drTopic); err != nil {
		return false, nil, err
	}
	// Whatever happens, do not leave the studio's brokers frozen, nor
	// MirrorMaker running: a mirror that loops copies forever.
	defer r.Cluster.SignalBrokers(context.WithoutCancel(ctx), "CONT", r.Cluster.nodes())
	defer r.Cluster.kubectl(context.WithoutCancel(ctx), "delete", "-f", path, "--wait")

	r.printf("🪞 Applying %s and waiting for MirrorMaker 2 (%d resources)\n", rel(r.Root, path), len(names))
	if err := r.Cluster.kubectl(ctx, "apply", "-f", path); err != nil {
		return false, nil, err
	}
	for _, name := range names {
		if err := r.Cluster.kubectl(ctx, "wait", "kafkamirrormaker2/"+name, "--for=condition=Ready", "--timeout=420s"); err != nil {
			msg := r.kubectlOut(ctx, "get", "kafkamirrormaker2", name, "-o", "jsonpath={.status.conditions[*].message}")
			r.printf("❌ MirrorMaker 2 %s is not ready: %s\n", name, orNone(msg))
			return false, map[string]float64{"completed": 0}, nil
		}
	}

	regions := []activeRegion{
		{"studio", r.Cluster.Brokers, run.Seed},
		{"dr", DRBrokers, run.Seed + 1},
	}
	r.printf("🎮 Game servers in both regions send %d events each at %.0f/s into their own %s\n", run.Events, run.Rate, run.Topic.Name)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), nil, nil)
		}
	}()
	errs := make([]error, len(regions))
	ledgers := make([]string, len(regions))
	var traffic sync.WaitGroup
	for i, reg := range regions {
		regRun := *run
		regRun.Seed = reg.seed
		ledgers[i] = filepath.Join(runDir, "ledger-"+reg.name+".csv")
		board, err := newBoard(&regRun)
		if err != nil {
			return false, nil, err
		}
		traffic.Add(1)
		go func() {
			defer traffic.Done()
			errs[i] = produceTraffic(runCtx, reg.brokers, run.Topic.Name, &regRun, board, ledgers[i])
		}()
	}
	traffic.Wait()
	// The game may end before the last chaos step: thaw the studio anyway.
	cancel()
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return false, nil, err
		}
	}
	r.Cluster.SignalBrokers(context.WithoutCancel(ctx), "CONT", r.Cluster.nodes())
	if err := r.recover(ctx, run); err != nil {
		return false, nil, err
	}

	want := map[string]bool{}
	for _, p := range ledgers {
		rows, err := ledger.Read(p)
		if err != nil {
			return false, nil, err
		}
		for _, row := range rows {
			want[row.EventID] = true
		}
	}
	pattern := regexp.MustCompile(`^((studio|dr)\.)?` + regexp.QuoteMeta(run.Topic.Name) + `$`)
	r.printf("⏳ Waiting up to %s for both regions to hold all %d events (topics matching %s)\n",
		run.DrainTimeout.Duration, len(want), pattern)
	counts := make([]map[string]int, len(regions))
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		done := true
		for i, reg := range regions {
			c, err := countEvents(ctx, reg.brokers, pattern)
			if err != nil {
				return false, nil
			}
			counts[i] = c
			for id := range want {
				if c[id] == 0 {
					done = false
					break
				}
			}
		}
		return done, nil
	})
	if err != nil && !errors.Is(err, errWaitTimeout) {
		return false, nil, err
	}
	// Mirroring that loops keeps copying after every event has arrived once.
	r.printf("⏳ Watching %s more for copies of copies\n", run.Settle.Duration)
	select {
	case <-ctx.Done():
		return false, nil, ctx.Err()
	case <-time.After(run.Settle.Duration):
	}

	sli := map[string]float64{"completed": 1}
	lost, dups := 0, 0
	r.printf("⚖️  Grading: every event of both regions, once, in each region\n")
	for i, reg := range regions {
		c, err := countEvents(ctx, reg.brokers, pattern)
		if err != nil {
			return false, nil, err
		}
		counts[i] = c
		missing, extra := 0, 0
		for id := range want {
			if c[id] == 0 {
				missing++
			}
		}
		for _, n := range c {
			if n > 1 {
				extra += n - 1
			}
		}
		topics, _ := listTopics(ctx, reg.brokers)
		var matched []string
		for _, t := range topics {
			if pattern.MatchString(t) {
				matched = append(matched, t)
			}
		}
		sort.Strings(matched)
		r.printf("   %s region: topics %v · missing %d · extra copies %d\n", reg.name, matched, missing, extra)
		lost += missing
		dups += extra
	}
	sli["lost_events"] = float64(lost)
	sli["duplicate_events"] = float64(dups)
	r.printf("\n")
	return r.printSLOs(q, sli), sli, nil
}

// countEvents counts, by event ID, the records in every topic of the
// cluster whose name matches pattern.
func countEvents(ctx context.Context, brokers []string, pattern *regexp.Regexp) (map[string]int, error) {
	topics, err := listTopics(ctx, brokers)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, t := range topics {
		if !pattern.MatchString(t) {
			continue
		}
		err := referee.ReadTopic(ctx, brokers, t, func(rec *kgo.Record) {
			var v struct {
				EventID string `json:"event_id"`
			}
			if json.Unmarshal(rec.Value, &v) == nil && v.EventID != "" {
				counts[v.EventID]++
			}
		})
		if err != nil {
			return nil, err
		}
	}
	return counts, nil
}

// readMirrors checks the learner's file, which may hold several
// KafkaMirrorMaker2 resources, before anything changes.
func (r *Runner) readMirrors(path string) ([]string, bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, false, err
	}
	var names []string
	dec := yaml.NewDecoder(bytes.NewReader(b))
	for {
		var f struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
		}
		err := dec.Decode(&f)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			r.printf("❌ %s is not valid YAML: %v\n", rel(r.Root, path), err)
			return nil, false, nil
		}
		if f.Kind == "" {
			continue // an empty document
		}
		if f.Kind != "KafkaMirrorMaker2" || f.Metadata.Name == "" {
			r.printf("❌ %s must hold only KafkaMirrorMaker2 resources with names\n", rel(r.Root, path))
			return nil, false, nil
		}
		names = append(names, f.Metadata.Name)
	}
	if len(names) == 0 {
		r.printf("❌ %s holds no KafkaMirrorMaker2\n", rel(r.Root, path))
		return nil, false, nil
	}
	return names, true, nil
}
