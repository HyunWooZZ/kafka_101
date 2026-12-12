package quest

// Act 3's connector quests (run kind "connector"): the learner writes a
// KafkaConnector, quest feeds its topic with game traffic and grades the
// Iceberg table the connector fills.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"kafka101/internal/act3"
)

// connectREST is Kafka Connect's REST API (k8s/connect.yaml), read-only for
// quest: connectors are KafkaConnector resources.
const connectREST = "http://localhost:30083"

type connectorFile struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name   string            `yaml:"name"`
		Labels map[string]string `yaml:"labels"`
	} `yaml:"metadata"`
}

type connectorStatus struct {
	Connector struct {
		State string `json:"state"`
		Trace string `json:"trace"`
	} `json:"connector"`
	Tasks []struct {
		ID    int    `json:"id"`
		State string `json:"state"`
		Trace string `json:"trace"`
	} `json:"tasks"`
}

// status asks the worker for a connector's state; ok is false while the
// worker does not know it.
func connectorState(ctx context.Context, name string) (st connectorStatus, ok bool, err error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, connectREST+"/connectors/"+name+"/status", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return st, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return st, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return st, false, fmt.Errorf("connector %s status: HTTP %d", name, resp.StatusCode)
	}
	return st, true, json.NewDecoder(resp.Body).Decode(&st)
}

// running reports whether the connector and all its tasks run.
func (st connectorStatus) running() bool {
	if st.Connector.State != "RUNNING" || len(st.Tasks) == 0 {
		return false
	}
	for _, t := range st.Tasks {
		if t.State != "RUNNING" {
			return false
		}
	}
	return true
}

// failure returns the first line of a failed connector's or task's trace.
func (st connectorStatus) failure() string {
	if st.Connector.State == "FAILED" {
		return firstLine(st.Connector.Trace)
	}
	for _, t := range st.Tasks {
		if t.State == "FAILED" {
			return fmt.Sprintf("task %d: %s", t.ID, firstLine(t.Trace))
		}
	}
	return ""
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	return s
}

// readConnector checks the learner's file before anything is changed.
func (r *Runner) readConnector(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var f connectorFile
	if err := yaml.Unmarshal(b, &f); err != nil {
		return "", fmt.Errorf("%s is not valid YAML: %w", rel(r.Root, path), err)
	}
	switch {
	case f.Kind != "KafkaConnector":
		return "", fmt.Errorf("%s must hold one KafkaConnector, not %q", rel(r.Root, path), f.Kind)
	case f.Metadata.Name == "":
		return "", fmt.Errorf("%s: the KafkaConnector needs metadata.name", rel(r.Root, path))
	case f.Metadata.Labels["strimzi.io/cluster"] != "lake":
		return "", fmt.Errorf("%s: label the KafkaConnector strimzi.io/cluster: lake, or Strimzi will not run it", rel(r.Root, path))
	}
	return f.Metadata.Name, nil
}

func (r *Runner) runConnector(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	path := filepath.Join(r.Root, run.Connector)
	name, err := r.readConnector(path)
	if err != nil {
		r.printf("❌ %v\n", err)
		return false, nil, nil
	}

	r.printf("🧹 Removing connector %s and table %s from earlier attempts\n", name, run.Table)
	if err := r.Cluster.kubectl(ctx, "delete", "kafkaconnector", name, "--ignore-not-found", "--wait"); err != nil {
		return false, nil, err
	}
	if err := waitFor(ctx, 2*time.Minute, func() (bool, error) {
		_, ok, err := connectorState(ctx, name)
		return !ok, err
	}); err != nil {
		return false, nil, fmt.Errorf("connector %s is still on the worker: %w", name, err)
	}
	cat, err := act3.Open(ctx)
	if err != nil {
		return false, nil, err
	}
	if err := act3.ResetTable(ctx, cat, run.Table); err != nil {
		return false, nil, err
	}
	// The sink keeps its offsets in the Iceberg commits and in this group;
	// the topic is new, so neither may survive.
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return false, nil, err
	}
	adm.DeleteGroups(ctx, "connect-"+name)
	done()

	r.printf("🔌 Applying %s\n", rel(r.Root, path))
	if err := r.Cluster.kubectl(ctx, "apply", "-f", path); err != nil {
		return false, nil, err
	}
	var st connectorStatus
	err = waitFor(ctx, 3*time.Minute, func() (bool, error) {
		var err error
		st, _, err = connectorState(ctx, name)
		return st.running() || st.failure() != "", err
	})
	if f := st.failure(); f != "" {
		r.printf("❌ Connector %s failed: %s\n   More: kubectl -n kafka get kafkaconnector %s -o yaml\n", name, f, name)
		return false, nil, nil
	}
	if err != nil {
		r.printf("❌ Connector %s is not running after 3 minutes (state %q).\n   More: kubectl -n kafka get kafkaconnector %s -o yaml\n", name, st.Connector.State, name)
		return false, nil, nil
	}
	r.printf("✅ Connector %s is running\n", name)

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	os.Remove(ledgerPath)
	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	r.printf("🎮 Game servers send %d events at %.0f/s into %s\n", run.Events, run.Rate, run.Topic.Name)
	start := time.Now()
	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		for _, step := range q.Chaos {
			select {
			case <-runCtx.Done():
				return
			case <-time.After(time.Until(start.Add(step.At.Duration))):
			}
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), nil, board)
		}
	}()
	trafficErr := produceTraffic(runCtx, r.Cluster.Brokers, run.Topic.Name, run, board, ledgerPath)
	producedAt := time.Now()
	completed := 1.0
	if trafficErr != nil {
		r.printf("⏰ Traffic did not finish: %v\n", trafficErr)
		completed = 0
	}
	cancel()
	<-chaosDone

	want, err := act3.Expected(ledgerPath)
	if err != nil {
		return false, nil, err
	}
	r.printf("📤 Game servers finished at t+%s; waiting for %s to hold all %d events\n",
		producedAt.Sub(start).Round(100*time.Millisecond), run.Table, len(want))
	freshness := run.DrainTimeout.Seconds()
	var rep act3.TableReport
	failed := ""
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		// A failed task stays failed until someone restarts it: stop waiting.
		if st, ok, _ := connectorState(ctx, name); ok && st.failure() != "" {
			failed = st.failure()
			return true, nil
		}
		var err error
		rep, err = act3.CheckTable(ctx, cat, run.Table, want)
		if errors.Is(err, act3.ErrNoTable) {
			return false, nil
		}
		return err == nil && rep.Lost == 0, err
	})
	switch {
	case failed != "":
		r.printf("❌ Connector %s failed: %s\n", name, failed)
		completed = 0
	case err == nil:
		freshness = time.Since(producedAt).Seconds()
		r.printf("✅ %s holds every event %.1fs after the last one\n", run.Table, freshness)
	case errors.Is(err, errWaitTimeout):
		r.printf("⏰ %s is still missing events %s after the last one\n", run.Table, run.DrainTimeout.Duration)
		completed = 0
	default:
		return false, nil, err
	}

	r.printf("⚖️  Grading: comparing %s with the events the game servers sent\n", run.Table)
	rep, err = act3.CheckTable(ctx, cat, run.Table, want)
	if errors.Is(err, act3.ErrNoTable) {
		r.printf("❌ %s does not exist. Did the connector create it (iceberg.tables.auto-create-enabled)?\n", run.Table)
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	missing := rep.Missing(run.RequireColumns)
	r.printf("\n   events %d · rows %d · lost %d · duplicates %d · snapshots %d\n", rep.Expected, rep.Rows, rep.Lost, rep.Duplicates, rep.Snapshots)
	r.printf("   columns: %s\n", strings.Join(rep.Columns, ", "))
	r.printf("   partitioned by: %s\n", orNone(strings.Join(rep.Partitions, ", ")))
	if len(rep.LostSample) > 0 {
		r.printf("   lost, e.g.: %s\n", strings.Join(rep.LostSample, ", "))
	}
	if len(missing) > 0 {
		r.printf("   missing columns: %s\n", strings.Join(missing, ", "))
	}
	r.printf("\n")
	sli := map[string]float64{
		"completed":         completed,
		"lost_rows":         float64(rep.Lost),
		"duplicate_rows":    float64(rep.Duplicates),
		"freshness_seconds": freshness,
		"missing_columns":   float64(len(missing)),
	}
	if run.PartitionBy != "" {
		sli["wrong_partitioning"] = 1
		if rep.PartitionedBy(run.PartitionBy) {
			sli["wrong_partitioning"] = 0
		}
	}
	return r.printSLOs(q, sli), sli, nil
}

// errWaitTimeout is what waitFor returns when cond never held.
var errWaitTimeout = errors.New("timed out")

// waitFor polls cond every 2 seconds until it holds, fails, or timeout passes.
func waitFor(ctx context.Context, timeout time.Duration, cond func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return errWaitTimeout
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func orNone(s string) string {
	if s == "" {
		return "nothing"
	}
	return s
}
