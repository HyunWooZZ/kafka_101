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
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/jackc/pgx/v5"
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
	Spec struct {
		Config map[string]any `yaml:"config"`
	} `yaml:"spec"`
}

// config returns one connector setting as a string ("" if unset).
func (f connectorFile) config(key string) string {
	if v, ok := f.Spec.Config[key]; ok && v != nil {
		return fmt.Sprint(v)
	}
	return ""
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
	f, err := r.parseConnector(path)
	return f.Metadata.Name, err
}

func (r *Runner) parseConnector(path string) (connectorFile, error) {
	var f connectorFile
	b, err := os.ReadFile(path)
	if err != nil {
		return f, err
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		return f, fmt.Errorf("%s is not valid YAML: %w", rel(r.Root, path), err)
	}
	switch {
	case f.Kind != "KafkaConnector":
		return f, fmt.Errorf("%s must hold one KafkaConnector, not %q", rel(r.Root, path), f.Kind)
	case f.Metadata.Name == "":
		return f, fmt.Errorf("%s: the KafkaConnector needs metadata.name", rel(r.Root, path))
	case f.Metadata.Labels["strimzi.io/cluster"] != "lake":
		return f, fmt.Errorf("%s: label the KafkaConnector strimzi.io/cluster: lake, or Strimzi will not run it", rel(r.Root, path))
	}
	return f, nil
}

// removeConnector deletes a KafkaConnector and waits until the worker has
// let go of it.
func (r *Runner) removeConnector(ctx context.Context, name string) error {
	if err := r.Cluster.kubectl(ctx, "delete", "kafkaconnector", name, "--ignore-not-found", "--wait"); err != nil {
		return err
	}
	if err := waitFor(ctx, 2*time.Minute, func() (bool, error) {
		_, ok, err := connectorState(ctx, name)
		return !ok, err
	}); err != nil {
		return fmt.Errorf("connector %s is still on the worker: %w", name, err)
	}
	// A source connector's offsets outlive it in the worker's offsets
	// topic: a new connector of the same name would resume from them, for
	// Debezium at an LSN whose replication slot quest has just dropped.
	return r.Cluster.ClearSourceOffsets(ctx, name)
}

// removeAllConnectors removes every KafkaConnector of the lab's Connect
// cluster. CDC quests own the database's replication slots, and a source
// left running by an earlier quest keeps its slot in use. The slots and
// publications go with the connectors: a slot nobody reads keeps the
// database's WAL.
func (r *Runner) removeAllConnectors(ctx context.Context) error {
	out, err := exec.CommandContext(ctx, "kubectl", "-n", r.Cluster.Namespace, "get", "kafkaconnector",
		"-l", "strimzi.io/cluster=lake", "-o", "jsonpath={.items[*].metadata.name}").Output()
	if err != nil {
		return fmt.Errorf("list KafkaConnectors: %w", err)
	}
	for _, name := range strings.Fields(string(out)) {
		if err := r.removeConnector(ctx, name); err != nil {
			return err
		}
	}
	conn, err := pgx.Connect(ctx, DSN)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	return dropSlotsAndPublications(ctx, conn)
}

// applyConnector applies a connector file and waits until it runs; ok is
// false (and reported) when it fails or does not start.
func (r *Runner) applyConnector(ctx context.Context, path, name string) (bool, error) {
	r.printf("🔌 Applying %s\n", rel(r.Root, path))
	if err := r.Cluster.kubectl(ctx, "apply", "-f", path); err != nil {
		return false, err
	}
	var st connectorStatus
	err := waitFor(ctx, 3*time.Minute, func() (bool, error) {
		var err error
		st, _, err = connectorState(ctx, name)
		return st.running() || st.failure() != "", err
	})
	if f := st.failure(); f != "" {
		r.printf("❌ Connector %s failed: %s\n   More: kubectl -n kafka get kafkaconnector %s -o yaml\n", name, f, name)
		return false, nil
	}
	if err != nil {
		r.printf("❌ Connector %s is not running after 3 minutes (state %q).\n   More: kubectl -n kafka get kafkaconnector %s -o yaml\n", name, st.Connector.State, name)
		return false, nil
	}
	r.printf("✅ Connector %s is running\n", name)
	return true, nil
}

// sinkRun is one attempt of a connector quest.
type sinkRun struct {
	name string        // the KafkaConnector
	cat  *rest.Catalog // the lab's Iceberg catalog
}

// prepareSink removes an earlier attempt's connector, table, and offsets,
// applies the connector file, and waits until it runs. ok is false when the
// file is wrong or the connector does not start (already reported).
func (r *Runner) prepareSink(ctx context.Context, file, tableName string) (s sinkRun, ok bool, err error) {
	path := filepath.Join(r.Root, file)
	if s.name, err = r.readConnector(path); err != nil {
		r.printf("❌ %v\n", err)
		return s, false, nil
	}
	r.printf("🧹 Removing connector %s and table %s from earlier attempts\n", s.name, tableName)
	if err := r.removeConnector(ctx, s.name); err != nil {
		return s, false, err
	}
	if s.cat, err = act3.Open(ctx); err != nil {
		return s, false, err
	}
	if err := act3.ResetTable(ctx, s.cat, tableName); err != nil {
		return s, false, err
	}
	// The sink keeps its offsets in the Iceberg commits and in this group;
	// the topic is new, so neither may survive.
	adm, done, err := r.Cluster.admin()
	if err != nil {
		return s, false, err
	}
	adm.DeleteGroups(ctx, "connect-"+s.name)
	done()
	if ok, err := r.applyConnector(ctx, path, s.name); !ok || err != nil {
		return s, false, err
	}
	return s, true, nil
}

// playSink sends the quest's traffic with its chaos; during calls fn (if
// set) while traffic runs. It returns when the last event was acknowledged.
func (r *Runner) playSink(ctx context.Context, q *Quest, ledgerPath string, during func(ctx context.Context)) (producedAt time.Time, completed float64, err error) {
	run := q.Run
	os.Remove(ledgerPath)
	board, err := newBoard(run)
	if err != nil {
		return time.Time{}, 0, err
	}
	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	r.printf("🎮 Game servers send %d events at %.0f/s into %s\n", run.Events, run.Rate, run.Topic.Name)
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
			r.chaos(runCtx, run.Topic.Name, step, time.Since(start), nil, board)
		}
	}()
	if during != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			during(runCtx)
		}()
	}
	trafficErr := produceTraffic(runCtx, r.Cluster.Brokers, run.Topic.Name, run, board, ledgerPath)
	producedAt = time.Now()
	completed = 1.0
	if trafficErr != nil {
		r.printf("⏰ Traffic did not finish: %v\n", trafficErr)
		completed = 0
	}
	cancel()
	wg.Wait()
	r.printf("📤 Game servers finished at t+%s\n", producedAt.Sub(start).Round(100*time.Millisecond))
	return producedAt, completed, nil
}

// drainSink waits until table holds every event in want, the connector
// fails, or the run's drain timeout passes. It returns the freshness: how
// long after the last event the table was complete.
func (r *Runner) drainSink(ctx context.Context, run *Run, s sinkRun, want map[string]bool, producedAt time.Time) (freshness float64, ok bool, err error) {
	r.printf("⏳ Waiting for %s to hold all %d events\n", run.Table, len(want))
	failed := ""
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		// A failed task stays failed until someone restarts it: stop waiting.
		if st, ok, _ := connectorState(ctx, s.name); ok && st.failure() != "" {
			failed = st.failure()
			return true, nil
		}
		rep, err := act3.CheckTable(ctx, s.cat, run.Table, want)
		if errors.Is(err, act3.ErrNoTable) {
			return false, nil
		}
		return err == nil && rep.Lost == 0, err
	})
	switch {
	case failed != "":
		r.printf("❌ Connector %s failed: %s\n", s.name, failed)
		return run.DrainTimeout.Seconds(), false, nil
	case err == nil:
		freshness = time.Since(producedAt).Seconds()
		r.printf("✅ %s holds every event %.1fs after the last one\n", run.Table, freshness)
		return freshness, true, nil
	case errors.Is(err, errWaitTimeout):
		r.printf("⏰ %s is still missing events %s after the last one\n", run.Table, run.DrainTimeout.Duration)
		return run.DrainTimeout.Seconds(), false, nil
	}
	return 0, false, err
}

// gradeTable reads the table once more and reports the SLIs every table
// quest shares. ok is false when there is no table at all.
func (r *Runner) gradeTable(ctx context.Context, run *Run, s sinkRun, want map[string]bool) (act3.TableReport, map[string]float64, bool, error) {
	r.printf("⚖️  Grading: comparing %s with the events the game servers sent\n", run.Table)
	rep, err := act3.CheckTable(ctx, s.cat, run.Table, want)
	if errors.Is(err, act3.ErrNoTable) {
		r.printf("❌ %s does not exist. Did the connector create it (iceberg.tables.auto-create-enabled)?\n", run.Table)
		return rep, nil, false, nil
	}
	if err != nil {
		return rep, nil, false, err
	}
	missing := rep.Missing(run.RequireColumns)
	r.printf("\n   events %d · rows %d · lost %d · duplicates %d\n", rep.Expected, rep.Rows, rep.Lost, rep.Duplicates)
	r.printf("   snapshots %d · data files %d in %d partition(s), at most %d in one\n", rep.Snapshots, rep.DataFiles, rep.PartitionCount, rep.MaxFilesPerPartition)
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
		"lost_rows":               float64(rep.Lost),
		"duplicate_rows":          float64(rep.Duplicates),
		"missing_columns":         float64(len(missing)),
		"max_files_per_partition": float64(rep.MaxFilesPerPartition),
		"snapshots":               float64(rep.Snapshots),
	}
	if run.PartitionBy != "" {
		sli["wrong_partitioning"] = 1
		if rep.PartitionedBy(run.PartitionBy) {
			sli["wrong_partitioning"] = 0
		}
	}
	return rep, sli, true, nil
}

func (r *Runner) runConnector(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	s, ok, err := r.prepareSink(ctx, run.Connector, run.Table)
	if !ok || err != nil {
		return false, nil, err
	}
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	producedAt, completed, err := r.playSink(ctx, q, ledgerPath, nil)
	if err != nil {
		return false, nil, err
	}
	want, err := act3.Expected(ledgerPath)
	if err != nil {
		return false, nil, err
	}
	freshness, drained, err := r.drainSink(ctx, run, s, want, producedAt)
	if err != nil {
		return false, nil, err
	}
	if !drained {
		completed = 0
	}
	_, sli, ok, err := r.gradeTable(ctx, run, s, want)
	if !ok || err != nil {
		return false, nil, err
	}
	sli["completed"] = completed
	sli["freshness_seconds"] = freshness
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
