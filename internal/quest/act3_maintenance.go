package quest

// Act 3's table maintenance quests (run kind "maintenance", L10): a sink
// quest owns fills a table with small files, and the learner's Java job
// compacts it while the sink keeps committing.

import (
	"context"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"kafka101/internal/act3"
)

func (r *Runner) runMaintenance(ctx context.Context, q *Quest, bin, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	s, ok, err := r.prepareSink(ctx, run.Connector, run.Table)
	if !ok || err != nil {
		return false, nil, err
	}
	var runs, failed atomic.Int64
	job := func() {
		if !r.runJob(ctx, bin, run, int(runs.Add(1))) {
			failed.Add(1)
		}
	}
	var during func(context.Context)
	if run.JobEvery.Duration > 0 {
		// Jobs started while traffic runs finish even if traffic ends first.
		during = func(trafficCtx context.Context) {
			for {
				select {
				case <-trafficCtx.Done():
					return
				case <-time.After(run.JobEvery.Duration):
				}
				job()
			}
		}
	}
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	producedAt, completed, err := r.playSink(ctx, q, ledgerPath, during)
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
	r.printf("🧰 The sink is idle; running your job once more\n")
	job()

	_, sli, ok, err := r.gradeTable(ctx, run, s, want)
	if !ok || err != nil {
		return false, nil, err
	}
	r.printf("   your job ran %d time(s), %d failed\n\n", runs.Load(), failed.Load())
	sli["completed"] = completed
	sli["freshness_seconds"] = freshness
	sli["failed_job_runs"] = float64(failed.Load())
	return r.printSLOs(q, sli), sli, nil
}

// runJob runs the learner's maintenance job once against the run's table.
func (r *Runner) runJob(ctx context.Context, bin string, run *Run, n int) bool {
	timeout := run.JobTimeout.Duration
	if timeout == 0 {
		timeout = 2 * time.Minute
	}
	jctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(jctx, bin,
		"-catalog", act3.CatalogURI,
		"-warehouse", act3.Warehouse,
		"-table", run.Table,
	)
	w := &prefixWriter{prefix: "   [job " + strconv.Itoa(n) + "] ", out: r.Out}
	cmd.Stdout, cmd.Stderr = w, w
	r.printf("🧰 Running your maintenance job (run %d)\n", n)
	start := time.Now()
	err := cmd.Run()
	w.flush()
	if err != nil {
		r.printf("❌ Job run %d failed after %s: %v\n", n, time.Since(start).Round(100*time.Millisecond), err)
		return false
	}
	r.printf("✅ Job run %d finished in %s\n", n, time.Since(start).Round(100*time.Millisecond))
	return true
}
