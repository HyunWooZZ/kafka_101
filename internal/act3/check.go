package act3

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"

	"kafka101/internal/ledger"
)

// SLINames lists the SLIs Act 3's table quests can use.
var SLINames = []string{
	"lost_rows", "duplicate_rows", "freshness_seconds", "missing_columns", "wrong_partitioning",
	"max_files_per_partition", "snapshots", "failed_job_runs",
	"mismatched_keys", "retained_wal_mb",
	"raw_pii_records", "raw_pii_rows", "broken_pseudonyms", "guessable_pseudonyms",
}

// TableReport compares a table with the events the game servers sent.
type TableReport struct {
	Expected   int // events in the ledger the table must hold
	Rows       int
	Lost       int // expected events with no row
	Duplicates int // rows beyond the first for an event
	Unknown    int // rows whose event_id is not in the ledger
	LostSample []string
	Columns    []string // the table's current columns
	Partitions []string // the current spec's fields, like "day(event_time)"
	Snapshots  int
	DataFiles  int // live data files in the current snapshot
	// MaxFilesPerPartition is the most live data files any one partition has.
	MaxFilesPerPartition int
	PartitionCount       int
}

// Expected returns the event IDs a table fed from the ledger's topic must
// hold: every event the game servers sent, except poison records.
func Expected(ledgerPath string) (map[string]bool, error) {
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return nil, fmt.Errorf("read ledger: %w", err)
	}
	want := make(map[string]bool, len(rows))
	for _, r := range rows {
		if r.Kind != ledger.Poison {
			want[r.EventID] = true
		}
	}
	return want, nil
}

// CheckTable reads table and compares its event_id column with want.
func CheckTable(ctx context.Context, cat *rest.Catalog, name string, want map[string]bool) (TableReport, error) {
	rep := TableReport{Expected: len(want)}
	tbl, err := Load(ctx, cat, name)
	if noTable(err) {
		return rep, ErrNoTable
	}
	if err != nil {
		return rep, err
	}
	for _, f := range tbl.Schema().Fields() {
		rep.Columns = append(rep.Columns, f.Name)
	}
	rep.Snapshots = len(tbl.Metadata().Snapshots())
	spec := tbl.Spec()
	for _, f := range spec.Fields() {
		var src []string
		for _, id := range f.SourceIDs {
			if c, ok := tbl.Schema().FindColumnName(id); ok {
				src = append(src, c)
			}
		}
		rep.Partitions = append(rep.Partitions, fmt.Sprintf("%s(%s)", f.Transform, strings.Join(src, ",")))
	}
	if err := countFiles(ctx, tbl, &rep); err != nil {
		return rep, err
	}
	ids, err := Column(ctx, cat, name, "event_id")
	if err != nil {
		return rep, err
	}
	rep.Rows = len(ids)
	seen := make(map[string]int, len(ids))
	for _, id := range ids {
		if !want[id] {
			rep.Unknown++
			continue
		}
		seen[id]++
		if seen[id] > 1 {
			rep.Duplicates++
		}
	}
	for id := range want {
		if seen[id] == 0 {
			rep.Lost++
			rep.LostSample = append(rep.LostSample, id)
		}
	}
	slices.Sort(rep.LostSample)
	if len(rep.LostSample) > 5 {
		rep.LostSample = rep.LostSample[:5]
	}
	return rep, nil
}

// Missing returns the columns of need that the table does not have.
func (r TableReport) Missing(need []string) []string {
	var out []string
	for _, c := range need {
		if !slices.Contains(r.Columns, c) {
			out = append(out, c)
		}
	}
	return out
}

// PartitionedBy reports whether the table's spec is exactly want (fields
// joined with ", "); an empty want accepts any spec.
func (r TableReport) PartitionedBy(want string) bool {
	return want == "" || strings.Join(r.Partitions, ", ") == want
}

// countFiles fills in the data file counts of the current snapshot.
func countFiles(ctx context.Context, tbl *table.Table, rep *TableReport) error {
	if tbl.CurrentSnapshot() == nil {
		return nil
	}
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		return fmt.Errorf("plan files: %w", err)
	}
	perPartition := map[string]int{}
	for _, t := range tasks {
		rep.DataFiles++
		perPartition[fmt.Sprint(t.File.Partition())]++
	}
	rep.PartitionCount = len(perPartition)
	for _, n := range perPartition {
		rep.MaxFilesPerPartition = max(rep.MaxFilesPerPartition, n)
	}
	return nil
}

// SnapshotCount is the number of snapshots a table keeps.
func SnapshotCount(ctx context.Context, cat *rest.Catalog, name string) (int, error) {
	tbl, err := Load(ctx, cat, name)
	if err != nil {
		return 0, err
	}
	return len(tbl.Metadata().Snapshots()), nil
}
