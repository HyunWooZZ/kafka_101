package act3

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/apache/iceberg-go/catalog"
)

func TestMissing(t *testing.T) {
	r := TableReport{Columns: []string{"event_id", "amount"}}
	if got := r.Missing([]string{"event_id", "price"}); !slices.Equal(got, []string{"price"}) {
		t.Fatalf("Missing = %v, want [price]", got)
	}
}

func TestPartitionedBy(t *testing.T) {
	r := TableReport{Partitions: []string{"day(event_time)"}}
	if !r.PartitionedBy("day(event_time)") || r.PartitionedBy("hour(event_time)") {
		t.Fatal("PartitionedBy")
	}
	if !(TableReport{}).PartitionedBy("") {
		t.Fatal("no partitioning wanted means any table passes")
	}
}

func TestNoTable(t *testing.T) {
	for _, err := range []error{
		catalog.ErrNoSuchTable,
		fmt.Errorf("load: %w", catalog.ErrNoSuchTable),
		errors.New("NoSuchTableException: Error getting tabular from catalog"),
	} {
		if !noTable(err) {
			t.Errorf("noTable(%v) = false", err)
		}
	}
	if noTable(nil) || noTable(errors.New("connection refused")) {
		t.Error("noTable matched an unrelated error")
	}
}

func TestIdent(t *testing.T) {
	if got := Ident("studio.game_events"); !slices.Equal(got, []string{"studio", "game_events"}) {
		t.Fatalf("Ident = %v", got)
	}
}
