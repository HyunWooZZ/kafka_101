package act4

import (
	"reflect"
	"testing"
)

func TestSplit(t *testing.T) {
	script := `-- The dashboard; it counts events.
SET 'execution.checkpointing.interval' = '10s';

CREATE TABLE t (a STRING) WITH ('connector' = 'kafka', 'x' = 'a;b', 'y' = 'it''s');
/* a block; comment */
INSERT INTO s SELECT a FROM t -- trailing; comment
;
-- only a comment;
`
	want := []string{
		"-- The dashboard; it counts events.\nSET 'execution.checkpointing.interval' = '10s'",
		"CREATE TABLE t (a STRING) WITH ('connector' = 'kafka', 'x' = 'a;b', 'y' = 'it''s')",
		"/* a block; comment */\nINSERT INTO s SELECT a FROM t -- trailing; comment",
	}
	if got := Split(script); !reflect.DeepEqual(got, want) {
		t.Fatalf("Split =\n%q\nwant\n%q", got, want)
	}
}

func TestRootCause(t *testing.T) {
	trace := "org.apache.flink.table.api.ValidationException: outer\n\tat x\nCaused by: java.io.IOException: middle\nCaused by: org.apache.kafka.common.errors.TimeoutException: inner\n\tat y"
	if got := RootCause(trace); got != "org.apache.kafka.common.errors.TimeoutException: inner" {
		t.Fatal(got)
	}
}
