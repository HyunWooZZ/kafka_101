package quest

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestReadyWatcher(t *testing.T) {
	var out bytes.Buffer
	w := &readyWatcher{out: &out, ready: make(chan struct{})}
	// Writes split lines anywhere, the ready line included.
	for _, s := range []string{"starting\nkafka-quest: re", "ady for events\n", "WARN broker", " down\n"} {
		if _, err := w.Write([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-w.ready:
	default:
		t.Fatal("ready line not noticed")
	}
	if got, want := out.String(), "starting\nWARN broker down\n"; got != want {
		t.Fatalf("passed through %q, want %q", got, want)
	}
	w.Write([]byte(javaReady + "\n")) // a second ready line must not panic
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestLineSink(t *testing.T) {
	var buf bytes.Buffer
	var got error = errors.New("not acked")
	lineSink{&buf}.Send(context.Background(), []byte("p-1"), []byte(`{"a":1}`), func(_ int32, _ int64, err error) { got = err })
	if got != nil || buf.String() != "p-1\t{\"a\":1}\n" {
		t.Fatalf("wrote %q, ack %v", buf.String(), got)
	}
	lineSink{failWriter{}}.Send(context.Background(), []byte("k"), []byte("v"), func(_ int32, _ int64, err error) { got = err })
	if got == nil {
		t.Fatal("a failed write must fail the ack, so the event stays out of the ledger")
	}
}
