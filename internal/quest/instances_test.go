package quest

import (
	"io"
	"testing"
	"time"
)

// Only an instance that dies on its own counts as crashed: not one chaos
// killed, not one that exits cleanly, not one stopped at the end.
func TestInstancesCrashed(t *testing.T) {
	scripts := []string{"exit 3", "exit 0", "sleep 30", "sleep 30"}
	insts := newInstances("sh", io.Discard, func(i int) []string { return []string{"-c", scripts[i]} })
	for i := range scripts {
		if err := insts.Start(i); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(300 * time.Millisecond)
	if err := insts.Kill(2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	insts.StopAll(2 * time.Second)
	if n := insts.Crashed(); n != 1 {
		t.Fatalf("Crashed = %d, want 1", n)
	}
}
