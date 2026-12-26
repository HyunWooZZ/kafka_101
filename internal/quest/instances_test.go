package quest

import (
	"io"
	"os"
	"path/filepath"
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
	// Stopping twice is harmless, and nothing starts once they are stopped.
	if killed := insts.StopAll(time.Second); killed != 0 {
		t.Errorf("a second StopAll killed %d instances, want 0", killed)
	}
	if err := insts.Start(1); err == nil {
		t.Error("an instance started after StopAll")
	}
}

// A hung instance sees its file until StopAll removes it, and then ends by
// itself.
func TestInstancesHang(t *testing.T) {
	insts := newInstances("sh", io.Discard, func(int) []string {
		return []string{"-c", `while [ ! -e "$STUDIO_FRAUD_HANG_FILE" ]; do sleep 0.05; done; touch "$STUDIO_FRAUD_HANG_FILE.seen"; while [ -e "$STUDIO_FRAUD_HANG_FILE" ]; do sleep 0.05; done`}
	})
	insts.hangDir = t.TempDir()
	if err := insts.Start(1); err != nil {
		t.Fatal(err)
	}
	if err := insts.Hang(1); err != nil {
		t.Fatal(err)
	}
	seen := filepath.Join(insts.hangDir, "hang-1.seen")
	for i := 0; ; i++ {
		if _, err := os.Stat(seen); err == nil {
			break
		}
		if i > 100 {
			t.Fatal("the instance never saw its hang file")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n := insts.running(); n != 1 {
		t.Fatalf("running = %d, want 1: a hung instance is alive", n)
	}
	if killed := insts.StopAll(5 * time.Second); killed != 0 {
		t.Errorf("StopAll killed %d instances, want 0", killed)
	}
}
