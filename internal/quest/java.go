package quest

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"kafka101/internal/gen"
	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/internal/sink"
)

// Learner programs are Java: Gradle subprojects of the build at the
// repository root, one per directory with a build.gradle.kts. Levels not
// converted yet still have Go packages.

// javaReady is the line studio.GameServer prints when a Java producer starts
// reading events (java/studio/src/main/java/studio/GameServer.java).
const javaReady = "kafka-quest: ready for events"

func isJava(root, program string) bool {
	_, err := os.Stat(filepath.Join(root, program, "build.gradle.kts"))
	return err == nil
}

// build compiles a quest's program and returns the path that runs it. ok is
// false when the learner's code does not compile.
func (r *Runner) build(ctx context.Context, q *Quest) (bin string, ok bool) {
	program := q.Run.Program
	r.printf("🔨 Building %s\n", program)
	var cmd *exec.Cmd
	if isJava(r.Root, program) {
		// ./levels/L2-event-night/shipper -> :levels:L2-event-night:shipper
		project := ":" + strings.ReplaceAll(filepath.ToSlash(filepath.Clean(program)), "/", ":")
		name := filepath.Base(program)
		bin = filepath.Join(r.Root, program, "build", "install", name, "bin", name)
		cmd = exec.CommandContext(ctx, filepath.Join(r.Root, "gradlew"), "--quiet", "--console=plain", project+":installDist")
	} else {
		bin = filepath.Join(r.Root, ".quest", "bin", q.ID)
		cmd = exec.CommandContext(ctx, "go", "build", "-o", bin, program)
	}
	cmd.Dir, cmd.Stdout, cmd.Stderr = r.Root, r.Out, r.Out
	if err := cmd.Run(); err != nil {
		r.printf("❌ Build failed. Fix the compile errors first.\n")
		return "", false
	}
	return bin, true
}

// serveGame plays the game servers for a Java producer: it writes each event
// to the program's standard input as one "key<TAB>json" line and records
// every event written in the ledger. Closing standard input ends the night.
func serveGame(ctx context.Context, run *Run, stdin io.WriteCloser, ledgerPath string) error {
	defer stdin.Close()
	board, err := newBoard(run)
	if err != nil {
		return err
	}
	lw, err := ledger.Open(ledgerPath)
	if err != nil {
		return err
	}
	gen.New(sim.NewWorld(run.Seed, 10000, 8), board, lineSink{stdin}, lw).Run(ctx, run.Events)
	return lw.Close()
}

// lineSink hands events over through a pipe. An event counts as handed over
// once it is written; the pipe's buffer is the game server's local buffer.
type lineSink struct{ w io.Writer }

func (s lineSink) Send(_ context.Context, key, value []byte, ack sink.Ack) {
	line := make([]byte, 0, len(key)+len(value)+2)
	line = append(append(append(append(line, key...), '\t'), value...), '\n')
	_, err := s.w.Write(line)
	ack(-1, -1, err)
}

func (lineSink) Close() error { return nil }

var _ sink.Sink = lineSink{}

// readyWatcher passes a program's output through line by line, and closes
// ready instead of printing when the program says javaReady.
type readyWatcher struct {
	out   io.Writer
	ready chan struct{}
	once  sync.Once
	line  []byte
}

func (w *readyWatcher) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			w.line = append(w.line, p...)
			break
		}
		w.line = append(w.line, p[:i+1]...)
		p = p[i+1:]
		if string(bytes.TrimRight(w.line, "\r\n")) == javaReady {
			w.once.Do(func() { close(w.ready) })
		} else if _, err := w.out.Write(w.line); err != nil {
			return n, err
		}
		w.line = w.line[:0]
	}
	return n, nil
}
