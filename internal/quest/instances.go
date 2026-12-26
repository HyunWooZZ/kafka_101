package quest

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// instances runs several copies of a learner's program, like the pods of a
// consumer Deployment, and lets chaos steps kill, restart, freeze, and thaw
// them individually.
type instances struct {
	bin  string
	args func(i int) []string
	out  io.Writer
	// env is added to the environment of every instance.
	env []string
	// hangDir holds a file hang-<i> while instance i's fraud checks hang.
	hangDir string

	mu    sync.Mutex
	procs map[int]*exec.Cmd
	exits map[int]error
	// stopping is set once StopAll has asked every instance to shut down.
	stopping bool
	// killed marks the instances quest's chaos killed; crashed counts the
	// others that exited with an error before StopAll.
	killed  map[int]bool
	crashed int
	wg      sync.WaitGroup
}

func newInstances(bin string, out io.Writer, args func(int) []string) *instances {
	return &instances{bin: bin, args: args, out: out, procs: map[int]*exec.Cmd{}, exits: map[int]error{}, killed: map[int]bool{}}
}

// Start launches instance i. Its output is prefixed with [i].
func (s *instances) Start(i int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		// A late chaos step must not leave an instance nobody stops.
		return errors.New("the instances are shutting down")
	}
	if p, ok := s.procs[i]; ok && p.ProcessState == nil {
		return fmt.Errorf("instance %d is already running", i)
	}
	cmd := exec.Command(s.bin, s.args(i)...)
	cmd.Env = append(os.Environ(), s.env...)
	if s.hangDir != "" {
		cmd.Env = append(cmd.Env, envFraudHangFile+"="+s.hangFile(i))
	}
	w := &prefixWriter{prefix: fmt.Sprintf("   [%d] ", i), out: s.out}
	cmd.Stdout, cmd.Stderr = w, w
	if err := cmd.Start(); err != nil {
		return err
	}
	s.procs[i] = cmd
	delete(s.exits, i)
	delete(s.killed, i)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		err := cmd.Wait()
		w.flush()
		s.mu.Lock()
		s.exits[i] = err
		// A JVM ends with status 143 (128 + SIGTERM) when it shuts down on
		// SIGTERM, even after a clean shutdown.
		clean := err == nil || s.stopping && exitCode(err) == 128+int(syscall.SIGTERM)
		if !clean && !s.stopping && !s.killed[i] {
			s.crashed++
		}
		s.mu.Unlock()
		if !clean {
			fmt.Fprintf(w.out, "%sexited: %v\n", w.prefix, err)
		}
	}()
	return nil
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}

func (s *instances) signal(i int, sig syscall.Signal) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.procs[i]
	if !ok || p.Process == nil {
		return fmt.Errorf("instance %d is not running", i)
	}
	return p.Process.Signal(sig)
}

// running counts the instances that have started and not exited.
func (s *instances) running() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for i := range s.procs {
		if _, exited := s.exits[i]; !exited {
			n++
		}
	}
	return n
}

func (s *instances) Kill(i int) error {
	s.mu.Lock()
	s.killed[i] = true
	s.mu.Unlock()
	return s.signal(i, syscall.SIGKILL)
}

// Crashed counts the instances that exited with an error on their own:
// not killed by quest's chaos, and before StopAll.
func (s *instances) Crashed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.crashed
}

func (s *instances) hangFile(i int) string {
	return filepath.Join(s.hangDir, fmt.Sprintf("hang-%d", i))
}

// Hang makes instance i's fraud checks never return: the process lives and
// heartbeats, but its work stands still. StopAll ends it.
func (s *instances) Hang(i int) error {
	if s.hangDir == "" {
		return errors.New("no directory for hang files")
	}
	return os.WriteFile(s.hangFile(i), nil, 0o644)
}

// unhang lets every hanging fraud check return.
func (s *instances) unhang() {
	if s.hangDir == "" {
		return
	}
	files, _ := filepath.Glob(filepath.Join(s.hangDir, "hang-*"))
	for _, f := range files {
		os.Remove(f)
	}
}

func (s *instances) Freeze(i int) error { return s.signal(i, syscall.SIGSTOP) }
func (s *instances) Thaw(i int) error   { return s.signal(i, syscall.SIGCONT) }

// StopAll asks every instance to shut down (SIGTERM, after waking frozen
// ones) and kills those still running after grace. It returns how many had
// to be killed.
func (s *instances) StopAll(grace time.Duration) int {
	s.unhang()
	s.mu.Lock()
	s.stopping = true
	running := map[int]*exec.Cmd{}
	for i, p := range s.procs {
		if _, exited := s.exits[i]; !exited {
			running[i] = p
			p.Process.Signal(syscall.SIGCONT)
			p.Process.Signal(syscall.SIGTERM)
		}
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return 0
	case <-time.After(grace):
	}
	killed := 0
	s.mu.Lock()
	for i, p := range running {
		if _, exited := s.exits[i]; !exited {
			p.Process.Kill()
			killed++
		}
	}
	s.mu.Unlock()
	<-done
	return killed
}

// prefixWriter prefixes each complete line written to it.
type prefixWriter struct {
	mu     sync.Mutex
	prefix string
	out    io.Writer
	buf    bytes.Buffer
}

func (w *prefixWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf.Write(p)
	for {
		line, err := w.buf.ReadBytes('\n')
		if err != nil {
			w.buf.Write(line) // incomplete line: keep for later
			break
		}
		fmt.Fprintf(w.out, "%s%s", w.prefix, line)
	}
	return len(p), nil
}

func (w *prefixWriter) flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.buf.Len() > 0 {
		fmt.Fprintf(w.out, "%s%s\n", w.prefix, w.buf.String())
		w.buf.Reset()
	}
}
