package quest

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// podFileTries is how often writePodFile sends a file before it gives up.
const podFileTries = 3

// writePodFile writes a file in a pod (target is a pod or, for example,
// deploy/prometheus) and checks that all of it arrived. `kubectl exec -i` can
// end the input early and still exit with 0, which leaves a short or empty
// file behind (https://github.com/containerd/containerd/issues/13934).
func (c *Cluster) writePodFile(ctx context.Context, target, path string, content []byte) error {
	return sendFile(ctx, content, time.Second, func(ctx context.Context) ([]byte, error) {
		cmd := exec.CommandContext(ctx, "kubectl", "-n", c.Namespace, "exec", "-i", target, "--",
			"sh", "-c", `cat > "$1" && wc -c < "$1"`, "sh", path)
		cmd.Stdin = bytes.NewReader(content)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			return nil, fmt.Errorf("write %s in %s: %v: %s", path, target, err, stderr.Bytes())
		}
		return out, nil
	})
}

// sendFile calls send, which writes content and returns the size that arrived
// (the output of wc -c), until the size is right. An error of send itself is
// final: the pod or kubectl has a problem that sending again does not solve.
func sendFile(ctx context.Context, content []byte, wait time.Duration, send func(context.Context) ([]byte, error)) error {
	var got string
	for try := range podFileTries {
		if try > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
		}
		out, err := send(ctx)
		if err != nil {
			return err
		}
		got = strings.TrimSpace(string(out))
		if n, err := strconv.Atoi(got); err == nil && n == len(content) {
			return nil
		}
	}
	return fmt.Errorf("only %q of %d bytes arrived in the pod after %d tries; try again", got, len(content), podFileTries)
}
