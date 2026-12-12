package quest

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Check is one line of `quest doctor` output.
type Check struct {
	Name   string
	OK     bool
	Detail string
	Fix    string // what to do when the check fails
}

// Doctor inspects the lab environment from the outside in: tools, Docker,
// the k3s cluster, Kafka, and machine resources. Later checks are skipped
// when an earlier one makes them meaningless.
func Doctor(ctx context.Context, c *Cluster) []Check {
	var checks []Check
	add := func(ch Check) bool {
		checks = append(checks, ch)
		return ch.OK
	}

	tools := true
	for _, t := range []string{"go", "java", "docker", "k3d", "kubectl"} {
		_, err := exec.LookPath(t)
		tools = add(Check{
			Name:   "tool: " + t,
			OK:     err == nil,
			Detail: errDetail(err, "found"),
			Fix:    "run `make tools`, or rebuild the dev container",
		}) && tools
	}
	if !tools {
		return checks
	}

	if !add(command(ctx, "Docker daemon", "start the Docker daemon (in Codespaces: rebuild the container)",
		"docker", "info", "--format", "{{.ServerVersion}}")) {
		return checks
	}
	if !add(command(ctx, "k3s cluster (k3d)", "run `make up`",
		"k3d", "cluster", "list", "kafka-quest", "--no-headers")) {
		return checks
	}

	ready := command(ctx, "Kafka resource Ready", "run `make up`, then `make status` to see which pod is not ready",
		"kubectl", "-n", c.Namespace, "get", "kafka", c.Name,
		"-o", `jsonpath={.status.conditions[?(@.type=="Ready")].status}`)
	if ready.OK && ready.Detail != "True" {
		ready.OK = false
	}
	if !add(ready) {
		return checks
	}

	adm, done, err := c.admin()
	if err == nil {
		mctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		md, merr := adm.Metadata(mctx)
		cancel()
		done()
		err = merr
		if err == nil {
			add(Check{
				Name:   "brokers reachable",
				OK:     len(md.Brokers) >= c.Nodes,
				Detail: fmt.Sprintf("%d/%d brokers at %s", len(md.Brokers), c.Nodes, strings.Join(c.Brokers, ",")),
				Fix:    "wait a minute after a boss fight, then `make status`",
			})
		}
	}
	if err != nil {
		add(Check{Name: "brokers reachable", Detail: err.Error(), Fix: "run `make status`; if pods are running, `make down && make up`"})
	}

	checks = append(checks, diskCheck(), memCheck())
	return checks
}

func command(ctx context.Context, name, fix string, args ...string) Check {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cctx, args[0], args[1:]...).CombinedOutput()
	detail := strings.TrimSpace(string(out))
	if err == nil && detail == "" {
		detail = "ok"
	}
	if err != nil && detail == "" {
		detail = err.Error()
	}
	if len(detail) > 120 {
		detail = detail[:120] + "..."
	}
	return Check{Name: name, OK: err == nil, Detail: detail, Fix: fix}
}

func diskCheck() Check {
	const want = 5 << 30
	var st syscall.Statfs_t
	if err := syscall.Statfs("/", &st); err != nil {
		return Check{Name: "free disk", OK: true, Detail: "unknown: " + err.Error()}
	}
	free := st.Bavail * uint64(st.Bsize)
	return Check{
		Name:   "free disk",
		OK:     free >= want,
		Detail: fmt.Sprintf("%.1f GB free on /", float64(free)/(1<<30)),
		Fix:    "free space: `docker system prune`, or delete old Codespaces",
	}
}

func memCheck() Check {
	const want = 2 << 30
	if runtime.GOOS != "linux" {
		return Check{Name: "available memory", OK: true, Detail: "not checked on " + runtime.GOOS}
	}
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return Check{Name: "available memory", OK: true, Detail: "unknown: " + err.Error()}
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 2 && fields[0] == "MemAvailable:" {
			kb, _ := strconv.ParseUint(fields[1], 10, 64)
			avail := kb << 10
			return Check{
				Name:   "available memory",
				OK:     avail >= want,
				Detail: fmt.Sprintf("%.1f GB available", float64(avail)/(1<<30)),
				Fix:    "stop programs you are not using, or pick a larger Codespace machine",
			}
		}
	}
	return Check{Name: "available memory", OK: true, Detail: "unknown"}
}

func errDetail(err error, ok string) string {
	if err != nil {
		return err.Error()
	}
	return ok
}
