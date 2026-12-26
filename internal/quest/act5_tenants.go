package quest

// Act 5's multi-tenant quests (run kind "tenants", L16): the learner's
// KafkaUser resources give each team a SCRAM login, ACLs, and quotas;
// quest tries what each team may and may not do, and lets one team flood
// the cluster while another serves live traffic.

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"gopkg.in/yaml.v3"
)

// SCRAMBrokers is the lab's SCRAM listener (k8s/security-patch.json).
var SCRAMBrokers = []string{"localhost:30096"}

// AccessCheck is one thing a team tries: read (with a group) or write a
// topic. Want is "allow" or "deny".
type AccessCheck struct {
	User  string `yaml:"user"`
	Op    string `yaml:"op"`
	Topic string `yaml:"topic"`
	Group string `yaml:"group"`
	Want  string `yaml:"want"`
}

func (a AccessCheck) String() string {
	s := fmt.Sprintf("%s %s %s", a.User, a.Op, a.Topic)
	if a.Group != "" {
		s += " (group " + a.Group + ")"
	}
	return s
}

// Flood is a team's backfill during live traffic: User writes MB megabytes
// to Topic as fast as the cluster lets it.
type Flood struct {
	User  string `yaml:"user"`
	Topic string `yaml:"topic"`
	MB    int    `yaml:"mb"`
	// LiveUser and LiveGroup read the live topic meanwhile.
	LiveUser  string `yaml:"live_user"`
	LiveGroup string `yaml:"live_group"`
}

type kafkaUserFile struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name   string            `yaml:"name"`
		Labels map[string]string `yaml:"labels"`
	} `yaml:"metadata"`
}

func scramClient(user, pass string, opts ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(SCRAMBrokers...),
		kgo.SASL(scram.Auth{User: user, Pass: pass}.AsSha512Mechanism()),
		kgo.RequestRetries(2),
	}, opts...)...)
}

func (r *Runner) runTenants(ctx context.Context, q *Quest, runDir string) (bool, map[string]float64, error) {
	run := q.Run
	passwords, ok, err := r.applyUsers(ctx, run.Users)
	if !ok || err != nil {
		return false, nil, err
	}
	// Something to read in every topic a check reads.
	for _, t := range []string{run.Topic.Name, run.Output.Name} {
		if t == "" {
			continue
		}
		if err := r.seedTopic(ctx, t); err != nil {
			return false, nil, err
		}
	}

	r.printf("🔐 Trying what each team may and may not do\n")
	unauthorized, blocked := 0, 0
	for _, c := range run.Access {
		allowed, why := r.tryAccess(ctx, c, passwords[c.User])
		switch {
		case allowed && c.Want == "deny":
			unauthorized++
			r.printf("   ❌ %s: allowed, but must be denied\n", c)
		case !allowed && c.Want == "allow":
			blocked++
			r.printf("   ❌ %s: denied (%s), but must be allowed\n", c, why)
		case allowed:
			r.printf("   ✅ %s: allowed\n", c)
		default:
			r.printf("   ✅ %s: denied (%s)\n", c, why)
		}
	}
	sli := map[string]float64{
		"completed":           1,
		"unauthorized_access": float64(unauthorized),
		"blocked_access":      float64(blocked),
	}
	if f := run.Flood; f != nil {
		if err := r.flood(ctx, run, *f, passwords, sli); err != nil {
			return false, nil, err
		}
	}
	r.printf("\n")
	return r.printSLOs(q, sli), sli, nil
}

// applyUsers replaces every KafkaUser with the learner's and returns each
// user's SCRAM password. ok is false (and the reason printed) when a file
// is wrong or a user does not become ready.
func (r *Runner) applyUsers(ctx context.Context, files []string) (map[string]string, bool, error) {
	var names []string
	for _, f := range files {
		path := filepath.Join(r.Root, f)
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, false, err
		}
		var u kafkaUserFile
		if err := yaml.Unmarshal(b, &u); err != nil {
			r.printf("❌ %s is not valid YAML: %v\n", f, err)
			return nil, false, nil
		}
		if u.Kind != "KafkaUser" || u.Metadata.Name == "" || u.Metadata.Labels["strimzi.io/cluster"] != "studio" {
			r.printf("❌ %s must hold one KafkaUser with a name and the label strimzi.io/cluster: studio\n", f)
			return nil, false, nil
		}
		names = append(names, u.Metadata.Name)
	}
	r.printf("🧹 Removing KafkaUsers from earlier attempts\n")
	if err := r.Cluster.kubectl(ctx, "delete", "kafkauser", "--all", "--wait"); err != nil {
		return nil, false, err
	}
	for _, f := range files {
		r.printf("👤 Applying %s\n", f)
		if err := r.Cluster.kubectl(ctx, "apply", "-f", filepath.Join(r.Root, f)); err != nil {
			r.printf("❌ %v\n", err)
			return nil, false, nil
		}
	}
	passwords := map[string]string{}
	for _, n := range names {
		if err := r.Cluster.kubectl(ctx, "wait", "kafkauser/"+n, "--for=condition=Ready", "--timeout=120s"); err != nil {
			out, _ := exec.CommandContext(ctx, "kubectl", "-n", r.Cluster.Namespace, "get", "kafkauser", n,
				"-o", "jsonpath={.status.conditions[*].message}").Output()
			r.printf("❌ KafkaUser %s is not ready: %s\n", n, orNone(strings.TrimSpace(string(out))))
			return nil, false, nil
		}
		out, err := exec.CommandContext(ctx, "kubectl", "-n", r.Cluster.Namespace, "get", "secret", n,
			"-o", "jsonpath={.data.password}").Output()
		if err != nil {
			return nil, false, fmt.Errorf("read the password of %s: %w", n, err)
		}
		pass, err := base64.StdEncoding.DecodeString(string(out))
		if err != nil {
			return nil, false, err
		}
		passwords[n] = string(pass)
	}
	// The User Operator writes ACLs and quotas after the SCRAM credentials;
	// give the brokers a moment to see all of them.
	time.Sleep(5 * time.Second)
	r.printf("✅ %d KafkaUsers ready: %s\n", len(names), strings.Join(names, ", "))
	return passwords, true, nil
}

// seedTopic writes a few records as the lab's super user, so read checks
// have something to read.
func (r *Runner) seedTopic(ctx context.Context, topic string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(r.Cluster.Brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()
	for i := 0; i < 10; i++ {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(fmt.Sprintf(`{"seed":%d}`, i))}).FirstErr(); err != nil {
			return fmt.Errorf("seed %s: %w", topic, err)
		}
	}
	return nil
}

// tryAccess reports whether a check's operation succeeded, and if not why.
func (r *Runner) tryAccess(ctx context.Context, c AccessCheck, pass string) (bool, string) {
	if pass == "" {
		return false, "no such KafkaUser"
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	switch c.Op {
	case "write":
		cl, err := scramClient(c.User, pass)
		if err != nil {
			return false, err.Error()
		}
		defer cl.Close()
		err = cl.ProduceSync(ctx, &kgo.Record{Topic: c.Topic, Value: []byte(`{"check":true}`)}).FirstErr()
		return err == nil, accessError(err)
	case "read":
		cl, err := scramClient(c.User, pass, kgo.ConsumeTopics(c.Topic), kgo.ConsumerGroup(c.Group),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
		if err != nil {
			return false, err.Error()
		}
		defer cl.Close()
		for ctx.Err() == nil {
			fs := cl.PollFetches(ctx)
			if fs.NumRecords() > 0 {
				return true, ""
			}
			for _, e := range fs.Errors() {
				if !errors.Is(e.Err, context.DeadlineExceeded) && !errors.Is(e.Err, context.Canceled) {
					return false, accessError(e.Err)
				}
			}
		}
		return false, "nothing read in 20 s"
	}
	return false, "unknown operation " + c.Op
}

func accessError(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, kerr.TopicAuthorizationFailed):
		return "TOPIC_AUTHORIZATION_FAILED"
	case errors.Is(err, kerr.GroupAuthorizationFailed):
		return "GROUP_AUTHORIZATION_FAILED"
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		return "SASL_AUTHENTICATION_FAILED"
	}
	return err.Error()
}

// flood runs one team's backfill job, Kafka's own perf producer as that team's
// SCRAM user inside a broker pod, while live-ops reads live traffic, and
// measures both. Java clients honor quota throttling exactly; that is what
// a team's job would use.
func (r *Runner) flood(ctx context.Context, run *Run, f Flood, passwords map[string]string, sli map[string]float64) error {
	props := fmt.Sprintf("security.protocol=SASL_PLAINTEXT\nsasl.mechanism=SCRAM-SHA-512\n"+
		"sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"%s\" password=\"%s\";\n",
		f.User, passwords[f.User])
	pod := r.Cluster.pod(0)
	// The file holds the team's password: do not leave it in the pod, also when
	// writing it is interrupted.
	defer r.Cluster.kubectl(context.WithoutCancel(ctx), "exec", pod, "--", "rm", "-f", "/tmp/backfill.properties")
	write := exec.CommandContext(ctx, "kubectl", "-n", r.Cluster.Namespace, "exec", "-i", pod, "--",
		"sh", "-c", "cat > /tmp/backfill.properties")
	write.Stdin = strings.NewReader(props)
	if out, err := write.CombinedOutput(); err != nil {
		return fmt.Errorf("write the backfill job's config: %v: %s", err, out)
	}
	board, err := newBoard(run)
	if err != nil {
		return err
	}
	r.printf("🌊 %s backfills %d MB into %s while game servers send %.0f events/s and %s reads them\n",
		f.User, f.MB, f.Topic, run.Rate, f.LiveUser)
	liveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	warm := time.Now().Add(5 * time.Second)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		run := *run
		run.Events = 1 << 40
		produceTraffic(liveCtx, r.Cluster.Brokers, run.Topic.Name, &run, board, filepath.Join(r.Root, ".quest", "runs", "flood-ledger.csv"))
	}()
	// Live-ops: end-to-end latency of the live topic, from the producer's
	// timestamp to the poll that returned the record.
	var latMu sync.Mutex
	var lats []time.Duration
	wg.Add(1)
	go func() {
		defer wg.Done()
		cl, err := scramClient(f.LiveUser, passwords[f.LiveUser], kgo.ConsumeTopics(run.Topic.Name), kgo.ConsumerGroup(f.LiveGroup))
		if err != nil {
			return
		}
		defer cl.Close()
		for liveCtx.Err() == nil {
			fs := cl.PollFetches(liveCtx)
			now := time.Now()
			if now.Before(warm) {
				continue
			}
			latMu.Lock()
			fs.EachRecord(func(rec *kgo.Record) { lats = append(lats, now.Sub(rec.Timestamp)) })
			latMu.Unlock()
		}
	}()
	time.Sleep(time.Until(warm))

	records := f.MB * 16 // 64 KB each
	perf := func(args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "kubectl", append([]string{"-n", r.Cluster.Namespace, "exec", pod, "--",
			"env", "KAFKA_HEAP_OPTS=-Xmx192m"}, args...)...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	out, err := perf("bin/kafka-producer-perf-test.sh", "--topic", f.Topic, "--num-records", fmt.Sprint(records),
		"--record-size", "65536", "--throughput", "-1", "--bootstrap-server", "localhost:9095",
		"--command-config", "/tmp/backfill.properties")
	produceMBps, perr := perfRate(out, `\(([0-9.]+) MB/sec\)`)
	if err != nil || perr != nil {
		r.printf("   the backfill producer failed: %v %v\n%s\n", err, perr, lastLines(out, 3))
		produceMBps = 0
	}
	cancel()
	wg.Wait()

	latMu.Lock()
	slices.Sort(lats)
	p99 := 0.0
	if len(lats) > 0 {
		p99 = float64(lats[len(lats)*99/100].Milliseconds())
	}
	latMu.Unlock()
	sli["backfill_produce_mbps"] = produceMBps
	sli["live_p99_ms"] = p99
	r.printf("\n   %s wrote %.1f MB/s · live-ops p99 latency %.0f ms (%d records)\n", f.User, produceMBps, p99, len(lats))
	return nil
}

func perfRate(out, pattern string) (float64, error) {
	m := regexp.MustCompile(pattern).FindAllStringSubmatch(out, -1)
	if len(m) == 0 {
		return 0, fmt.Errorf("no rate in the output")
	}
	var v float64
	_, err := fmt.Sscan(m[len(m)-1][1], &v)
	return v, err
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return "   " + strings.Join(lines, "\n   ")
}
