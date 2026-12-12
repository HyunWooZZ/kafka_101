package quest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafka101/internal/ledger"
	"kafka101/internal/referee"
)

// InspectSLINames lists the SLIs inspection quests can use.
var InspectSLINames = []string{
	"partitions", "replication_factor", "keyed_records", "unkeyed_records",
	"answer_partition_correct", "answer_events_correct",
	"min_insync_replicas", "unclean_leader_election", "under_replicated_partitions",
}

// inspect grades a quest by looking at the cluster. prepared reports that the
// quest just set up data for the learner, which is not a failed attempt.
func (r *Runner) inspect(ctx context.Context, l *Level, q *Quest) (passed, prepared bool, sli map[string]float64, err error) {
	in := q.Inspect
	runDir := filepath.Join(r.Root, ".quest", "runs", q.ID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return false, false, nil, err
	}
	if err := r.Cluster.WaitHealthy(ctx, "", 3*time.Minute); err != nil {
		return false, false, nil, err
	}
	switch in.Kind {
	case "topic_setup":
		sli, err = r.inspectTopicSetup(ctx, in)
	case "player_location":
		sli, prepared, err = r.inspectPlayerLocation(ctx, l, in, runDir)
	case "fix_topic":
		sli, prepared, err = r.inspectFixTopic(ctx, in, runDir)
	case "compatibility_gate":
		sli, err = r.inspectCompatibilityGate(ctx, in)
	default:
		err = fmt.Errorf("unknown inspect kind %q", in.Kind)
	}
	if err != nil || prepared {
		return false, prepared, nil, err
	}
	sli["completed"] = 1 // the inspection itself ran to the end
	return r.printSLOs(q, sli), false, sli, nil
}

func (r *Runner) inspectTopicSetup(ctx context.Context, in *Inspect) (map[string]float64, error) {
	st, err := r.Cluster.DescribeTopic(ctx, in.Topic.Name)
	if err != nil {
		return nil, err
	}
	sli := map[string]float64{}
	if !st.Exists {
		r.printf("🔎 Topic %s does not exist yet.\n", in.Topic.Name)
		return sli, nil
	}
	var keyed, unkeyed float64
	err = referee.ReadTopic(ctx, r.Cluster.Brokers, in.Topic.Name, func(rec *kgo.Record) {
		if len(rec.Key) > 0 {
			keyed++
		} else {
			unkeyed++
		}
	})
	if err != nil {
		return nil, err
	}
	r.printf("🔎 %s: %d partitions, replication factor %d, %d keyed and %d unkeyed records\n",
		in.Topic.Name, st.Partitions, st.MinReplicas, int(keyed), int(unkeyed))
	sli["partitions"] = float64(st.Partitions)
	sli["replication_factor"] = float64(st.MinReplicas)
	sli["keyed_records"] = keyed
	sli["unkeyed_records"] = unkeyed
	return sli, nil
}

type locationState struct {
	Player string `json:"player"`
}

func (r *Runner) inspectPlayerLocation(ctx context.Context, l *Level, in *Inspect, runDir string) (map[string]float64, bool, error) {
	statePath := filepath.Join(runDir, "state.json")
	var st locationState
	b, err := os.ReadFile(statePath)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, false, err
	default:
		if err := json.Unmarshal(b, &st); err != nil {
			return nil, false, err
		}
	}
	ts, err := r.Cluster.DescribeTopic(ctx, in.Topic.Name)
	if err != nil {
		return nil, false, err
	}
	if st.Player == "" || !ts.Exists {
		player, err := r.prepareTraffic(ctx, in, in.Topic, runDir)
		if err != nil {
			return nil, false, err
		}
		b, _ := json.Marshal(locationState{Player: player})
		if err := os.WriteFile(statePath, b, 0o644); err != nil {
			return nil, false, err
		}
		r.printf("\n📦 %s now holds %d game events.\n", in.Topic.Name, in.Events)
		r.printf("🕵️  Find player %s: which partition holds their events, and how many events are there?\n", player)
		r.printf("   Write both under \"## %s\" in %s, for example:\n      partition: 4\n      events: 12\n   then run this check again.\n",
			in.AnswerNote, rel(r.Root, l.NotesPath()))
		return nil, true, nil
	}

	sections, err := readNotes(l.NotesPath())
	if err != nil {
		return nil, false, err
	}
	answer := sections[in.AnswerNote]
	if answer == "" {
		r.printf("🕵️  Still looking for player %s. Write your answer under \"## %s\".\n", st.Player, in.AnswerNote)
		return nil, true, nil
	}

	perPart := map[int32]int{}
	err = referee.ReadTopic(ctx, r.Cluster.Brokers, in.Topic.Name, func(rec *kgo.Record) {
		if string(rec.Key) == st.Player {
			perPart[rec.Partition]++
		}
	})
	if err != nil {
		return nil, false, err
	}
	gotPart, okPart := findInt(answer, `partition`)
	gotCount, okCount := findInt(answer, `events?`)
	sli := map[string]float64{"answer_partition_correct": 0, "answer_events_correct": 0}
	if okPart && perPart[int32(gotPart)] > 0 && len(perPart) == 1 {
		sli["answer_partition_correct"] = 1
	}
	total := 0
	for _, n := range perPart {
		total += n
	}
	if okCount && gotCount == total {
		sli["answer_events_correct"] = 1
	}
	if !okPart || !okCount {
		r.printf("📝 Could not read your answer. Use lines like \"partition: 4\" and \"events: 12\".\n")
	}
	r.printf("🔎 Your answer for %s: partition %s, events %s\n", st.Player, show(gotPart, okPart), show(gotCount, okCount))
	return sli, false, nil
}

func (r *Runner) inspectFixTopic(ctx context.Context, in *Inspect, runDir string) (map[string]float64, bool, error) {
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	ts, err := r.Cluster.DescribeTopic(ctx, in.Topic.Name)
	if err != nil {
		return nil, false, err
	}
	if _, lerr := os.Stat(ledgerPath); !ts.Exists || lerr != nil {
		legacy := *in.Legacy
		legacy.Name = in.Topic.Name
		if _, err := r.prepareTraffic(ctx, in, legacy, runDir); err != nil {
			return nil, false, err
		}
		r.printf("\n📦 %s is live with %d payment events, created the way the previous owner left it.\n", in.Topic.Name, in.Events)
		r.printf("🛠️  Inspect it, fix it in place without losing a single event, then run this check again.\n")
		return nil, true, nil
	}

	rep, err := referee.CheckTopic(ctx, r.Cluster.Brokers, in.Topic.Name, ledgerPath, nil, nil)
	if err != nil {
		return nil, false, err
	}
	minISR, _ := strconv.Atoi(ts.Configs["min.insync.replicas"])
	unclean := 0.0
	if ts.Configs["unclean.leader.election.enable"] == "true" {
		unclean = 1
	}
	r.printf("🔎 %s: %d partitions, replication factor %d, min.insync.replicas=%d, unclean.leader.election.enable=%v, %d under-replicated, %d of %d events present\n",
		in.Topic.Name, ts.Partitions, ts.MinReplicas, minISR, unclean == 1, ts.UnderReplicated, rep.Expected-rep.Lost, rep.Expected)
	return map[string]float64{
		"replication_factor":          float64(ts.MinReplicas),
		"min_insync_replicas":         float64(minISR),
		"unclean_leader_election":     unclean,
		"under_replicated_partitions": float64(ts.UnderReplicated),
		"lost_events":                 float64(rep.Lost),
	}, false, nil
}

// prepareTraffic recreates topic and fills it with in.Events events. It
// returns the player with the most events (ties go to the smallest ID).
func (r *Runner) prepareTraffic(ctx context.Context, in *Inspect, topic TopicSpec, runDir string) (string, error) {
	r.printf("🧹 Preparing %s\n", topic.Name)
	if err := r.Cluster.WaitWarm(ctx, 3*time.Minute); err != nil {
		return "", err
	}
	if err := r.Cluster.ResetTopic(ctx, topic); err != nil {
		return "", err
	}
	ledgerPath := filepath.Join(runDir, "ledger.csv")
	run := &Run{Events: in.Events, Rate: in.Rate, Seed: in.Seed}
	board, err := newBoard(run)
	if err != nil {
		return "", err
	}
	if err := produceTraffic(ctx, r.Cluster.Brokers, topic.Name, run, board, ledgerPath); err != nil {
		return "", err
	}
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return "", err
	}
	counts := map[string]int{}
	best := ""
	for _, row := range rows {
		counts[row.Key]++
		n := counts[row.Key]
		if n > counts[best] || (n == counts[best] && row.Key < best) {
			best = row.Key
		}
	}
	return best, nil
}

func findInt(text, label string) (int, bool) {
	m := regexp.MustCompile(`(?i)\b` + label + `\b\D*(\d+)`).FindStringSubmatch(text)
	if m == nil {
		return 0, false
	}
	n, err := strconv.Atoi(m[1])
	return n, err == nil
}

func show(n int, ok bool) string {
	if !ok {
		return "?"
	}
	return strings.TrimSpace(strconv.Itoa(n))
}
