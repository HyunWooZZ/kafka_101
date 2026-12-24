package quest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"kafka101/internal/act3"
	"kafka101/internal/act4"
	"kafka101/internal/act5"
	"kafka101/internal/chaos"
	"kafka101/internal/referee"
)

// TestLevelFiles checks every real level definition for mistakes that would
// otherwise only show up when a learner (or CI) plays the level.
func TestLevelFiles(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(levels) == 0 {
		t.Fatal("no levels found")
	}

	knownSLI := slices.Concat([]string{"completed"}, referee.SLINames, referee.ConsumerSLINames, InspectSLINames, SchemaSLINames, act3.SLINames, act4.SLINames, act4.AlertSLINames, act5.SLINames, RebalanceSLINames, StorageSLINames, FailoverSLINames, ZoneSLINames)
	knownProtocols := []string{"classic", "consumer", "share"}
	knownTypes := []string{"tutorial", "mission", "boss", "quiz", "exploration"}
	knownChaos := []string{"kill_leader", "kill_instance", "start_instance", "freeze_instance", "thaw_instance", "hang_instance", "kill_brokers", "freeze_brokers", "thaw_brokers", "add_partitions", "kill_registry", "schema_version", "kill_connect", "pause_connector", "resume_connector", "set_dials", "kill_taskmanager", "add_column"}
	seen := map[string]bool{}

	for _, l := range levels {
		t.Run(l.ID, func(t *testing.T) {
			if l.ID == "" || l.Title == "" || l.Book == "" {
				t.Errorf("level needs id, title, and book")
			}
			if _, err := os.Stat(filepath.Join(root, l.Guide)); err != nil {
				t.Errorf("guide %s: %v", l.Guide, err)
			}
			for _, c := range l.Needs {
				if !slices.Contains(Components, c) {
					t.Errorf("needs unknown component %q (known: %v)", c, Components)
				}
			}
			sections, err := readNotes(l.NotesPath())
			if err != nil {
				t.Fatalf("notes: %v", err)
			}
			for _, q := range l.Quests {
				if seen[q.ID] {
					t.Errorf("duplicate quest id %s", q.ID)
				}
				seen[q.ID] = true
				if !slices.Contains(knownTypes, q.Type) {
					t.Errorf("%s: unknown type %q", q.ID, q.Type)
				}
				if q.Points <= 0 || q.Title == "" || q.Goal == "" {
					t.Errorf("%s: needs points, title, and goal", q.ID)
				}
				for _, h := range append(slices.Clone(q.Predict), q.Answer...) {
					if _, ok := sections[h]; !ok {
						t.Errorf("%s: NOTES.md has no section %q", q.ID, h)
					}
				}
				if (q.Type == "mission" || q.Type == "boss") && len(q.Hints) == 0 {
					t.Errorf("%s: missions and boss fights need hints", q.ID)
				}
				// A compatibility gate's chaos is another team's release.
				gate := q.Inspect != nil && q.Inspect.Kind == "compatibility_gate"
				// An incident run's incidents, or a tenant run's flood, are its chaos.
				incidents := q.Run != nil && (len(q.Run.Incidents) > 0 || q.Run.Flood != nil || q.Run.Kind == "rebalance")
				if q.Type == "boss" && len(q.Chaos) == 0 && !gate && !incidents {
					t.Errorf("%s: a boss fight needs chaos", q.ID)
				}
				for _, c := range q.Chaos {
					if !slices.Contains(knownChaos, c.Action) {
						t.Errorf("%s: unknown chaos action %q", q.ID, c.Action)
					}
					if c.Action == "schema_version" && (q.Run == nil || !q.Run.avro() || !slices.Contains(q.Run.versions(), c.Version)) {
						t.Errorf("%s: schema_version %d needs an avro run that registers it in schema_versions", q.ID, c.Version)
					}
					if c.Action == "set_dials" {
						b, _ := json.Marshal(c.Dials)
						board, _ := chaos.NewBoard(chaos.Dials{SchemaVersion: 1})
						if len(c.Dials) == 0 {
							t.Errorf("%s: set_dials needs dials", q.ID)
						} else if _, err := board.Patch(b); err != nil {
							t.Errorf("%s: set_dials %s: %v", q.ID, b, err)
						}
					}
					if strings.HasSuffix(c.Action, "_connector") && c.Connector == "" {
						t.Errorf("%s: %s needs a connector", q.ID, c.Action)
					}
					if c.Action == "add_column" && (q.Run == nil || q.Run.Kind != "masking") {
						t.Errorf("%s: add_column needs a masking run", q.ID)
					}
					if c.Action == "kill_taskmanager" && !slices.Contains(l.Needs, "flink") {
						t.Errorf("%s: %s needs flink in the level's needs", q.ID, c.Action)
					}
					if (c.Action == "kill_connect" || strings.HasSuffix(c.Action, "_connector")) && !slices.Contains(l.Needs, "connect") {
						t.Errorf("%s: %s needs `needs: [connect]`", q.ID, c.Action)
					}
				}
				for _, s := range q.SLOs {
					if !slices.Contains(knownSLI, s.SLI) {
						t.Errorf("%s: unknown SLI %q", q.ID, s.SLI)
					}
					if s.Op != "<=" && s.Op != ">=" {
						t.Errorf("%s: SLO %s has op %q, want <= or >=", q.ID, s.SLI, s.Op)
					}
					if s.Why == "" {
						t.Errorf("%s: SLO %s needs a why", q.ID, s.SLI)
					}
				}
				if q.Run != nil && q.Run.Kind == "maintenance" && q.Run.Program == "" {
					t.Errorf("%s: a maintenance run needs the learner's job as program", q.ID)
				}
				if q.Run != nil && q.Run.Kind == "failover" {
					if _, err := os.Stat(filepath.Join(root, q.Run.Mirror)); err != nil {
						t.Errorf("%s: mirror: %v", q.ID, err)
					}
					if q.Run.Group == "" || q.Run.ConsumeRate <= 0 || q.Run.FailoverAfter.Duration <= 0 || !slices.Contains(l.Needs, "dr") {
						t.Errorf("%s: a failover run needs group, consume_rate, failover_after, and dr in needs", q.ID)
					}
				}
				if q.Run != nil && q.Run.Kind == "storage" {
					if _, err := os.Stat(filepath.Join(root, q.Run.TopicFile)); err != nil {
						t.Errorf("%s: topic_file: %v", q.ID, err)
					}
					if q.Run.Settle.Duration <= 0 || q.Run.Events <= 0 || !slices.Contains(l.Needs, "tiered-storage") {
						t.Errorf("%s: a storage run needs events, settle, and tiered-storage in needs", q.ID)
					}
				}
				if q.Run != nil && q.Run.Kind == "rebalance" {
					if _, err := os.Stat(filepath.Join(root, q.Run.Rebalance)); err != nil {
						t.Errorf("%s: rebalance: %v", q.ID, err)
					}
					if (q.Run.Brokers != 3 && q.Run.Brokers != 4) || q.Run.RebalanceTimeout.Duration <= 0 || !slices.Contains(l.Needs, "cruise-control") {
						t.Errorf("%s: a rebalance run needs brokers 3 or 4, rebalance_timeout, and cruise-control in needs", q.ID)
					}
				}
				if q.Run != nil && q.Run.Kind == "tenants" {
					if len(q.Run.Users) == 0 || len(q.Run.Access) == 0 || !slices.Contains(l.Needs, "security") {
						t.Errorf("%s: a tenants run needs users, access checks, and security in needs", q.ID)
					}
					for _, u := range q.Run.Users {
						if _, err := os.Stat(filepath.Join(root, u)); err != nil {
							t.Errorf("%s: user file: %v", q.ID, err)
						}
					}
					for _, c := range q.Run.Access {
						if (c.Op != "read" && c.Op != "write") || (c.Want != "allow" && c.Want != "deny") || (c.Op == "read" && c.Group == "") {
							t.Errorf("%s: access check %v: op read (with a group) or write, want allow or deny", q.ID, c)
						}
					}
				}
				if q.Run != nil && q.Run.Kind == "incidents" {
					if _, err := os.Stat(filepath.Join(root, q.Run.Rules)); err != nil {
						t.Errorf("%s: rules: %v", q.ID, err)
					}
					if len(q.Run.Incidents) == 0 || q.Run.Grace.Duration <= 0 || !slices.Contains(l.Needs, "monitoring") {
						t.Errorf("%s: an incidents run needs incidents, grace, and monitoring in needs", q.ID)
					}
					for _, in := range q.Run.Incidents {
						if in.At.Duration <= incidentWarmup {
							t.Errorf("%s: incident %s starts during the %s warmup", q.ID, in.Name, incidentWarmup)
						}
						if !slices.Contains(incidentNames, in.Name) || in.For.Duration <= 0 {
							t.Errorf("%s: incident %q: want one of %v with a for", q.ID, in.Name, incidentNames)
						}
					}
				}
				if q.Run != nil && q.Run.Kind == "flink" {
					if _, err := os.Stat(filepath.Join(root, q.Run.SQL)); err != nil {
						t.Errorf("%s: sql: %v", q.ID, err)
					}
					if q.Run.Table == "" && q.Run.Output.Name == "" {
						t.Errorf("%s: a flink run needs a table or an output", q.ID)
					}
					if q.Run.Table == "" && q.Run.DetectAfter == 0 && (q.Run.Window.Duration <= 0 || q.Run.Grace.Duration <= 0) {
						t.Errorf("%s: a flink windows run needs window and grace", q.ID)
					}
				}
				if q.Run != nil && q.Run.Kind == "outbox" && (len(q.Run.Connectors) != 1 || q.Run.Program == "") {
					t.Errorf("%s: an outbox run needs one connector and the learner's service as program", q.ID)
				}
				if q.Run != nil && (q.Run.Kind == "cdc" || q.Run.Kind == "masking") {
					if len(q.Run.Connectors) == 0 || q.Run.Players == 0 || q.Run.Changes == 0 || q.Run.Rate == 0 {
						t.Errorf("%s: a %s run needs connectors, players, changes, and rate", q.ID, q.Run.Kind)
					}
					for _, c := range q.Run.Connectors {
						if _, err := os.Stat(filepath.Join(root, c)); err != nil {
							t.Errorf("%s: connector file: %v", q.ID, err)
						}
					}
				}
				if q.Run != nil && (q.Run.Kind == "connector" || q.Run.Kind == "maintenance") {
					if _, err := os.Stat(filepath.Join(root, q.Run.Connector)); err != nil {
						t.Errorf("%s: connector file: %v", q.ID, err)
					}
					if !strings.Contains(q.Run.Table, ".") {
						t.Errorf("%s: table %q needs a namespace", q.ID, q.Run.Table)
					}
					if !slices.Contains(l.Needs, "lakehouse") || !slices.Contains(l.Needs, "connect") {
						t.Errorf("%s: a connector run needs `needs: [lakehouse, connect]`", q.ID)
					}
				}
				if q.Run != nil && q.Inspect != nil {
					t.Errorf("%s: a quest has either run or inspect, not both", q.ID)
				}
				if in := q.Inspect; in != nil {
					switch in.Kind {
					case "topic_setup":
					case "player_location":
						if _, ok := sections[in.AnswerNote]; !ok || in.Events <= 0 || in.Rate <= 0 {
							t.Errorf("%s: player_location needs answer_note (a NOTES section), events, and rate", q.ID)
						}
					case "fix_topic":
						if in.Legacy == nil || in.Events <= 0 || in.Rate <= 0 {
							t.Errorf("%s: fix_topic needs legacy, events, and rate", q.ID)
						}
					case "compatibility_gate":
						if in.Subject == "" || in.Base == "" || len(in.Proposals) == 0 {
							t.Errorf("%s: compatibility_gate needs subject, base, and proposals", q.ID)
						}
						for _, f := range append([]string{in.Base}, proposalFiles(in.Proposals)...) {
							if _, err := os.Stat(filepath.Join(root, f)); err != nil {
								t.Errorf("%s: %v", q.ID, err)
							}
						}
					default:
						t.Errorf("%s: unknown inspect kind %q", q.ID, in.Kind)
					}
					if (in.Topic.Name == "" && in.Kind != "compatibility_gate") || len(q.SLOs) == 0 {
						t.Errorf("%s: inspect needs a topic name and SLOs", q.ID)
					}
				}
				if r := q.Run; r != nil {
					if r.Kind != "traffic" {
						if _, err := os.Stat(filepath.Join(root, r.Program)); err != nil {
							t.Errorf("%s: program %s: %v", q.ID, r.Program, err)
						}
					}
					// schema_check runs and cdc and masking runs (whose topics the
					// learner's connector names) have no topic or traffic of quest's.
					noTraffic := r.Kind == "schema_check" || r.Kind == "cdc" || r.Kind == "masking"
					// A storage run's partitions and replicas come from the learner's KafkaTopic.
					fromFile := r.Kind == "storage"
					if !noTraffic && (r.Topic.Name == "" || (!r.KeepTopic && !fromFile && (r.Topic.Partitions <= 0 || r.Topic.ReplicationFactor <= 0))) {
						t.Errorf("%s: topic needs name, partitions, and replication_factor (unless keep_topic)", q.ID)
					}
					if !noTraffic && (r.Events <= 0 || r.Rate <= 0 || r.Timeout.Duration <= 0) {
						t.Errorf("%s: run needs events, rate, and timeout", q.ID)
					}
					switch r.Kind {
					case "", "producer", "traffic", "connector", "maintenance", "cdc", "masking", "outbox", "flink", "incidents", "tenants", "rebalance", "storage", "failover", "active_active":
					case "schema_check":
						if len(r.Cases) == 0 {
							t.Errorf("%s: schema_check needs cases", q.ID)
						}
						for _, c := range r.Cases {
							if c.Want != "compatible" && c.Want != "incompatible" {
								t.Errorf("%s: case %s wants %q", q.ID, c.Name, c.Want)
							}
							for _, f := range append([]string{c.Candidate}, c.Registered...) {
								if _, err := os.Stat(filepath.Join(root, f)); err != nil {
									t.Errorf("%s: case %s: %v", q.ID, c.Name, err)
								}
							}
						}
					case "zones":
						if r.Zone == "" || r.DrainTimeout.Duration <= 0 {
							t.Errorf("%s: zones run needs zone and drain_timeout", q.ID)
						}
						if _, err := os.Stat(filepath.Join(root, r.ConsumerConfig)); err != nil {
							t.Errorf("%s: consumer_config: %v", q.ID, err)
						}
					case "consumer", "processor":
						if r.Kind == "processor" && r.Output.Name == "" {
							t.Errorf("%s: processor run needs an output topic", q.ID)
						}
						if r.Instances <= 0 || r.Group == "" || r.DrainTimeout.Duration <= 0 {
							t.Errorf("%s: consumer run needs instances, group, and drain_timeout", q.ID)
						}
						for _, c := range q.Chaos {
							// Chaos may start extra instances, as when a deployment scales out.
							if strings.HasSuffix(c.Action, "_instance") && (c.Target < 0 || c.Target >= 16) {
								t.Errorf("%s: chaos target %d out of range", q.ID, c.Target)
							}
							if c.Action == "add_partitions" && c.Partitions <= int(r.Topic.Partitions) {
								t.Errorf("%s: add_partitions must grow %s beyond %d partitions", q.ID, r.Topic.Name, r.Topic.Partitions)
							}
						}
						if b := r.BrokerDLQ; b != nil {
							for _, f := range []string{b.Group, b.Topic} {
								if _, err := readProperties(filepath.Join(root, f)); err != nil {
									t.Errorf("%s: broker_dlq: %v", q.ID, err)
								}
							}
							if !slices.Equal(r.GroupProtocols, []string{"share"}) || r.DLQ.Partitions <= 0 {
								t.Errorf("%s: broker_dlq needs group_protocols [share] and the dlq's partitions", q.ID)
							}
						}
						for _, p := range r.GroupProtocols {
							if !slices.Contains(knownProtocols, p) {
								t.Errorf("%s: unknown group protocol %q", q.ID, p)
							}
						}
					default:
						t.Errorf("%s: unknown run kind %q", q.ID, r.Kind)
					}
					if len(q.SLOs) == 0 {
						t.Errorf("%s: a run without SLOs cannot fail", q.ID)
					}
				}
			}
		})
	}
}

// TestSpoilersStayOut checks that hints and reviews load from spoilers/, and
// that they cannot slip back into level.yaml or name a quest that is gone.
func TestSpoilersStayOut(t *testing.T) {
	const level = "id: L9\nquests:\n  - id: L9-1\n    goal: Do it.\n"
	cases := []struct{ name, level, spoilers, err string }{
		{"in spoilers", level, "L9-1:\n  hints: [First.]\n  review: Done.\n", ""},
		{"hints in level.yaml", level + "    hints: [First.]\n", "{}\n", "hints"},
		{"unknown quest", level, "L9-7:\n  review: Done.\n", "L9-7"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			for path, text := range map[string]string{"levels/L9-x/level.yaml": c.level, "spoilers/L9-x.yaml": c.spoilers} {
				p := filepath.Join(root, path)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			levels, err := LoadLevels(root)
			if c.err != "" {
				if err == nil || !strings.Contains(err.Error(), c.err) {
					t.Fatalf("got error %v, want one about %q", err, c.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if q := levels[0].Quests[0]; len(q.Hints) != 1 || q.Review != "Done." {
				t.Errorf("hints %q and review %q did not load", q.Hints, q.Review)
			}
		})
	}
}

func TestMissedAFew(t *testing.T) {
	for _, c := range []struct {
		before, left int
		want         bool
	}{{57, 3, true}, {57, 0, false}, {20, 60, false}, {40, 10, false}} {
		if got := missedAFew(c.before, c.left); got != c.want {
			t.Errorf("missedAFew(%d, %d) = %v, want %v", c.before, c.left, got, c.want)
		}
	}
}

func TestSLOMet(t *testing.T) {
	cases := []struct {
		op     string
		target float64
		v      float64
		want   bool
	}{
		{"<=", 0, 0, true},
		{"<=", 0, 1, false},
		{"<=", 1000, 999.5, true},
		{">=", 1, 1, true},
		{">=", 0.999, 0.998, false},
	}
	for _, c := range cases {
		if got := (SLO{Op: c.op, Target: c.target}).Met(c.v); got != c.want {
			t.Errorf("%v %s %v: got %v, want %v", c.v, c.op, c.target, got, c.want)
		}
	}
}

func proposalFiles(ps []Proposal) []string {
	fs := make([]string, len(ps))
	for i, p := range ps {
		fs[i] = p.File
	}
	return fs
}
