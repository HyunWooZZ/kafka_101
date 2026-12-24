// Package quest loads level definitions, runs quests against the local
// cluster, and keeps the learner's progress.
package quest

import (
	"bytes"
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Level struct {
	ID    string `yaml:"id"`
	Title string `yaml:"title"`
	Act   int    `yaml:"act"`
	Book  string `yaml:"book"`
	Guide string `yaml:"guide"`
	Notes string `yaml:"notes"`
	// SLA is the promise Partition Studio makes to another team in the story.
	// Quest SLOs are the internal targets that keep that promise.
	SLA    string  `yaml:"sla"`
	Quests []Quest `yaml:"quests"`
	// Needs lists optional lab components (see Components) that quest
	// starts before any quest of this level runs.
	Needs []string `yaml:"needs"`

	dir string
}

type Quest struct {
	ID     string `yaml:"id"`
	Type   string `yaml:"type"` // tutorial | mission | boss | quiz | exploration
	Title  string `yaml:"title"`
	Goal   string `yaml:"goal"`
	Points int    `yaml:"points"`
	// Read lists the guide's headings to read before this quest, without the
	// leading #s.
	Read []string `yaml:"read"`
	// Steps split a mission into parts a learner can finish one at a time.
	Steps []Step `yaml:"steps"`
	// Predict lists NOTES.md sections that must be written before a run.
	Predict []string `yaml:"predict"`
	// Answer lists NOTES.md sections that must be written to pass.
	Answer  []string    `yaml:"answer"`
	Run     *Run        `yaml:"run"`
	Inspect *Inspect    `yaml:"inspect"`
	SLOs    []SLO       `yaml:"slos"`
	Chaos   []ChaosStep `yaml:"chaos"`
	// Hints and Review live in spoilers/<level>.yaml, so that a learner who
	// opens level.yaml does not read them by accident.
	Hints  []string `yaml:"-"`
	Review string   `yaml:"-"`
}

// Run describes how to execute the learner's program.
//
// Kind "producer" (the default): the learner's program is the game server's
// shipper. It receives -brokers -topic -events -rate -seed -ledger, and the
// referee compares the ledger with the topic.
//
// Kind "consumer": quest itself produces the traffic and runs Instances
// copies of the learner's program, each with -brokers -topic -group -db
// -instance. The referee compares the database with the topic.
//
// Kind "processor": like consumer, but each instance also gets -output and
// writes results to the Output topic, which the referee reads with
// read_committed isolation.
//
// Kind "schema_check": no Kafka traffic. The learner's program is a
// compatibility check, run once per case with -registry -subject -schema;
// exit code 0 means compatible. SLI: wrong_verdicts.
//
// Kind "traffic": no learner program. quest produces traffic into a topic
// the learner configured (KeepTopic) while chaos runs, then checks that every
// acknowledged event survived.
type Run struct {
	Kind    string    `yaml:"kind"`
	Program string    `yaml:"program"`
	Topic   TopicSpec `yaml:"topic"`
	Events  int64     `yaml:"events"`
	Rate    float64   `yaml:"rate"`
	Seed    int64     `yaml:"seed"`
	Timeout Duration  `yaml:"timeout"`
	// Format is the encoding of game events: "json" (the default) or "avro".
	// With avro, programs also get -registry, the topic's value subject is
	// reset before the run, and the referee decodes through the registry.
	Format string `yaml:"format"`
	// SchemaVersions are registered before traffic starts (avro only); the
	// first one is the version written at the start. Defaults to [1].
	SchemaVersions []int `yaml:"schema_versions"`
	// PoisonRatio is the share of records a careful consumer must not apply.
	PoisonRatio float64 `yaml:"poison_ratio"`
	// OfflineRatio is the share of events whose event_time is up to
	// OfflineMaxDays days old (clients syncing offline play).
	OfflineRatio   float64 `yaml:"offline_ratio"`
	OfflineMaxDays int     `yaml:"offline_max_days"`
	// LateRatio is the share of events the game servers hold back for up
	// to LateMaxDelayMs before sending (out of order by event time).
	LateRatio      float64 `yaml:"late_ratio"`
	LateMaxDelayMs int     `yaml:"late_max_delay_ms"`
	// HotKeyRatio is the share of events three players produce (chaos.Dials).
	HotKeyRatio float64 `yaml:"hot_key_ratio"`
	// BotRatio and AbuseRatio are generator v4's cheaters (chaos.Dials).
	BotRatio   float64 `yaml:"bot_ratio"`
	AbuseRatio float64 `yaml:"abuse_ratio"`

	// Consumer runs only.
	Instances int    `yaml:"instances"`
	Group     string `yaml:"group"`
	// DuplicateRatio is the share of events the game servers send twice, as
	// at-least-once producers upstream do.
	DuplicateRatio float64 `yaml:"duplicate_ratio"`
	// DrainTimeout is how long the group may take to catch up after the last
	// event was produced.
	DrainTimeout Duration `yaml:"drain_timeout"`
	// GroupProtocols, if set, plays the quest once per protocol ("classic",
	// "consumer", or "share" for a KIP-932 share group), passing
	// -group-protocol to every instance, and shows the results side by side.
	GroupProtocols []string `yaml:"group_protocols"`
	// DrainBy is how quest decides the group caught up: "lag" (the default:
	// committed offsets reached the end) or "effects" (player_stats holds
	// every effect, for pipelines that finish work outside the topic's
	// offsets, such as retry topics). Share group plays always use effects.
	DrainBy string `yaml:"drain_by"`
	// DLQ is a dead-letter topic quest creates for the run and passes as
	// -dlq. The referee compares it with the ledger's poison records.
	DLQ TopicSpec `yaml:"dlq"`
	// BrokerDLQ makes the broker write a share group's dead letters: quest
	// applies the learner's two properties files, passes -dlq none, and
	// grades the topic the group's file names. DLQ gives its partitions.
	BrokerDLQ *BrokerDLQ `yaml:"broker_dlq"`
	// ExtraTopics are created fresh for the run, for the learner's own use
	// (a retry topic, for example).
	ExtraTopics []TopicSpec `yaml:"extra_topics"`
	// FraudFailureRatio is the share of events whose studio.CheckFraud fails
	// with ErrTryAgain for a while; FraudCheckMs is its cost per event.
	FraudFailureRatio float64 `yaml:"fraud_failure_ratio"`
	FraudCheckMs      int     `yaml:"fraud_check_ms"`

	// Schema check runs only.
	Cases []SchemaCase `yaml:"cases"`

	// Processor runs only.
	Output TopicSpec `yaml:"output"`
	// OutputEvents is which events the output must hold: "purchases" (the
	// default) or "all".
	OutputEvents string `yaml:"output_events"`
	// OutputSchemaVersion, if set, is the schema version every output record
	// must be written with, its amounts converted from the input's (avro).
	OutputSchemaVersion int `yaml:"output_schema_version"`
	// KeepTopic uses the topic as the learner left it instead of recreating it.
	KeepTopic bool `yaml:"keep_topic"`

	// Connector runs only (Act 3): Connector is the learner's KafkaConnector
	// file, Table the Iceberg table it must fill ("namespace.table"), and
	// RequireColumns the columns the table must have at the end.
	Connector      string   `yaml:"connector"`
	Table          string   `yaml:"table"`
	RequireColumns []string `yaml:"require_columns"`
	// PartitionBy is the partition spec the table must have, like
	// "day(event_time)".
	PartitionBy string `yaml:"partition_by"`

	// Maintenance runs only (Act 3): Program is the learner's job, run every
	// JobEvery while traffic runs (never if unset) and once after the sink
	// drained, each run limited to JobTimeout (default 2 minutes).
	JobEvery   Duration `yaml:"job_every"`
	JobTimeout Duration `yaml:"job_timeout"`

	// CDC runs only (Act 3): Connectors are the learner's files, applied in
	// order (source first). quest seeds Players rows into the players table,
	// makes Changes changes at Rate, optionally writes NoiseMB to an
	// uncaptured table, and measures the slots' WAL SlotSettle after Table
	// matched the source. Masking runs (Act 3) use the same fields: Players
	// accounts with personal data, and Changes to them.
	Connectors []string `yaml:"connectors"`
	Players    int      `yaml:"players"`
	Changes    int      `yaml:"changes"`
	NoiseMB    int      `yaml:"noise_mb"`
	SlotSettle Duration `yaml:"slot_settle"`

	// Outbox runs only (Act 3): the payment provider declines this share of
	// purchases (act3.Declined); Connectors[0] is the outbox connector.
	DeclineRatio float64 `yaml:"decline_ratio"`

	// Flink runs only (Act 4): SQL is the learner's script, submitted to the
	// SQL Gateway. The job counts events per tumbling Window of event time
	// into Output; quest grades the windows that end Grace before the newest
	// event.
	SQL    string   `yaml:"sql"`
	Window Duration `yaml:"window"`
	Grace  Duration `yaml:"grace"`
	// DetectAfter makes a Flink run a detection quest: the job alerts on
	// cheaters into Output, and a cheater counts once it sent this many
	// suspicious events (wins for bots, purchases for abusers).
	DetectAfter int `yaml:"detect_after"`

	// Incident runs only (Act 5): Rules is the learner's Prometheus rule
	// file; quest causes the Incidents (incidentNames) one after another
	// while traffic runs, and grades alerts with Grace after each.
	Rules     string     `yaml:"rules"`
	Incidents []Incident `yaml:"incidents"`

	// Tenant runs only (Act 5): Users are the learner's KafkaUser files;
	// quest tries each Access check with the user's SCRAM login, and plays
	// a Flood if set.
	Users  []string      `yaml:"users"`
	Access []AccessCheck `yaml:"access"`
	Flood  *Flood        `yaml:"flood"`

	// Rebalance runs only (Act 5): the cluster goes to Brokers brokers (4
	// adds broker 4, 3 removes it) while traffic runs, and Rebalance is the
	// learner's KafkaRebalance, given RebalanceTimeout to finish.
	Rebalance        string   `yaml:"rebalance"`
	Brokers          int      `yaml:"brokers"`
	RebalanceTimeout Duration `yaml:"rebalance_timeout"`

	// Storage runs only (Act 5): TopicFile is the learner's KafkaTopic for
	// Topic, and Settle how long quest waits after the traffic before it
	// measures what is still on the brokers' disks.
	TopicFile string   `yaml:"topic_file"`
	Settle    Duration `yaml:"settle"`

	// Failover runs only (Act 5): Mirror is the learner's KafkaMirrorMaker2.
	// quest's live-ops consumer reads Topic in Group at ConsumeRate on the
	// studio cluster, and moves to the DR cluster FailoverAfter the traffic
	// ends.
	// Active-active runs (Act 5) use Mirror too, a file of several
	// KafkaMirrorMaker2, and Settle to watch for looping copies.
	Mirror        string   `yaml:"mirror"`
	ConsumeRate   float64  `yaml:"consume_rate"`
	FailoverAfter Duration `yaml:"failover_after"`

	// Zone runs only (Act 1, L4): quest's dashboard consumer runs in Zone
	// with the learner's ConsumerConfig (a properties file) and reads Topic
	// from the three-zone cluster while the game servers write it, until
	// DrainTimeout after the last event.
	ConsumerConfig string `yaml:"consumer_config"`
	Zone           string `yaml:"zone"`
}

// Inspect describes a quest graded by looking at the cluster rather than by
// running a program.
//
// Kind "topic_setup": the learner creates Topic and writes records to it.
// SLIs: partitions, replication_factor, keyed_records, unkeyed_records.
//
// Kind "player_location": quest fills Topic with traffic and names a player;
// the learner finds which partition holds that player's events and how many
// there are, and writes both into the Answer notes section.
// SLIs: answer_partition_correct, answer_events_correct.
//
// Kind "fix_topic": quest creates Topic from Legacy with data in it; the
// learner fixes it in place. SLIs: replication_factor, min_insync_replicas,
// unclean_leader_election, lost_events.
//
// Kind "compatibility_gate": the learner sets Subject's compatibility in
// Schema Registry; quest starts the subject over with Base and registers
// Proposals in order. SLIs: wrong_decisions, unsafe_accepted, safe_rejected.
type Inspect struct {
	Kind       string     `yaml:"kind"`
	Topic      TopicSpec  `yaml:"topic"`
	Legacy     *TopicSpec `yaml:"legacy"`
	Events     int64      `yaml:"events"`
	Rate       float64    `yaml:"rate"`
	Seed       int64      `yaml:"seed"`
	AnswerNote string     `yaml:"answer_note"`

	// Compatibility gate only. Files are relative to the repository root.
	Subject   string     `yaml:"subject"`
	Base      string     `yaml:"base"`
	Proposals []Proposal `yaml:"proposals"`
}

type TopicSpec struct {
	Name              string            `yaml:"name"`
	Partitions        int32             `yaml:"partitions"`
	ReplicationFactor int16             `yaml:"replication_factor"`
	Configs           map[string]string `yaml:"configs"`
}

// BrokerDLQ names the learner's settings (properties files) for a share
// group's dead-letter queue: the group's, and those of the topic.
type BrokerDLQ struct {
	Group string `yaml:"group"`
	Topic string `yaml:"topic"`
}

// Step is one part of a quest. Its code is marked TODO(<quest ID><step ID>),
// like TODO(L3-2b), and its SLOs (names of the quest's SLIs) tell the learner
// when it is done. SLOs no step names must hold in every step.
type Step struct {
	ID    string   `yaml:"id"`
	Title string   `yaml:"title"`
	SLOs  []string `yaml:"slos"`
}

// completedSLO is graded in every run, on top of the quest's own SLOs.
var completedSLO = SLO{SLI: "completed", Op: ">=", Target: 1, Why: "exits without error within the time limit"}

// SLO is one objective on one SLI measured by the referee.
type SLO struct {
	SLI    string  `yaml:"sli"`
	Op     string  `yaml:"op"` // "<=" or ">="
	Target float64 `yaml:"target"`
	Unit   string  `yaml:"unit"`
	Why    string  `yaml:"why"`
}

func (s SLO) Met(v float64) bool {
	if s.Op == ">=" {
		return v >= s.Target
	}
	return v <= s.Target
}

type ChaosStep struct {
	At Duration `yaml:"at"`
	// Action is one of kill_leader, kill_instance, start_instance,
	// freeze_instance, thaw_instance, hang_instance, kill_brokers, freeze_brokers, thaw_brokers,
	// add_partitions, kill_registry, schema_version, kill_connect,
	// pause_connector, resume_connector, set_dials, kill_taskmanager,
	// add_column (masking runs only).
	Action string `yaml:"action"`
	// Target is the instance number for *_instance actions.
	Target int `yaml:"target"`
	// Brokers lists node IDs for *_brokers actions.
	Brokers []int32 `yaml:"brokers"`
	// Partitions is the new partition count for add_partitions.
	Partitions int `yaml:"partitions"`
	// Version is the schema version game servers write from now on, for
	// schema_version.
	Version int `yaml:"version"`
	// Connector is the KafkaConnector resource for *_connector actions.
	Connector string `yaml:"connector"`
	// Dials are generator dials set_dials changes from now on, by their
	// JSON names (internal/chaos), like offline_ratio.
	Dials map[string]any `yaml:"dials"`
}

func (r *Run) avro() bool { return r.Format == "avro" }

func (r *Run) versions() []int {
	if len(r.SchemaVersions) == 0 {
		return []int{1}
	}
	return r.SchemaVersions
}

type Duration struct{ time.Duration }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	d.Duration = v
	return err
}

// decodeStrict rejects fields v does not have: a misspelled one, or hints and
// reviews put back into level.yaml.
func decodeStrict(b []byte, v any) error {
	d := yaml.NewDecoder(bytes.NewReader(b))
	d.KnownFields(true)
	return d.Decode(v)
}

// loadSpoilers fills in the quests' hints and reviews from path, which holds
// them by quest ID.
func (l *Level) loadSpoilers(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	spoilers := map[string]struct {
		Hints  []string `yaml:"hints"`
		Review string   `yaml:"review"`
	}{}
	if err := decodeStrict(b, &spoilers); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	for i := range l.Quests {
		q := &l.Quests[i]
		q.Hints, q.Review = spoilers[q.ID].Hints, spoilers[q.ID].Review
		delete(spoilers, q.ID)
	}
	for id := range spoilers {
		return fmt.Errorf("%s: %s has no quest %q", path, l.ID, id)
	}
	return nil
}

// LoadLevels reads every levels/*/level.yaml under root, with its hints and
// reviews from spoilers/, ordered by level number (L2 before L10).
func LoadLevels(root string) ([]*Level, error) {
	paths, err := filepath.Glob(filepath.Join(root, "levels", "*", "level.yaml"))
	if err != nil {
		return nil, err
	}
	var levels []*Level
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var l Level
		if err := decodeStrict(b, &l); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		l.dir = filepath.Dir(p)
		if err := l.loadSpoilers(filepath.Join(root, "spoilers", filepath.Base(l.dir)+".yaml")); err != nil {
			return nil, err
		}
		levels = append(levels, &l)
	}
	// IDs are "L<n>" without leading zeros, so a shorter ID is a smaller number.
	slices.SortFunc(levels, func(a, b *Level) int {
		return cmp.Or(cmp.Compare(len(a.ID), len(b.ID)), strings.Compare(a.ID, b.ID))
	})
	return levels, nil
}

// Find returns the quest with the given ID and its level.
func Find(levels []*Level, id string) (*Level, *Quest, error) {
	for _, l := range levels {
		for i := range l.Quests {
			if strings.EqualFold(l.Quests[i].ID, id) {
				return l, &l.Quests[i], nil
			}
		}
	}
	return nil, nil, fmt.Errorf("no quest %q (see `quest status`)", id)
}

func (l *Level) NotesPath() string { return filepath.Join(l.dir, l.Notes) }
