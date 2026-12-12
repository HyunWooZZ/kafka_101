package quest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"text/tabwriter"
	"time"

	"github.com/twmb/franz-go/pkg/sr"
)

// SchemaSLINames lists the SLIs of schema quests.
var SchemaSLINames = []string{"wrong_decisions", "unsafe_accepted", "safe_rejected", "wrong_verdicts"}

// Proposal is one schema change another team tries to register.
type Proposal struct {
	File string `yaml:"file"`
	// Safe says whether every reader of the topic (old and new code, old and
	// new data) can live with the change.
	Safe bool `yaml:"safe"`
}

// SchemaCase is one run of a learner's compatibility check.
type SchemaCase struct {
	Name string `yaml:"name"`
	// Registered are the versions the subject holds before the check
	// (none: the subject does not exist yet).
	Registered    []string `yaml:"registered"`
	Compatibility string   `yaml:"compatibility"`
	Candidate     string   `yaml:"candidate"`
	// Want is "compatible" (exit 0) or "incompatible" (any other exit code).
	Want string `yaml:"want"`
}

// prepareSubject recreates subject with level as its compatibility (empty:
// leave it to the global default) and registers files in order.
func (r *Runner) prepareSubject(ctx context.Context, reg *sr.Client, subject string, level sr.CompatibilityLevel, files []string) error {
	if err := resetSubject(ctx, subject); err != nil {
		return err
	}
	if level != 0 {
		res := reg.SetCompatibility(ctx, sr.SetCompatibility{Level: level}, subject)
		if err := res[0].Err; err != nil {
			return fmt.Errorf("set compatibility of %s: %w", subject, err)
		}
	}
	for _, f := range files {
		text, err := os.ReadFile(filepath.Join(r.Root, f))
		if err != nil {
			return err
		}
		if _, err := reg.CreateSchema(ctx, subject, sr.Schema{Schema: string(text), Type: sr.TypeAvro}); err != nil {
			return fmt.Errorf("register %s under %s: %w", f, subject, err)
		}
	}
	return nil
}

// isIncompatible tells a registry's "no, that would break readers" (409)
// from every other failure.
func isIncompatible(err error) bool {
	var re *sr.ResponseError
	return errors.As(err, &re) && re.StatusCode == http.StatusConflict
}

// inspectCompatibilityGate replays another team's release against the
// compatibility the learner set on the subject (or globally): the subject
// starts over with Base, then every proposal is registered in order, and
// each must be accepted exactly when it is safe.
func (r *Runner) inspectCompatibilityGate(ctx context.Context, in *Inspect) (map[string]float64, error) {
	reg, err := sr.NewClient(sr.URLs(RegistryURL))
	if err != nil {
		return nil, err
	}
	res := reg.Compatibility(sr.WithParams(ctx, sr.DefaultToGlobal), in.Subject)
	var re *sr.ResponseError
	if err := res[0].Err; err != nil && !(errors.As(err, &re) && re.StatusCode == http.StatusNotFound) {
		return nil, fmt.Errorf("read compatibility of %s: %w", in.Subject, err)
	}
	level := res[0].Level
	if level == 0 {
		level = sr.CompatBackward // the registry's default
	}
	r.printf("🔎 %s uses %s compatibility\n", in.Subject, level)
	// The setting is put back explicitly: a permanent delete of the subject
	// may take it along.
	r.printf("🧹 Starting %s over with %s\n", in.Subject, in.Base)
	if err := r.prepareSubject(ctx, reg, in.Subject, level, []string{in.Base}); err != nil {
		return nil, err
	}

	r.printf("📨 The matchmaking team registers its changes, one by one\n")
	tw := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "\n   proposal\tsafe for every reader\tregistry\tresult")
	var unsafeAccepted, safeRejected int
	for _, p := range in.Proposals {
		text, err := os.ReadFile(filepath.Join(r.Root, p.File))
		if err != nil {
			return nil, err
		}
		_, err = reg.CreateSchema(ctx, in.Subject, sr.Schema{Schema: string(text), Type: sr.TypeAvro})
		accepted := err == nil
		if err != nil && !isIncompatible(err) {
			return nil, fmt.Errorf("register %s: %w", p.File, err)
		}
		verdict, mark := "rejected", "✅"
		if accepted {
			verdict = "accepted"
		}
		switch {
		case accepted && !p.Safe:
			unsafeAccepted++
			mark = "❌ breaks readers"
		case !accepted && p.Safe:
			safeRejected++
			mark = "❌ blocks a safe change"
		}
		fmt.Fprintf(tw, "   %s\t%v\t%s\t%s\n", filepath.Base(p.File), p.Safe, verdict, mark)
	}
	tw.Flush()
	return map[string]float64{
		"wrong_decisions": float64(unsafeAccepted + safeRejected),
		"unsafe_accepted": float64(unsafeAccepted),
		"safe_rejected":   float64(safeRejected),
	}, nil
}

// runSchemaCheck runs the learner's compatibility check once per case, the
// way a CI job would: the subject is set up, the program gets the candidate
// schema, and its exit code is the verdict.
func (r *Runner) runSchemaCheck(ctx context.Context, q *Quest, bin string) (bool, map[string]float64, error) {
	reg, err := sr.NewClient(sr.URLs(RegistryURL))
	if err != nil {
		return false, nil, err
	}
	tw := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "\n   case\twant\tyour check\tresult")
	wrong := 0
	for _, c := range q.Run.Cases {
		subject := "l7.ci-" + c.Name + "-value"
		var level sr.CompatibilityLevel
		if c.Compatibility != "" {
			if err := level.UnmarshalText([]byte(c.Compatibility)); err != nil {
				return false, nil, err
			}
		}
		if err := r.prepareSubject(ctx, reg, subject, level, c.Registered); err != nil {
			return false, nil, err
		}
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		cmd := exec.CommandContext(cctx, bin,
			"-registry", RegistryURL,
			"-subject", subject,
			"-schema", filepath.Join(r.Root, c.Candidate),
		)
		cmd.Stdout, cmd.Stderr = r.Out, r.Out
		r.printf("▶ case %s: %s against %s\n", c.Name, c.Candidate, subject)
		err := cmd.Run()
		cancel()
		got := "compatible"
		if err != nil {
			got = "incompatible"
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				got = "did not run: " + err.Error()
			}
		}
		mark := "✅"
		if got != c.Want {
			wrong++
			mark = "❌"
		}
		fmt.Fprintf(tw, "   %s\t%s\t%s\t%s\n", c.Name, c.Want, got, mark)
	}
	tw.Flush()
	sli := map[string]float64{"completed": 1, "wrong_verdicts": float64(wrong)}
	return r.printSLOs(q, sli), sli, nil
}
