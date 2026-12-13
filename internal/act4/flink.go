// Package act4 is quest's side of Act 4's lab: Flink's REST API and SQL
// Gateway (k8s/flink.yaml).
package act4

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// The lab's Flink endpoints, through their NodePorts.
const (
	RESTURL    = "http://localhost:30881"
	GatewayURL = "http://localhost:30883"
)

var client = &http.Client{Timeout: 30 * time.Second}

func call(ctx context.Context, method, url string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s (HTTP %d from %s)", flinkError(b), resp.StatusCode, strings.SplitN(url, "?", 2)[0])
	}
	if out == nil || len(b) == 0 {
		return nil
	}
	return json.Unmarshal(b, out)
}

// flinkError picks the most useful line out of Flink's error body: the
// root cause of the first error, without the Java stack.
func flinkError(b []byte) string {
	var e struct {
		Errors []string `json:"errors"`
	}
	if json.Unmarshal(b, &e) != nil || len(e.Errors) == 0 {
		return strings.TrimSpace(string(b))
	}
	return RootCause(strings.Join(e.Errors, "\n"))
}

// RootCause returns the last "Caused by:" message of a Java stack trace, or
// its first line.
func RootCause(trace string) string {
	cause := ""
	for _, line := range strings.Split(trace, "\n") {
		line = strings.TrimSpace(line)
		if c, ok := strings.CutPrefix(line, "Caused by: "); ok {
			cause = c
		}
	}
	if cause == "" {
		cause, _, _ = strings.Cut(strings.TrimSpace(trace), "\n")
	}
	return cause
}

// Job is one entry of the JobManager's job list.
type Job struct {
	ID    string `json:"jid"`
	Name  string `json:"name"`
	State string `json:"state"`
}

// Running reports whether the job is still alive (or about to be).
func (j Job) Running() bool {
	switch j.State {
	case "FINISHED", "CANCELED", "FAILED", "SUSPENDED":
		return false
	}
	return true
}

// Jobs lists every job the cluster knows.
func Jobs(ctx context.Context) ([]Job, error) {
	var out struct {
		Jobs []Job `json:"jobs"`
	}
	err := call(ctx, http.MethodGet, RESTURL+"/jobs/overview", nil, &out)
	return out.Jobs, err
}

// JobState returns one job's state.
func JobState(ctx context.Context, id string) (string, error) {
	var out struct {
		State string `json:"state"`
	}
	err := call(ctx, http.MethodGet, RESTURL+"/jobs/"+id, nil, &out)
	return out.State, err
}

// JobFailure returns the root cause of the job's latest failure, or "".
func JobFailure(ctx context.Context, id string) (string, error) {
	var out struct {
		RootException string `json:"root-exception"`
	}
	if err := call(ctx, http.MethodGet, RESTURL+"/jobs/"+id+"/exceptions", nil, &out); err != nil {
		return "", err
	}
	if out.RootException == "" {
		return "", nil
	}
	return RootCause(out.RootException), nil
}

// Cancel cancels a job.
func Cancel(ctx context.Context, id string) error {
	return call(ctx, http.MethodPatch, RESTURL+"/jobs/"+id+"?mode=cancel", nil, nil)
}

// CancelAll cancels every running job and waits until none runs.
func CancelAll(ctx context.Context) error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		jobs, err := Jobs(ctx)
		if err != nil {
			return err
		}
		alive := 0
		for _, j := range jobs {
			if !j.Running() {
				continue
			}
			alive++
			if j.State != "CANCELLING" {
				if err := Cancel(ctx, j.ID); err != nil {
					return err
				}
			}
		}
		if alive == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d Flink jobs are still running after 2 minutes", alive)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Session is a SQL Gateway session: SET statements, catalogs, and tables
// created in it last until it closes.
type Session struct {
	handle string
}

// OpenSession opens a session with the given configuration.
func OpenSession(ctx context.Context, conf map[string]string) (*Session, error) {
	var out struct {
		Handle string `json:"sessionHandle"`
	}
	err := call(ctx, http.MethodPost, GatewayURL+"/v3/sessions", map[string]any{
		"sessionName": "quest", "properties": conf,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &Session{out.Handle}, nil
}

// Close closes the session. Jobs it submitted keep running.
func (s *Session) Close(ctx context.Context) error {
	return call(ctx, http.MethodDelete, GatewayURL+"/v3/sessions/"+s.handle, nil, nil)
}

// Execute runs one statement and waits for its result. For an INSERT it
// returns the submitted job's ID; for a query, its rows.
func (s *Session) Execute(ctx context.Context, stmt string) (jobID string, rows [][]any, err error) {
	var op struct {
		Handle string `json:"operationHandle"`
	}
	if err := call(ctx, http.MethodPost, GatewayURL+"/v3/sessions/"+s.handle+"/statements",
		map[string]any{"statement": stmt}, &op); err != nil {
		return "", nil, err
	}
	next := fmt.Sprintf("/v3/sessions/%s/operations/%s/result/0?rowFormat=JSON", s.handle, op.Handle)
	for next != "" {
		var res struct {
			ResultType string `json:"resultType"`
			JobID      string `json:"jobID"`
			Results    struct {
				Data []struct {
					Fields []any `json:"fields"`
				} `json:"data"`
			} `json:"results"`
			NextURI string `json:"nextResultUri"`
		}
		if err := call(ctx, http.MethodGet, GatewayURL+next, nil, &res); err != nil {
			return "", nil, err
		}
		if res.JobID != "" {
			jobID = res.JobID
		}
		for _, d := range res.Results.Data {
			rows = append(rows, d.Fields)
		}
		if res.ResultType == "EOS" {
			break
		}
		if res.ResultType == "NOT_READY" {
			select {
			case <-ctx.Done():
				return "", nil, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
		}
		next = res.NextURI
	}
	return jobID, rows, nil
}
