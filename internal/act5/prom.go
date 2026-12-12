// Package act5 is quest's side of Act 5's lab: Prometheus's API
// (k8s/monitoring.yaml) and the incident referee.
package act5

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// PrometheusURL is the lab's Prometheus, through its NodePort.
const PrometheusURL = "http://localhost:30990"

var client = &http.Client{Timeout: 15 * time.Second}

// Reload tells Prometheus to read its configuration and rule files again.
// A rule file that does not load is an error that names the problem.
func Reload(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, PrometheusURL+"/-/reload", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s", strings.TrimSpace(string(b)))
	}
	return nil
}

func get(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, PrometheusURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("GET %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// RuleCount returns how many alerting rules Prometheus has loaded.
func RuleCount(ctx context.Context) (int, error) {
	var out struct {
		Data struct {
			Groups []struct {
				Rules []struct {
					Type string `json:"type"`
				} `json:"rules"`
			} `json:"groups"`
		} `json:"data"`
	}
	if err := get(ctx, "/api/v1/rules", &out); err != nil {
		return 0, err
	}
	n := 0
	for _, g := range out.Data.Groups {
		for _, r := range g.Rules {
			if r.Type == "alerting" {
				n++
			}
		}
	}
	return n, nil
}

// Alert is one active alert.
type Alert struct {
	Labels map[string]string `json:"labels"`
	State  string            `json:"state"` // pending or firing
}

// Name is the alert's name and its incident label, as quest reports it.
func (a Alert) Name() string {
	return a.Labels["alertname"] + "{incident=" + a.Labels["incident"] + "}"
}

// Firing returns the alerts that are firing now.
func Firing(ctx context.Context) ([]Alert, error) {
	var out struct {
		Data struct {
			Alerts []Alert `json:"alerts"`
		} `json:"data"`
	}
	if err := get(ctx, "/api/v1/alerts", &out); err != nil {
		return nil, err
	}
	var firing []Alert
	for _, a := range out.Data.Alerts {
		if a.State == "firing" {
			firing = append(firing, a)
		}
	}
	return firing, nil
}

// Query evaluates an instant PromQL query and returns its first value, or
// false if the result is empty.
func Query(ctx context.Context, q string) (float64, bool, error) {
	var out struct {
		Data struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := get(ctx, "/api/v1/query?query="+urlEscape(q), &out); err != nil {
		return 0, false, err
	}
	if len(out.Data.Result) == 0 {
		return 0, false, nil
	}
	var v float64
	s, _ := out.Data.Result[0].Value[1].(string)
	_, err := fmt.Sscan(s, &v)
	return v, err == nil, err
}
