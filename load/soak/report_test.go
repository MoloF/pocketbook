package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// soakReport is the report of a healthy five-minute soak: memory that grows
// by half a MiB a minute from 100 MiB, 60 goroutines.
func soakReport(t *testing.T) report {
	t.Helper()
	p := soakOfFiveMinutes()
	samples := fiveMinutesOfSamples(growing(100, 0.5), flat(60))
	measured, err := measure(p, healthySummary(), samples)
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	checks := judge(p.Budgets, measured)
	return report{
		Profile:   p.Name,
		StartedAt: time.Date(2026, 12, 9, 6, 0, 0, 0, time.UTC),
		Duration:  p.Duration,
		Rate:      p.Rate,
		Host:      thisHost(),
		Passed:    allPass(checks),
		Failures:  []string{},
		Checks:    checks,
		Outcome:   &measured,
		Samples:   samples,
	}
}

// field returns the value at a dotted path of a decoded JSON object.
func field(document map[string]any, path string) (any, bool) {
	var current any = document
	for _, key := range strings.Split(path, ".") {
		object, isObject := current.(map[string]any)
		if !isObject {
			return nil, false
		}
		value, present := object[key]
		if !present {
			return nil, false
		}
		current = value
	}
	return current, true
}

// AC-06, PRA-STAB-SOAK: the report of a soak holds the request time p50, p95,
// p99 and worst, the memory of the process, the goroutines over time and the
// hangs, with the memory slope of PRA-STAB-SLOPE. The JSON file is what a
// program reads, so its field names are part of the report.
func TestReportFileHoldsWhatASoakMustShow(t *testing.T) {
	base := filepath.Join(t.TempDir(), "soak-20261209T060000Z")
	if err := soakReport(t).write(base); err != nil {
		t.Fatalf("write: %v", err)
	}
	data, err := os.ReadFile(base + ".json")
	if err != nil {
		t.Fatalf("read the report: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatalf("report is not JSON: %v", err)
	}

	fields := []struct {
		path string
		want any
	}{
		{path: "profile", want: "soak"},
		{path: "started_at", want: "2026-12-09T06:00:00Z"},
		{path: "duration", want: "5m0s"},
		{path: "rate", want: 100.0},
		{path: "passed", want: true},
		{path: "outcome.requests", want: 30000.0},
		{path: "outcome.rate_share", want: 1.0},
		{path: "outcome.latency_ms.p50", want: 0.5},
		{path: "outcome.latency_ms.p95", want: 1.0},
		{path: "outcome.latency_ms.p99", want: 2.0},
		{path: "outcome.latency_ms.worst", want: 20.0},
		{path: "outcome.errors", want: 0.0},
		{path: "outcome.hangs", want: 0.0},
		{path: "outcome.rss_peak_mib", want: 102.5},
		{path: "outcome.goroutines_slope_per_min", want: 0.0},
		{path: "outcome.goroutines_peak", want: 60.0},
	}
	for _, tt := range fields {
		t.Run(tt.path, func(t *testing.T) {
			got, present := field(document, tt.path)
			if !present {
				t.Fatalf("the report has no field %s", tt.path)
			}
			if got != tt.want {
				t.Errorf("%s = %v, want %v", tt.path, got, tt.want)
			}
		})
	}

	t.Run("memory slope over the last two thirds", func(t *testing.T) {
		got, _ := field(document, "outcome.rss_slope_mib_per_min")
		slope, isNumber := got.(float64)
		if !isNumber || !near(slope, 0.5) {
			t.Errorf("outcome.rss_slope_mib_per_min = %v, want 0.5", got)
		}
	})

	t.Run("one check for each budget", func(t *testing.T) {
		checks, _ := document["checks"].([]any)
		if len(checks) != len(soakOfFiveMinutes().Budgets.named()) {
			t.Fatalf("the report has %d checks, want one for each of the %d budgets",
				len(checks), len(soakOfFiveMinutes().Budgets.named()))
		}
		for _, entry := range checks {
			c, _ := entry.(map[string]any)
			for _, key := range []string{"name", "unit", "value", "budget", "at_least", "pass"} {
				if _, present := c[key]; !present {
					t.Errorf("check %v has no field %s", c["name"], key)
				}
			}
		}
	})

	t.Run("memory and goroutines over time", func(t *testing.T) {
		samples, _ := document["samples"].([]any)
		if len(samples) != 61 {
			t.Fatalf("the report has %d samples, want the 61 of the run", len(samples))
		}
		last, _ := samples[len(samples)-1].(map[string]any)
		want := map[string]any{"at_seconds": 300.0, "rss_mib": 102.5, "goroutines": 60.0}
		for key, value := range want {
			if last[key] != value {
				t.Errorf("last sample: %s = %v, want %v", key, last[key], value)
			}
		}
	})
}

// The Markdown file is the report a person reads and the pull request quotes.
func TestMarkdownReport(t *testing.T) {
	passing := soakReport(t)

	exceeded := soakReport(t)
	exceeded.Outcome.Hangs, exceeded.Outcome.Errors = 2, 2
	exceeded.Checks = judge(soakOfFiveMinutes().Budgets, *exceeded.Outcome)
	exceeded.Passed = allPass(exceeded.Checks)

	// A run with nothing measured: the service crashed under load.
	crashed := soakReport(t)
	crashed.Passed, crashed.Outcome, crashed.Checks = false, nil, nil
	crashed.Failures = []string{"the service exited during the run: exit status 2"}
	crashed.Samples = crashed.Samples[:7]

	tests := []struct {
		name   string
		report report
		// want are lines of the report; wantAbsent must not be in it.
		want       []string
		wantAbsent []string
		wantRows   int
	}{
		{
			name:   "a soak within its budgets",
			report: passing,
			want: []string{
				"# Load report: soak, PASS",
				"- Load: GET /healthz at 100 requests/s for 5m0s",
				"| Requests | 30000, 100 per second, 100% of the target rate |",
				"| Errors | 0 |",
				"| Hangs, no reply within 5s | 0 |",
				"| Latency p50 / p95 / p99 / worst, ms | 0.5 / 1 / 2 / 20 |",
				"| RSS of wallet-service | slope 0.5 MiB/min, peak 102.5 MiB |",
				"| Goroutines of wallet-service | slope 0 per minute, peak 60 |",
				"| RSS slope, MiB/min | 0.5 | <= 1 | ok |",
				"| hangs, requests | 0 | <= 0 | ok |",
				"| rate, % of target | 100 | >= 95 | ok |",
				"| 300 | 102.5 | 60 |",
			},
			wantAbsent: []string{"EXCEEDED", "## Failures"},
			wantRows:   61,
		},
		{
			name:   "a soak with hangs",
			report: exceeded,
			want: []string{
				"# Load report: soak, FAIL",
				"| Hangs, no reply within 5s | 2 |",
				"| hangs, requests | 2 | <= 0 | EXCEEDED |",
				"| errors, requests | 2 | <= 0 | EXCEEDED |",
				"| latency p99, ms | 2 | <= 50 | ok |",
			},
			wantAbsent: []string{"## Failures"},
			wantRows:   61,
		},
		{
			name:   "a run the service did not survive",
			report: crashed,
			want: []string{
				"# Load report: soak, FAIL",
				"## Failures",
				"- the service exited during the run: exit status 2",
				// What was sampled before the crash is still evidence.
				"| 30 | 100.25 | 60 |",
			},
			wantAbsent: []string{"## Measured", "## Budgets"},
			wantRows:   7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			markdown := tt.report.markdown()
			lines := map[string]bool{}
			for _, line := range strings.Split(markdown, "\n") {
				lines[line] = true
			}
			for _, want := range tt.want {
				if !lines[want] {
					t.Errorf("the report has no line %q:\n%s", want, markdown)
				}
			}
			for _, absent := range tt.wantAbsent {
				if strings.Contains(markdown, absent) {
					t.Errorf("the report contains %q:\n%s", absent, markdown)
				}
			}

			_, series, found := strings.Cut(markdown, "## Service over time\n\n| Time, s | RSS, MiB | Goroutines |\n| --- | --- | --- |\n")
			if !found {
				t.Fatalf("the report has no table of the service over time:\n%s", markdown)
			}
			if rows := strings.Count(series, "\n"); rows != tt.wantRows {
				t.Errorf("the table of the service over time has %d rows, want %d", rows, tt.wantRows)
			}
		})
	}
}

// DEC-100005 records the two profiles and the starting budgets. A budget made
// looser turns a soak that should fail into one that passes, so a change of
// the shipped file has to be repeated here, where a review sees it.
func TestShippedBudgetsAreTheRecordedOnes(t *testing.T) {
	tests := []struct {
		profile  string
		rate     int
		duration time.Duration
		budgets  map[string]float64
	}{
		{
			profile:  "smoke",
			rate:     20,
			duration: 30 * time.Second,
			budgets:  map[string]float64{"errors": 0},
		},
		{
			profile:  "soak",
			rate:     100,
			duration: 5 * time.Minute,
			budgets: map[string]float64{
				"latency_p50_ms":           5,
				"latency_p95_ms":           20,
				"latency_p99_ms":           50,
				"latency_worst_ms":         1000,
				"errors":                   0,
				"hangs":                    0,
				"rss_slope_mib_per_min":    1,
				"rss_peak_mib":             200,
				"goroutines_slope_per_min": 1,
				"goroutines_peak":          300,
				"rate_share":               0.95,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.profile, func(t *testing.T) {
			p, err := loadProfile("../healthz.budgets.json", tt.profile)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if p.Rate != tt.rate {
				t.Errorf("rate = %d requests/s, want %d", p.Rate, tt.rate)
			}
			if got := time.Duration(p.Duration); got != tt.duration {
				t.Errorf("duration = %s, want %s", got, tt.duration)
			}

			set := map[string]float64{}
			for _, budget := range p.Budgets.named() {
				if budget.value != nil {
					set[budget.name] = *budget.value
				}
			}
			if len(set) != len(tt.budgets) {
				t.Errorf("budgets set: %v, want exactly %v", set, tt.budgets)
			}
			for name, want := range tt.budgets {
				if got, isSet := set[name]; !isSet || got != want {
					t.Errorf("budget %s = %v (set: %v), want %v", name, got, isSet, want)
				}
			}
		})
	}
}
