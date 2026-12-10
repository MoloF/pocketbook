package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// allBudgets is the budgets object of a profile that sets every budget. Six
// of them are about the operations of the ledger and eleven about the
// pipeline, so the profile has to run both: soakRates, in the place of the
// rate, makes it.
const allBudgets = `{
	"latency_p50_ms": 5, "latency_p95_ms": 20, "latency_p99_ms": 50, "latency_worst_ms": 1000,
	"errors": 0, "hangs": 0,
	"rss_slope_mib_per_min": 1, "rss_peak_mib": 200,
	"goroutines_slope_per_min": 1, "goroutines_peak": 300,
	"rate_share": 0.95,
	"ledger_latency_p50_ms": 10, "ledger_latency_p95_ms": 50, "ledger_latency_p99_ms": 100, "ledger_latency_worst_ms": 2000,
	"ledger_errors": 0, "ledger_rate_share": 0.95,
	"ledger_invariant_violations": 0, "reconcile_age_worst_s": 15, "pool_in_use_share": 0.9,
	"pipeline_lost": 0, "pipeline_duplicates": 0, "pipeline_order_violations": 0, "watchdog_stalls": 0,
	"outbox_age_worst_s": 5, "consumer_lag_worst": 500,
	"pipeline_latency_p50_ms": 250, "pipeline_latency_p99_ms": 1000, "pipeline_rate_share": 0.95,
	"harness_rss_slope_mib_per_min": 1, "harness_goroutines_slope_per_min": 1,
	"pgbouncer_wait_worst_ms": 100
}`

// soakRates is the three rates of the soak profile.
const soakRates = `"rate": 100, "ledger_rate": 50, "pipeline_rate": 100`

func writeBudgets(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "budgets.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write budgets: %v", err)
	}
	return path
}

// The budgets file shipped next to the scenario must hold both profiles
// `make load` runs.
func TestShippedProfilesLoad(t *testing.T) {
	for _, name := range []string{"smoke", "soak"} {
		t.Run(name, func(t *testing.T) {
			p, err := loadProfile("../healthz.budgets.json", name)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if p.Name != name {
				t.Errorf("profile name = %q, want %q", p.Name, name)
			}
		})
	}
}

func TestLoadProfile(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		profile string
		// wantErr is a part of the expected error; empty means no error.
		wantErr      string
		wantDuration time.Duration
	}{
		{
			name:         "soak of five minutes",
			file:         `{"soak": {` + soakRates + `, "duration": "5m", "budgets": ` + allBudgets + `}}`,
			profile:      "soak",
			wantDuration: 5 * time.Minute,
		},
		{
			name:         "soak longer than five minutes",
			file:         `{"soak": {` + soakRates + `, "duration": "30m", "budgets": ` + allBudgets + `}}`,
			profile:      "soak",
			wantDuration: 30 * time.Minute,
		},
		{
			// RM-0001 AC-06, DEC-100005: a soak shorter than five minutes is refused.
			name:    "soak a second short of five minutes is refused",
			file:    `{"soak": {` + soakRates + `, "duration": "4m59s", "budgets": ` + allBudgets + `}}`,
			profile: "soak",
			wantErr: "a run of 4m59s with the budget rss_slope_mib_per_min is refused",
		},
		{
			name:    "soak of one minute is refused",
			file:    `{"soak": {` + soakRates + `, "duration": "1m", "budgets": ` + allBudgets + `}}`,
			profile: "soak",
			wantErr: "a run of 1m0s with the budget rss_slope_mib_per_min is refused",
		},
		{
			// The refusal follows the RSS slope budget, whatever the profile
			// is called.
			name:    "another profile with the RSS slope budget a second short of five minutes is refused",
			file:    `{"stress": {"rate": 100, "duration": "4m59s", "budgets": {"errors": 0, "rss_peak_mib": 200, "rss_slope_mib_per_min": 1}}}`,
			profile: "stress",
			wantErr: "a run of 4m59s with the budget rss_slope_mib_per_min is refused",
		},
		{
			name:         "the same profile without the RSS slope budget is accepted",
			file:         `{"stress": {"rate": 100, "duration": "4m59s", "budgets": {"errors": 0, "rss_peak_mib": 200}}}`,
			profile:      "stress",
			wantDuration: 4*time.Minute + 59*time.Second,
		},
		{
			name:         "another profile with the RSS slope budget of exactly five minutes is accepted",
			file:         `{"stress": {"rate": 100, "duration": "5m", "budgets": {"errors": 0, "rss_peak_mib": 200, "rss_slope_mib_per_min": 1}}}`,
			profile:      "stress",
			wantDuration: 5 * time.Minute,
		},
		{
			// The profile `make load` runs by default: the budget alone turns
			// its half a minute into a refusal that names the shortest run.
			name:    "smoke with the RSS slope budget is refused",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "rss_slope_mib_per_min": 1}}}`,
			profile: "smoke",
			wantErr: "a run of 30s with the budget rss_slope_mib_per_min is refused: memory growth is not judged on a run shorter than 5m0s",
		},
		{
			name:    "soak with a budget left out",
			file:    `{"soak": {"rate": 100, "duration": "5m", "budgets": {"errors": 0}}}`,
			profile: "soak",
			wantErr: "is not set: a soak checks every budget",
		},
		{
			// RM-0001 AC-06: the length of a soak hangs on the RSS slope budget, so a
			// soak must not get shorter by leaving that budget out.
			name: "a short soak without the RSS slope budget is refused all the same",
			file: `{"soak": {"rate": 100, "duration": "1m", "budgets": {
				"latency_p50_ms": 5, "latency_p95_ms": 20, "latency_p99_ms": 50, "latency_worst_ms": 1000,
				"errors": 0, "hangs": 0, "rss_peak_mib": 200,
				"goroutines_slope_per_min": 1, "goroutines_peak": 300, "rate_share": 0.95
			}}}`,
			profile: "soak",
			wantErr: "budget rss_slope_mib_per_min is not set: a soak checks every budget",
		},
		{
			name:         "smoke may be short and check errors only",
			file:         `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			name:    "profile without any budget",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {}}}`,
			profile: "smoke",
			wantErr: "no budget is set",
		},
		{
			name:    "negative budget",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": -1}}}`,
			profile: "smoke",
			wantErr: "budget errors is -1",
		},
		{
			name:    "rate share above one",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"rate_share": 95}}}`,
			profile: "smoke",
			wantErr: "rate_share is 95",
		},
		{
			name:    "ledger rate share above one",
			file:    `{"smoke": {"rate": 20, "ledger_rate": 10, "duration": "30s", "budgets": {"ledger_rate_share": 95}}}`,
			profile: "smoke",
			wantErr: "ledger_rate_share is 95",
		},
		{
			name:    "share of the pool above one",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"pool_in_use_share": 90}}}`,
			profile: "smoke",
			wantErr: "pool_in_use_share is 90",
		},
		{
			name:         "smoke with ledger operations and a budget on their errors",
			file:         `{"smoke": {"rate": 20, "ledger_rate": 10, "duration": "30s", "budgets": {"errors": 0, "ledger_errors": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			// With no operation to fail, the budget would hold whatever the
			// ledger does.
			name:    "a budget on the ledger operations in a profile that runs none",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "ledger_errors": 0}}}`,
			profile: "smoke",
			wantErr: "budget ledger_errors is set and ledger_rate is not",
		},
		{
			name:    "a budget on the latency of the ledger in a profile that runs no operations",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"ledger_latency_p99_ms": 100}}}`,
			profile: "smoke",
			wantErr: "budget ledger_latency_p99_ms is set and ledger_rate is not",
		},
		{
			// What the service says of its ledger needs no load on it.
			name:         "a budget on the violations in a profile that runs no operations",
			file:         `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"ledger_invariant_violations": 0, "reconcile_age_worst_s": 15}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			name:    "a soak that runs no ledger operations",
			file:    `{"soak": {"rate": 100, "duration": "5m", "budgets": ` + allBudgets + `}}`,
			profile: "soak",
			wantErr: "budget ledger_latency_p50_ms is set and ledger_rate is not",
		},
		{
			name:         "smoke with the pipeline and budgets on its events",
			file:         `{"smoke": {"rate": 20, "pipeline_rate": 20, "duration": "30s", "budgets": {"errors": 0, "pipeline_lost": 0, "pipeline_order_violations": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			// With no event to lose, the budget would hold whatever the
			// relay and the consumer do.
			name:    "a budget on the lost events in a profile that runs no pipeline",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "pipeline_lost": 0}}}`,
			profile: "smoke",
			wantErr: "budget pipeline_lost is set and pipeline_rate is not",
		},
		{
			// The service has a watchdog of its own, on the checks of its
			// ledger: its stalls are counted with or without a pipeline.
			name:         "a budget on the watchdog in a profile that runs no pipeline",
			file:         `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "watchdog_stalls": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			name:    "a budget on the age of the outbox in a profile that runs no pipeline",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "outbox_age_worst_s": 5}}}`,
			profile: "smoke",
			wantErr: "budget outbox_age_worst_s is set and pipeline_rate is not",
		},
		{
			name:    "a soak that runs no pipeline",
			file:    `{"soak": {"rate": 100, "ledger_rate": 50, "duration": "5m", "budgets": ` + allBudgets + `}}`,
			profile: "soak",
			wantErr: "budget pipeline_lost is set and pipeline_rate is not",
		},
		{
			name:    "pipeline rate share above one",
			file:    `{"smoke": {"rate": 20, "pipeline_rate": 20, "duration": "30s", "budgets": {"pipeline_rate_share": 95}}}`,
			profile: "smoke",
			wantErr: "pipeline_rate_share is 95",
		},
		{
			name:    "negative pipeline rate",
			file:    `{"smoke": {"rate": 20, "pipeline_rate": -1, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "pipeline_rate is -1",
		},
		{
			name:    "pipeline rate the harness cannot keep",
			file:    `{"smoke": {"rate": 20, "pipeline_rate": 5001, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "pipeline_rate is 5001",
		},
		{
			// The memory of the harness is judged like that of the service:
			// not on a run shorter than five minutes.
			name:    "a profile with the RSS slope budget of the harness a second short of five minutes is refused",
			file:    `{"stress": {"rate": 100, "pipeline_rate": 100, "duration": "4m59s", "budgets": {"errors": 0, "harness_rss_slope_mib_per_min": 4}}}`,
			profile: "stress",
			wantErr: "a run of 4m59s with the budget harness_rss_slope_mib_per_min is refused: memory growth is not judged on a run shorter than 5m0s",
		},
		{
			name:         "the same profile of exactly five minutes is accepted",
			file:         `{"stress": {"rate": 100, "pipeline_rate": 100, "duration": "5m", "budgets": {"errors": 0, "harness_rss_slope_mib_per_min": 4}}}`,
			profile:      "stress",
			wantDuration: 5 * time.Minute,
		},
		{
			name:    "negative ledger rate",
			file:    `{"smoke": {"rate": 20, "ledger_rate": -1, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "ledger_rate is -1",
		},
		{
			name:    "ledger rate the harness cannot keep",
			file:    `{"smoke": {"rate": 20, "ledger_rate": 1001, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "ledger_rate is 1001",
		},
		{
			name:    "zero rate",
			file:    `{"smoke": {"rate": 0, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "rate is 0",
		},
		{
			name:    "zero duration",
			file:    `{"smoke": {"rate": 20, "duration": "0s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "duration is 0s",
		},
		{
			name:    "duration that is not one",
			file:    `{"smoke": {"rate": 20, "duration": "half a minute", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "invalid duration",
		},
		{
			name:    "duration as a number",
			file:    `{"smoke": {"rate": 20, "duration": 30, "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "want a duration in quotes",
		},
		{
			// A misspelled budget must not be skipped together with its check.
			name:    "misspelled budget",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"erors": 0}}}`,
			profile: "smoke",
			wantErr: `unknown field "erors"`,
		},
		{
			name:    "profile the file does not have",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "stress",
			wantErr: `no profile "stress", only smoke`,
		},
		{
			name:    "file that is not JSON",
			file:    `rate: 20`,
			profile: "smoke",
			wantErr: "budgets file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := loadProfile(writeBudgets(t, tt.file), tt.profile)
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("loadProfile succeeded, want an error with %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("loadProfile error = %q, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if got := time.Duration(p.Duration); got != tt.wantDuration {
				t.Errorf("duration = %s, want %s", got, tt.wantDuration)
			}
		})
	}
}

// RM-0001 AC-06, DEC-100005, DEC-100073, DEC-100094, DEC-100107: a soak checks every
// one of the thirty-two budgets written down for it, the eleven of the
// first stages, the nine that came with the ledger, the eleven that came
// with the pipeline and the one that came with PgBouncer. The names are
// listed here and not taken from the code, so a budget the code stopped
// asking for is noticed.
func TestSoakWithoutOneBudgetIsRefused(t *testing.T) {
	limits := map[string]float64{
		"latency_p50_ms":                   5,
		"latency_p95_ms":                   20,
		"latency_p99_ms":                   50,
		"latency_worst_ms":                 1000,
		"errors":                           0,
		"hangs":                            0,
		"rss_slope_mib_per_min":            1,
		"rss_peak_mib":                     200,
		"goroutines_slope_per_min":         1,
		"goroutines_peak":                  300,
		"rate_share":                       0.95,
		"ledger_latency_p50_ms":            10,
		"ledger_latency_p95_ms":            50,
		"ledger_latency_p99_ms":            100,
		"ledger_latency_worst_ms":          2000,
		"ledger_errors":                    0,
		"ledger_rate_share":                0.95,
		"ledger_invariant_violations":      0,
		"reconcile_age_worst_s":            15,
		"pool_in_use_share":                0.9,
		"pipeline_lost":                    0,
		"pipeline_duplicates":              0,
		"pipeline_order_violations":        0,
		"watchdog_stalls":                  0,
		"outbox_age_worst_s":               5,
		"consumer_lag_worst":               500,
		"pipeline_latency_p50_ms":          250,
		"pipeline_latency_p99_ms":          1000,
		"pipeline_rate_share":              0.95,
		"harness_rss_slope_mib_per_min":    1,
		"harness_goroutines_slope_per_min": 1,
		"pgbouncer_wait_worst_ms":          100,
	}
	// soakWithout is a budgets file with a soak of five minutes that sets
	// every budget but the one named.
	soakWithout := func(t *testing.T, missing string) string {
		t.Helper()
		kept := make(map[string]float64, len(limits))
		for name, limit := range limits {
			if name != missing {
				kept[name] = limit
			}
		}
		set, err := json.Marshal(kept)
		if err != nil {
			t.Fatalf("encode the budgets: %v", err)
		}
		return writeBudgets(t, `{"soak": {`+soakRates+`, "duration": "5m", "budgets": `+string(set)+`}}`)
	}

	// With nothing left out the profile is accepted: each refusal below is
	// about the one missing budget and nothing else in the file.
	if _, err := loadProfile(soakWithout(t, ""), "soak"); err != nil {
		t.Fatalf("soak with all thirty-two budgets: %v", err)
	}

	tests := []struct {
		missing string
	}{
		{missing: "latency_p50_ms"},
		{missing: "latency_p95_ms"},
		{missing: "latency_p99_ms"},
		{missing: "latency_worst_ms"},
		{missing: "errors"},
		{missing: "hangs"},
		{missing: "rss_slope_mib_per_min"},
		{missing: "rss_peak_mib"},
		{missing: "goroutines_slope_per_min"},
		{missing: "goroutines_peak"},
		{missing: "rate_share"},
		{missing: "ledger_latency_p50_ms"},
		{missing: "ledger_latency_p95_ms"},
		{missing: "ledger_latency_p99_ms"},
		{missing: "ledger_latency_worst_ms"},
		{missing: "ledger_errors"},
		{missing: "ledger_rate_share"},
		{missing: "ledger_invariant_violations"},
		{missing: "reconcile_age_worst_s"},
		{missing: "pool_in_use_share"},
		{missing: "pipeline_lost"},
		{missing: "pipeline_duplicates"},
		{missing: "pipeline_order_violations"},
		{missing: "watchdog_stalls"},
		{missing: "outbox_age_worst_s"},
		{missing: "consumer_lag_worst"},
		{missing: "pipeline_latency_p50_ms"},
		{missing: "pipeline_latency_p99_ms"},
		{missing: "pipeline_rate_share"},
		{missing: "harness_rss_slope_mib_per_min"},
		{missing: "harness_goroutines_slope_per_min"},
		{missing: "pgbouncer_wait_worst_ms"},
	}
	if len(tests) != len(limits) || len(tests) != 32 {
		t.Fatalf("%d budgets are left out in turn, want each of the %d", len(tests), len(limits))
	}

	for _, tt := range tests {
		t.Run(tt.missing, func(t *testing.T) {
			_, err := loadProfile(soakWithout(t, tt.missing), "soak")
			want := "budget " + tt.missing + " is not set: a soak checks every budget"
			if err == nil {
				t.Fatalf("loadProfile succeeded, want an error with %q", want)
			}
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("loadProfile error = %q, want it to contain %q", err, want)
			}
		})
	}
}

func TestLoadProfileWithoutAFile(t *testing.T) {
	_, err := loadProfile(filepath.Join(t.TempDir(), "absent.json"), "smoke")
	if err == nil {
		t.Fatal("loadProfile succeeded without a file, want an error")
	}
}
