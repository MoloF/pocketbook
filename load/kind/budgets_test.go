package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The file of the repository holds every profile, and each passes its
// checks.
func TestLoadProfile_repository(t *testing.T) {
	for _, name := range []string{profileSteady, profileLimit, profileScale, profileScenario} {
		t.Run(name, func(t *testing.T) {
			if _, err := loadProfile("../kind.budgets.json", name); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLoadProfile(t *testing.T) {
	const limitOK = `"start_rate": 100, "rate_step": 100, "max_rate": 300, "step_duration": "1m", "players": 30, "max_vus": 50,
		"budgets": {"restarts": 0, "oom_kills": 0, "bet_p99_ms": 200, "bet_errors": 0, "rate_share": 0.95, "refused_share": 0.05,
		"ledger_invariant_violations": 0, "reconcile_age_worst_s": 180, "unbalanced_operations": 0, "bets_lost": 0,
		"bets_not_held_once": 0, "dlq_messages": 0}`
	const scenarioBudgets = `"ledger_invariant_violations": 0, "reconcile_age_worst_s": 180, "unbalanced_operations": 0, "bets_lost": 0,
		"bets_not_held_once": 0, "dlq_messages": 0, "idempotency_violations": 0, "bets_not_projected": 0, "outbox_drain_s": 60`
	tests := []struct {
		name    string
		profile string
		file    string
		// wantErr is a part of the error; empty, the profile loads.
		wantErr string
	}{
		{name: "limit", profile: "limit", file: `{"limit": {` + limitOK + `}}`},
		{name: "no such profile in the file", profile: "steady", file: `{"limit": {` + limitOK + `}}`, wantErr: `no profile "steady"`},
		{name: "a profile of another name", profile: "burst", file: `{"burst": {` + limitOK + `}}`, wantErr: "no such profile"},
		{
			name: "a misspelled budget", profile: "limit",
			file:    `{"limit": {` + strings.Replace(limitOK, `"restarts"`, `"restart"`, 1) + `}}`,
			wantErr: `unknown field "restart"`,
		},
		{
			name: "a budget missing", profile: "limit",
			file:    `{"limit": {` + strings.Replace(limitOK, `"bets_lost": 0,`, "", 1) + `}}`,
			wantErr: "budgets missing: bets_lost",
		},
		{
			name: "steps that miss the top", profile: "limit",
			file:    `{"limit": {` + strings.Replace(limitOK, `"max_rate": 300`, `"max_rate": 250`, 1) + `}}`,
			wantErr: "whole steps",
		},
		{
			name: "too few players for the top rate", profile: "limit",
			file:    `{"limit": {` + strings.Replace(limitOK, `"players": 30`, `"players": 29`, 1) + `}}`,
			wantErr: "300 bets a second need 30 players",
		},
		{
			name: "fewer VUs than players", profile: "limit",
			file:    `{"limit": {` + strings.Replace(limitOK, `"max_vus": 50`, `"max_vus": 29`, 1) + `}}`,
			wantErr: "max_vus as many at least",
		},
		{
			name: "replicas outside scale", profile: "limit",
			file:    `{"limit": {"replicas": [1, 2], ` + limitOK + `}}`,
			wantErr: "the replicas belong to scale",
		},
		{
			name: "scale without replicas", profile: "scale",
			file:    `{"scale": {` + limitOK + `}}`,
			wantErr: "scale needs the replicas",
		},
		{
			name: "steady with steps", profile: "steady",
			file: `{"steady": {"bet_rate": 10, "duration": "5m", "rate_step": 10, "players": 5, "max_vus": 10,
				"budgets": {"ledger_invariant_violations": 0}}}`,
			wantErr: "the steps and the replicas belong to limit and scale",
		},
		{
			name: "a warm-up without pages", profile: "scenario",
			file: `{"scenario": {"bet_rate": 10, "duration": "5m", "site_warmup": "1m", "players": 5, "max_vus": 10,
				"budgets": {"ledger_invariant_violations": 0, "reconcile_age_worst_s": 180, "unbalanced_operations": 0, "bets_lost": 0,
				"bets_not_held_once": 0, "dlq_messages": 0}}}`,
			wantErr: "a warm-up needs site_rate",
		},
		{
			name: "a slope of memory over a short load", profile: "scenario",
			file:    `{"scenario": {"bet_rate": 10, "duration": "10m", "players": 5, "max_vus": 10, "budgets": {` + scenarioBudgets + `, "memory_slope_mib_per_min": 1}}}`,
			wantErr: "a slope of memory needs a load of 15m0s at least",
		},
		{
			name: "a slope of memory over a load long enough", profile: "scenario",
			file: `{"scenario": {"bet_rate": 10, "duration": "15m", "players": 5, "max_vus": 10, "budgets": {` + scenarioBudgets + `, "stack_memory_slope_mib_per_min": 2}}}`,
		},
		{
			name: "a duration that is no duration", profile: "scenario",
			file:    `{"scenario": {"bet_rate": 10, "duration": 300}}`,
			wantErr: "want a duration in quotes",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "budgets.json")
			if err := os.WriteFile(path, []byte(tt.file), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := loadProfile(path, tt.profile)
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("loadProfile: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("loadProfile = %v, want an error with %q", err, tt.wantErr)
			}
		})
	}
}

func TestProfile_steps(t *testing.T) {
	steady := Profile{BetRate: 50}
	if got := steady.steps(); len(got) != 1 || got[0] != 50 {
		t.Errorf("steady steps = %v, want [50]", got)
	}
	limit := Profile{StartRate: 100, RateStep: 100, MaxRate: 400}
	if got := limit.steps(); len(got) != 4 || got[0] != 100 || got[3] != 400 {
		t.Errorf("limit steps = %v, want [100 200 300 400]", got)
	}
}

// k6 of the Job is the k6 the Makefile installs: the two read one script.
func TestK6Image_version(t *testing.T) {
	makefile, err := os.ReadFile("../../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	version := regexp.MustCompile(`(?m)^K6_VERSION\s*:= v(\S+)$`).FindSubmatch(makefile)
	if version == nil {
		t.Fatal("the Makefile names no K6_VERSION")
	}
	if !strings.HasPrefix(k6Image, "grafana/k6:"+string(version[1])+"@sha256:") {
		t.Errorf("k6Image = %s, want grafana/k6:%s by its digest", k6Image, version[1])
	}
}
