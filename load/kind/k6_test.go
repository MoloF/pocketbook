package main

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestReadSummary(t *testing.T) {
	tests := []struct {
		name    string
		log     string
		wantErr string
	}{
		{
			name: "among other lines",
			log: "thresholds crossed\n" + unansweredPrefix + "run-bet-1-7\n" +
				summaryPrefix + `{"metrics": {}, "setup_data": {"setupEnd": 1797692081986}}` + "\n" + unansweredPrefix + "run-bet-2-9\n",
		},
		{name: "no summary", log: "level=error msg=\"setup failed\"\n", wantErr: "no summary"},
		{name: "setup never ended", log: summaryPrefix + `{"metrics": {}}` + "\n", wantErr: "setup did not finish"},
		{name: "a broken summary", log: summaryPrefix + "{\n", wantErr: "the summary of k6"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := readSummary(tt.log)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("readSummary = %v, want an error with %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || s.SetupData.SetupEnd != 1797692081986 {
				t.Fatalf("readSummary = %+v, %v", s, err)
			}
			if !slices.Equal(s.Unanswered, []string{"run-bet-1-7", "run-bet-2-9"}) {
				t.Errorf("the keys with no answer are %v, want both, wherever they are in the log", s.Unanswered)
			}
		})
	}
}

// Each step takes its own numbers out of the summary, and the share of its
// rate from what it sent over the whole step. A refusal for a closed market
// is refused, and every other answer but an acceptance a failure, by its
// answer: LINE_STALE of a copy of the line that falls behind among them.
func TestSummary_steps(t *testing.T) {
	var s k6Summary
	data := `{"metrics": {
		"bets_sent{step:0}": {"values": {"count": 6000}},
		"bet_answers{step:0,answer:accepted}": {"values": {"count": 5990}},
		"bet_answers{step:0,answer:MARKET_SUSPENDED}": {"values": {"count": 10}},
		"bet_answers{step:0,answer:LINE_STALE}": {"values": {"count": 0}},
		"bet_duration{step:0}": {"values": {"p(50)": 20, "p(95)": 60, "p(99)": 90, "max": 300}},
		"bets_sent{step:1}": {"values": {"count": 10800}},
		"bet_answers{step:1,answer:accepted}": {"values": {"count": 10788}},
		"bet_answers{step:1,answer:LINE_STALE}": {"values": {"count": 7}},
		"bet_answers{step:1,answer:bet_5xx}": {"values": {"count": 3}},
		"bet_answers{step:1,answer:catalog_5xx}": {"values": {"count": 2}},
		"bet_duration{step:1}": {"values": {"p(99)": 240}},
		"bets_sent{step:2}": {"values": {"count": 40}},
		"bet_answers{step:2,answer:accepted}": {"values": {"count": 36}}
	}, "setup_data": {"setupEnd": 1}}`
	if err := json.Unmarshal([]byte(data), &s); err != nil {
		t.Fatal(err)
	}
	steps := s.steps([]int{100, 200, 300}, time.Minute)
	want := []step{
		{Rate: 100, Sent: 6000, Accepted: 5990, Refused: 10, P50Ms: 20, P95Ms: 60, P99Ms: 90, MaxMs: 300, RateShare: 1},
		{Rate: 200, Sent: 10800, Accepted: 10788, Errors: 12, P99Ms: 240, RateShare: 0.9,
			Failures: map[string]float64{"LINE_STALE": 7, "bet_5xx": 3, "catalog_5xx": 2}},
		// The run ended under four bets of its last step.
		{Rate: 300, Sent: 40, Accepted: 36, Interrupted: 4, RateShare: 40.0 / 18000},
	}
	for i := range want {
		if got := steps[i]; !reflect.DeepEqual(got, want[i]) {
			t.Errorf("step %d = %+v, want %+v", i, got, want[i])
		}
	}
}

// A run of one step gives the bets in flight k6's grace when it ends: one
// still unanswered then hung, and fails the run, while the money still
// counts it as one that may have been placed.
func TestSummary_cutOffInOneStep(t *testing.T) {
	var s k6Summary
	data := `{"metrics": {
		"bets_sent{step:0}": {"values": {"count": 6000}},
		"bet_answers{step:0,answer:accepted}": {"values": {"count": 5998}}
	}, "setup_data": {"setupEnd": 1}}`
	if err := json.Unmarshal([]byte(data), &s); err != nil {
		t.Fatal(err)
	}
	got := s.steps([]int{100}, time.Minute)[0]
	if got.Errors != 2 || got.Interrupted != 2 || got.Failures[answerCutOff] != 2 {
		t.Errorf("step = %+v, want 2 bets cut off, failed and interrupted", got)
	}
}

// The Job runs k6 under the label the NetworkPolicies let reach web-proxy,
// with the resources of the table, as an unprivileged user that reads its
// script, and is never run again.
func TestK6Job_manifest(t *testing.T) {
	job := k6Job{
		name: "kind-load-x", namespace: "pocketbook", script: "export default function () {}",
		env:       map[string]string{"STEPS": "2", "PLAYERS": "10"},
		resources: resources{Requests: map[string]string{"cpu": "1"}, Limits: map[string]string{"cpu": "2", "memory": "512Mi"}},
		deadline:  20 * time.Minute,
	}
	data, err := job.manifest()
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Items []struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
			Data map[string]string `json:"data"`
			Spec struct {
				BackoffLimit          *int `json:"backoffLimit"`
				ActiveDeadlineSeconds int  `json:"activeDeadlineSeconds"`
				Template              struct {
					Metadata struct {
						Labels map[string]string `json:"labels"`
					} `json:"metadata"`
					Spec struct {
						AutomountServiceAccountToken *bool `json:"automountServiceAccountToken"`
						SecurityContext              struct {
							RunAsNonRoot bool `json:"runAsNonRoot"`
						} `json:"securityContext"`
						Containers []struct {
							Image     string              `json:"image"`
							Env       []map[string]string `json:"env"`
							Resources resources           `json:"resources"`
						} `json:"containers"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := json.Unmarshal(data, &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 2 || list.Items[0].Kind != "ConfigMap" || list.Items[1].Kind != "Job" {
		t.Fatalf("the manifest holds %+v, want a ConfigMap and a Job", list.Items)
	}
	if list.Items[0].Data["bets.js"] != job.script {
		t.Error("the ConfigMap does not hold the script as bets.js")
	}
	spec := list.Items[1].Spec
	pod := spec.Template.Spec
	switch {
	case spec.Template.Metadata.Labels["app.kubernetes.io/name"] != k6Container:
		t.Errorf("the pod's labels are %v, want app.kubernetes.io/name=k6", spec.Template.Metadata.Labels)
	case spec.BackoffLimit == nil || *spec.BackoffLimit != 0:
		t.Error("the Job may run k6 again, want backoffLimit 0")
	case spec.ActiveDeadlineSeconds != 1200:
		t.Errorf("activeDeadlineSeconds = %d, want 1200", spec.ActiveDeadlineSeconds)
	case pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken || !pod.SecurityContext.RunAsNonRoot:
		t.Error("the pod mounts a token or may run as root")
	case len(pod.Containers) != 1 || pod.Containers[0].Image != k6Image:
		t.Errorf("containers = %+v, want one of %s", pod.Containers, k6Image)
	case pod.Containers[0].Resources.Limits["memory"] != "512Mi" || pod.Containers[0].Resources.Requests["cpu"] != "1":
		t.Errorf("resources = %+v, want the row of the table", pod.Containers[0].Resources)
	case len(pod.Containers[0].Env) != 2 || pod.Containers[0].Env[0]["name"] != "PLAYERS":
		t.Errorf("env = %v, want both variables by name", pod.Containers[0].Env)
	}
}

func TestJobEnv(t *testing.T) {
	p := Profile{StartRate: 100, RateStep: 50, MaxRate: 200, StepDuration: durationOf(time.Minute), Players: 20, MaxVUs: 40, SiteRate: 5, SiteWarmup: durationOf(2 * time.Minute)}
	env := jobEnv(p, "run-1", "secret", true)
	want := map[string]string{
		"START_RATE": "100", "RATE_STEP": "50", "STEPS": "3", "STEP_SECONDS": "60", "PLAYERS": "20", "MAX_VUS": "40",
		"SITE_RATE": "5", "SITE_WARMUP_SECONDS": "120", "SIGNIN_SECONDS": "30", "ABORT_ON_ERROR": "true", "RUN": "run-1", "PLAYER_PASSWORD": "secret",
		"BRAND_ID": brandID, "BRAND_HOST": brandHost, "PROXY_URL": proxyURL, "CURRENCY": currency,
	}
	for name, value := range want {
		if env[name] != value {
			t.Errorf("%s = %q, want %q", name, env[name], value)
		}
	}
	steady := jobEnv(Profile{BetRate: 80, Duration: durationOf(30 * time.Minute), Players: 10, MaxVUs: 20}, "run-2", "secret", false)
	if steady["STEPS"] != "1" || steady["RATE_STEP"] != "0" || steady["STEP_SECONDS"] != "1800" || steady["START_RATE"] != "80" {
		t.Errorf("steady runs %v, want one step of 80 bets a second for 1800 s", steady)
	}
}

func TestSummary_pages(t *testing.T) {
	var with, without k6Summary
	data := `{"metrics": {"page_duration": {"values": {"p(99)": 35}}, "page_errors": {"values": {"count": 2}}}}`
	if err := json.Unmarshal([]byte(data), &with); err != nil {
		t.Fatal(err)
	}
	if got := with.pages(); got == nil || got.P99Ms != 35 || got.Failed != 2 {
		t.Errorf("pages = %+v, want p99 35 ms and 2 failed", got)
	}
	if got := without.pages(); got != nil {
		t.Errorf("pages of a run without them = %+v, want none", got)
	}
}
