package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// k6Image is k6 of the version the Makefile installs, K6_VERSION, by
// digest: a tag can be moved to another image.
const k6Image = "grafana/k6:2.4.0@sha256:d41bb79cd8de5a7ad619b53570e3712633e8bff0937010a5c6c57a4747e7a276"

// k6Container is the name of the container of the Job, and the label its
// pod carries: the NetworkPolicies of the stand let a pod of that name
// reach web-proxy and nothing else.
const k6Container = "k6"

// k6User is the user of k6Image.
const k6User = 12345

// jobPrefix starts the name of every Job of a run, and of its pod: the
// stand's judgement leaves them out.
const jobPrefix = "kind-load-"

// The brand the players of a run sign up in, and how they reach it: Brand A
// of the stand (deploy/compose/wallet/brands.sql) at its host, through the
// Service of web-proxy.
const (
	brandID   = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	brandHost = "brand-a.localhost:8000"
	currency  = "EUR"
	proxyURL  = "http://web-proxy:8000"
)

// signInPhase is how long every VU has to sign its player in and read the
// catalog before the bets, after the warm-up of the site.
const signInPhase = 30 * time.Second

// summaryPrefix starts the line bets.js prints its summary on, and
// unansweredPrefix each line with the key of a bet that failed and may still
// be placed.
const (
	summaryPrefix    = "KIND_LOAD_SUMMARY "
	unansweredPrefix = "KIND_LOAD_UNANSWERED "
)

// The answers to a bet that are not failures: accepted, and refused for
// its market, which closed since the catalog was read.
const (
	answerAccepted = "accepted"
	answerRefused  = "MARKET_SUSPENDED"
)

// answerCutOff is the failure of a bet a run of one step ended under.
const answerCutOff = "bet_cut_off"

// resources are the requests and limits of the container of k6, its row of
// infra/stand.yaml.
type resources struct {
	Requests map[string]string `yaml:"requests" json:"requests"`
	Limits   map[string]string `yaml:"limits" json:"limits"`
}

// k6Job is one run of bets.js as a Job, with its script in a ConfigMap of
// the same name.
type k6Job struct {
	name      string
	namespace string
	script    string
	env       map[string]string
	resources resources
	// deadline is the longest the Job may run: setup, warm-up and load.
	deadline time.Duration
}

// jobEnv is the environment bets.js runs a profile with.
func jobEnv(p Profile, run, password string, abortOnError bool) map[string]string {
	steps := p.steps()
	rateStep := 0
	if len(steps) > 1 {
		rateStep = steps[1] - steps[0]
	}
	return map[string]string{
		"PROXY_URL":           proxyURL,
		"BRAND_HOST":          brandHost,
		"BRAND_ID":            brandID,
		"CURRENCY":            currency,
		"RUN":                 run,
		"PLAYER_PASSWORD":     password,
		"PLAYERS":             strconv.Itoa(p.Players),
		"START_RATE":          strconv.Itoa(steps[0]),
		"RATE_STEP":           strconv.Itoa(rateStep),
		"STEPS":               strconv.Itoa(len(steps)),
		"STEP_SECONDS":        strconv.Itoa(int(p.stepDuration().Seconds())),
		"MAX_VUS":             strconv.Itoa(p.MaxVUs),
		"SITE_RATE":           strconv.Itoa(p.SiteRate),
		"SITE_WARMUP_SECONDS": strconv.Itoa(int(time.Duration(p.SiteWarmup).Seconds())),
		"SIGNIN_SECONDS":      strconv.Itoa(int(signInPhase.Seconds())),
		"ABORT_ON_ERROR":      strconv.FormatBool(abortOnError),
		"SCENARIO":            strconv.FormatBool(p.Name == profileScenario),
		"SOCKETS":             strconv.Itoa(socketsOf(p)),
	}
}

// scenarioSockets are the WebSocket clients of realtime-service the
// background of a failure scenario holds: a client sees the closes and
// the refused handshakes of a fault, which the bets do not show.
const scenarioSockets = 10

func socketsOf(p Profile) int {
	if p.Name == profileScenario {
		return scenarioSockets
	}
	return 0
}

// manifest is the ConfigMap and the Job as one List, for kubectl apply.
func (j k6Job) manifest() ([]byte, error) {
	labels := map[string]string{"app.kubernetes.io/name": k6Container}
	env := make([]map[string]string, 0, len(j.env))
	for _, name := range slices.Sorted(maps.Keys(j.env)) {
		env = append(env, map[string]string{"name": name, "value": j.env[name]})
	}
	configMap := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": j.name, "namespace": j.namespace, "labels": labels},
		"data":       map[string]string{"bets.js": j.script},
	}
	container := map[string]any{
		"name":  k6Container,
		"image": k6Image,
		// No progress bar; the summary is the one line handleSummary prints,
		// and the lines of the script are written as they are.
		"args":      []string{"run", "--quiet", "--no-color", "--log-format=raw", "/scripts/bets.js"},
		"env":       env,
		"resources": j.resources,
		"securityContext": map[string]any{
			"allowPrivilegeEscalation": false,
			"readOnlyRootFilesystem":   true,
			"capabilities":             map[string]any{"drop": []string{"ALL"}},
		},
		"volumeMounts": []map[string]any{
			{"name": "scripts", "mountPath": "/scripts", "readOnly": true},
			{"name": "tmp", "mountPath": "/tmp"},
		},
	}
	job := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": j.name, "namespace": j.namespace, "labels": labels},
		"spec": map[string]any{
			// A run that fails is read and judged, never run again.
			"backoffLimit":          0,
			"activeDeadlineSeconds": int(j.deadline.Seconds()),
			// The program takes the Job away when it has read it; this takes
			// it away when the program could not.
			"ttlSecondsAfterFinished": int(time.Hour.Seconds()),
			"template": map[string]any{
				"metadata": map[string]any{"labels": labels},
				"spec": map[string]any{
					"restartPolicy":                "Never",
					"automountServiceAccountToken": false,
					"securityContext": map[string]any{
						"runAsNonRoot":   true,
						"runAsUser":      k6User,
						"runAsGroup":     k6User,
						"seccompProfile": map[string]any{"type": "RuntimeDefault"},
					},
					"containers": []any{container},
					"volumes": []map[string]any{
						{"name": "scripts", "configMap": map[string]any{"name": j.name}},
						{"name": "tmp", "emptyDir": map[string]any{}},
					},
				},
			},
		},
	}
	return json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{configMap, job}})
}

// k6Summary is the part of the summary of k6 a run reads.
type k6Summary struct {
	Metrics map[string]struct {
		Values map[string]float64 `json:"values"`
	} `json:"metrics"`
	SetupData struct {
		// SetupEnd is when setup returned, in milliseconds since the epoch:
		// the warm-up of the site starts then, and the bets after it.
		SetupEnd int64 `json:"setupEnd"`
	} `json:"setup_data"`
	// Unanswered are the keys of the bets that failed with no refusal: each
	// may be placed all the same.
	Unanswered []string `json:"-"`
	// Client is what the background of a failure scenario saw, bet by bet.
	Client clientLog `json:"-"`
	// LogBytes is the size of the log read.
	LogBytes int `json:"-"`
}

// readSummary finds the summary, and the keys of the bets with no answer,
// in the log of the Job.
func readSummary(log string) (k6Summary, error) {
	var (
		s          k6Summary
		found      bool
		unanswered []string
		client     clientLog
	)
	scanner := bufio.NewScanner(strings.NewReader(log))
	scanner.Buffer(make([]byte, 0, 1<<20), 64<<20)
	for scanner.Scan() {
		if isClient, err := client.add(scanner.Text()); isClient {
			if err != nil {
				return k6Summary{}, err
			}
			continue
		}
		if key, isKey := strings.CutPrefix(scanner.Text(), unansweredPrefix); isKey {
			unanswered = append(unanswered, strings.TrimSpace(key))
			continue
		}
		line, isSummary := strings.CutPrefix(scanner.Text(), summaryPrefix)
		if !isSummary {
			continue
		}
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			return k6Summary{}, fmt.Errorf("the summary of k6: %w", err)
		}
		found = true
	}
	switch err := scanner.Err(); {
	case err != nil:
		return k6Summary{}, err
	case !found:
		return k6Summary{}, errors.New("the log of k6 has no summary: it stopped before its end")
	case s.SetupData.SetupEnd == 0:
		return k6Summary{}, errors.New("the summary of k6 has no end of its setup: setup did not finish")
	}
	s.Unanswered, s.Client, s.LogBytes = unanswered, client, len(log)
	return s, nil
}

// pageStats is what the pages of the site beside the bets got.
type pageStats struct {
	P99Ms  float64 `json:"p99_ms"`
	Failed float64 `json:"failed"`
}

// pages is what the summary has of the pages, nil when the run asked for
// none.
func (s k6Summary) pages() *pageStats {
	duration, found := s.Metrics["page_duration"]
	if !found {
		return nil
	}
	return &pageStats{P99Ms: duration.Values["p(99)"], Failed: s.Metrics["page_errors"].Values["count"]}
}

// steps turns the summary into the steps of the bets, each with its target
// rate and length. Every answer but an acceptance and a refusal for a
// closed market is a failure.
func (s k6Summary) steps(rates []int, d time.Duration) []step {
	steps := make([]step, len(rates))
	for i, rate := range rates {
		of := func(metric, value string) float64 {
			return s.Metrics[fmt.Sprintf("%s{step:%d}", metric, i)].Values[value]
		}
		steps[i] = step{
			Rate:  rate,
			Sent:  of("bets_sent", "count"),
			P50Ms: of("bet_duration", "p(50)"),
			P95Ms: of("bet_duration", "p(95)"),
			P99Ms: of("bet_duration", "p(99)"),
			MaxMs: of("bet_duration", "max"),
		}
		steps[i].RateShare = steps[i].Sent / (float64(rate) * d.Seconds())
	}
	for name, metric := range s.Metrics {
		rest, isAnswer := strings.CutPrefix(name, "bet_answers{step:")
		if !isAnswer || metric.Values["count"] == 0 {
			continue
		}
		index, answer, cut := strings.Cut(strings.TrimSuffix(rest, "}"), ",answer:")
		i, err := strconv.Atoi(index)
		if !cut || err != nil || i < 0 || i >= len(steps) {
			continue
		}
		count := metric.Values["count"]
		switch answer {
		case answerAccepted:
			steps[i].Accepted = count
		case answerRefused:
			steps[i].Refused = count
		default:
			steps[i].Errors += count
			if steps[i].Failures == nil {
				steps[i].Failures = map[string]float64{}
			}
			steps[i].Failures[answer] = count
		}
	}
	for i, s := range steps {
		steps[i].Interrupted = max(0, s.Sent-s.Accepted-s.Refused-s.Errors)
	}
	if len(steps) == 1 {
		steps[0] = cutOff(steps[0])
	}
	return steps
}

// cutOff counts the bets the run of one step ended under among its
// failures. Such a run stops at its end and gives the bets in flight k6's
// 30 s of grace, half the time a request of k6 waits: a bet still
// unanswered then hung. It stays among the interrupted for the money, since
// it may have been placed.
func cutOff(s step) step {
	if s.Interrupted == 0 {
		return s
	}
	if s.Failures == nil {
		s.Failures = map[string]float64{}
	}
	s.Failures[answerCutOff] = s.Interrupted
	s.Errors += s.Interrupted
	return s
}
