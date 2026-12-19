package report

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

// markdownCase is one run and what its report has to say about it.
type markdownCase struct {
	name   string
	report Report
	// want are lines of the report; wantAbsent must not be in it.
	want       []string
	wantAbsent []string
	// wantRows is the number of rows in the table of the service over
	// time, wantChainRows in the table of the chain over time and
	// wantSiteRows in the table of the site over time.
	wantRows      int
	wantChainRows int
	wantSiteRows  int
}

// The Markdown file is the report a person reads and the pull request quotes.
func TestMarkdown(t *testing.T) {
	for _, tt := range markdownCases(t) {
		t.Run(tt.name, func(t *testing.T) {
			markdown := tt.report.Markdown()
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
			if rows := tableRows(t, markdown, "## Service over time"); rows != tt.wantRows {
				t.Errorf("the table of the service over time has %d rows, want %d", rows, tt.wantRows)
			}
			if rows := tableRows(t, markdown, "## Chain over time"); rows != tt.wantChainRows {
				t.Errorf("the table of the chain over time has %d rows, want %d", rows, tt.wantChainRows)
			}
			if rows := tableRows(t, markdown, "## Site over time"); rows != tt.wantSiteRows {
				t.Errorf("the table of the site over time has %d rows, want %d", rows, tt.wantSiteRows)
			}
		})
	}
}

// tableRows is the number of rows of the table under the heading, and zero
// when the report has no such heading.
func tableRows(t *testing.T, markdown, heading string) int {
	t.Helper()
	_, under, found := strings.Cut(markdown, heading+"\n\n")
	if !found {
		return 0
	}
	table, _, _ := strings.Cut(under, "\n#")
	// The header and the line under it, then a row a sample.
	return strings.Count(strings.TrimRight(table, "\n"), "\n") - 1
}

// markdownCases are the runs whose reports are read: a healthy soak and the
// ways a run goes wrong or leaves a section out.
func markdownCases(t *testing.T) []markdownCase {
	t.Helper()
	passing := soakReport(t)

	exceeded := soakReport(t)
	exceeded.Outcome.Hangs, exceeded.Outcome.Errors = 2, 2
	exceeded.Checks = verdict.Judge(measuretest.SoakOfFiveMinutes().Budgets, *exceeded.Outcome)
	exceeded.Passed = verdict.AllPass(exceeded.Checks)

	// The bets went wrong: a call failed, a key got two answers, an event
	// never came.
	broken := soakReport(t)
	broken.Outcome.Bets.Errors, broken.Outcome.Bets.FirstError = 1, "PlaceBet: rpc error: code = Internal"
	broken.Outcome.Bets.IdempotencyViolations, broken.Outcome.Bets.FirstViolation = 1, "the key k got two answers"
	broken.Outcome.Bets.EventsLost, broken.Outcome.Bets.FirstEventProblem = 1, "no BetAccepted of the bet b"
	broken.Failures = []string{"no bet was answered PLACE_BET_REJECTION_CODE_ODDS_CHANGED: the scenario did not reach that rule"}
	broken.Checks = verdict.Judge(measuretest.SoakOfFiveMinutes().Budgets, *broken.Outcome)
	broken.Passed = false

	// A profile that places no bets and has no feed.
	requestsOnly := soakReport(t)
	requestsOnly.BetRate, requestsOnly.Outcome.Bets = 0, nil
	requestsOnly.FeedRate, requestsOnly.Outcome.Chain, requestsOnly.ChainSamples = 0, nil, nil
	requestsOnly.SiteWarmup, requestsOnly.SiteAgeAtLoadStart, requestsOnly.Outcome.Site = 0, 0, nil
	requestsOnly.Checks = verdict.Judge(measuretest.SoakOfFiveMinutes().Budgets, *requestsOnly.Outcome)

	// BFF's Redis pool was full and kept requests waiting for 1.5 s.
	waited := soakReport(t)
	waited.Outcome.PoolInUsePeakShare[measure.BFFRedisPool], waited.Outcome.BFF.RedisPoolPeakShare = 1, 1
	waited.Outcome.BFF.RedisPoolWaits, waited.Outcome.BFF.RedisPoolWaitS = 40, 1.5
	waited.Checks = verdict.Judge(measuretest.SoakOfFiveMinutes().Budgets, *waited.Outcome)
	waited.Passed = verdict.AllPass(waited.Checks)

	// A profile that does not judge the waits in PgBouncer.
	withoutPgBouncer := soakReport(t)
	withoutPgBouncer.Outcome.PgBouncer, withoutPgBouncer.PgBouncerSamples = nil, nil
	withoutPgBouncer.Checks = verdict.Judge(measuretest.SoakOfFiveMinutes().Budgets, *withoutPgBouncer.Outcome)

	// Keycloak fell behind for a moment: the sign-ins and the renewals were
	// repeated, by the harness and by k6, and its container could not be
	// read.
	repeated := soakReport(t)
	repeated.Outcome.Player.SigninRetries, repeated.Outcome.Player.RefreshRetries = 2, 1
	repeated.Outcome.SigninRetries, repeated.Outcome.RefreshRetries = 2, 0
	repeated.Outcome.Keycloak = &measure.KeycloakOutcome{StatsFailures: 1, FirstFailure: "the container keycloak is not running"}
	repeated.Outcome.BFF.KeycloakWaits, repeated.Outcome.BFF.KeycloakWaitP99Ms, repeated.Outcome.BFF.KeycloakWaitWorstMs = 1200, 750, 1000
	repeated.Outcome.BFF.OpenOverloaded = 118
	repeated.Checks = verdict.Judge(measuretest.SoakOfFiveMinutes().Budgets, *repeated.Outcome)
	repeated.Passed = verdict.AllPass(repeated.Checks)

	// The broker did not answer when the chain started: the growth of its
	// log is unknown, and a note says why.
	kafkaUnread := soakReport(t)
	kafkaUnread.Outcome.Chain.KafkaLog = nil
	kafkaUnread.Notes = []string{"The Kafka log was not read at the start of the chain, so the report has no growth for it: connection refused"}

	// A profile that does not warm the site up: the load starts once it
	// answers.
	coldSite := soakReport(t)
	coldSite.SiteWarmup, coldSite.SiteAgeAtLoadStart = 0, profile.Duration(12500*time.Millisecond)

	// A run with nothing measured: the service crashed under load.
	crashed := soakReport(t)
	crashed.Passed, crashed.Outcome, crashed.Checks = false, nil, nil
	crashed.Failures = []string{"the service exited during the run: exit status 2"}
	crashed.Samples, crashed.ChainSamples = crashed.Samples[:7], crashed.ChainSamples[:7]

	return []markdownCase{
		{
			name:   "a soak within its budgets",
			report: passing,
			want: []string{
				"# Load report: soak, PASS",
				"- Load: GET /catalog/events of BFF at 100 requests/s for 5m0s",
				"- Bets: 50 POST /bets/s through BFF against the line of line-service, 100 players of Keycloak in USD, EUR, USDT, registered in player-service through BFF",
				"- Chain: feed-simulator at 100 updates of odds/s with the seed 4242, line-service, wallet-service",
				"- Site: 3m12.5s old when the load started, warmed up by k6 on its pages for 3m0s",
				"| Requests | 30000, 100 per second, 100% of the target rate |",
				"| Selections the deltas carried; of no state the harness read; of a state written before the load, not timed | 300000; 0; 110000 |",
				"| Delta latency from the load's start p50 / p95 / p99 / worst, ms | 3 / 8 / 15 / 80 |",
				"| Pool requests of wallet-service in use, highest in a sample | 10% |",
				"| Pool worker of wallet-service in use, highest in a sample, no budget | 25% |",
				"| Pool bff redis of BFF in use, highest in a sample, no budget | 25% |",
				"| Requests that waited for a Redis pool turn over the run, time waited | 0, 0 s |",
				"| BFF Redis pool wait, s | 0 | <= 1 | ok |",
				"## Bets",
				"| Bets | 15000, 50 per second, 100% of the target rate |",
				"| Answered accepted | 9000 |",
				"| Answered PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED | 3000 |",
				"| Keys sent again | 1500 |",
				"| Calls answered ABORTED while another call of their key ran | 20 |",
				"| PlaceBet latency p50 / p95 / p99 / worst, ms | 4 / 9 / 15 / 60 |",
				"| BetAccepted latency p50 / p95 / p99 / worst, ms | 40 / 90 / 120 / 300 |",
				"## PgBouncer",
				"| wallet_load/wallet | 12.25 | 3 | 9000 | 45 | 0.005 |",
				"| bet p99, ms | 15 | <= 100 | ok |",
				"| PgBouncer wait per transaction wallet_load/wallet, ms | 0.005 | <= 5 | ok |",
				"## Chain",
				"| Seed of the feed | 4242 |",
				"| Updates of odds read from feed.odds | 30100, 30000 inside the load, 100% of the target rate |",
				"| States of the line read from line.odds | 27000, and 600 tombstones |",
				"| Feed to line latency p50 / p95 / p99 / worst, ms | 8 / 20 / 35 / 120 |",
				"| Updates lost | 0, 0 excused by the close of their market, 0 still on their way |",
				"| Selections of the line of line-service, highest in a sample | 500 |",
				"| Selections of the line of wallet-service, highest in a sample | 500 |",
				"| Time line-service took to open | 1.5 s |",
				"| Time wallet-service took to open | 0.8 s |",
				"| Mismatches of the catalog in Redis | 0, 0 matches still settling |",
				"| Kafka log on the stand: at the start, at the end, growth; the topics that grew most | 2 MiB, 50.5 MiB, 48.5 MiB; feed.odds 20 MiB, line.odds 12.5 MiB, bet.events 6 MiB |",
				"| RSS of line-service | slope less the Go runtime's reserve 0.2 MiB/min, raw slope 0.2 MiB/min with no budget, peak 41 MiB |",
				"| RSS of feed-simulator | slope less the Go runtime's reserve 0 MiB/min, raw slope 0 MiB/min with no budget, peak 20 MiB |",
				"| line updates lost, updates | 0 | <= 0 | ok |",
				"| catalog mismatches, mismatches | 0 | <= 0 | ok |",
				"| restore line-service, s | 1.5 | <= 10 | ok |",
				"| line selections peak wallet-service, selections | 500 | <= 800 | ok |",
				"| feed rate, % of target | 100 | >= 95 | ok |",
				"| Repeats after a 503: POST /signup, DELETE /me, POST /signin, POST /token/refresh | 0, 0, 0, 0 |",
				"| k6 users' repeats after a 503: POST /signin, POST /token/refresh | 0, 0 |",
				"| signin retries, repeats | 0 | <= 3 | ok |",
				"| refresh retries, repeats | 0 | <= 3 | ok |",
				"## Keycloak, not judged",
				"| Container readings; failed: docker stats, metrics | 60; 0, 0 |",
				"| CPU, % of one CPU: p50 / p95 / peak; the peak's second into the load | 40 / 120 / 210.5; 245 |",
				"| Container memory: first, last, peak, MiB | 900, 950.25, 960 |",
				"| JVM collector pauses over the load: count, s in all, longest s | 30, 0.42, 0.031 |",
				"| BFF's Keycloak calls over the load; connection wait p99 / worst, ms, at most | 0; 0 / 0 |",
				"| Token-free requests BFF refused at once over the load, BFF_OPEN_MAX_IN_FLIGHT full | 0 |",
				"| Heap of V8 allocated, in use or not, no budget | slope 0.02 MiB/min, peak 48 MiB |",
				"| New space of V8, its young generation, highest in a sample, no budget | 16 MiB |",
				"| Memory judged outside the heap of V8, less the pages of the heap touched, no budget | slope 0.08 MiB/min, peak 74 MiB |",
				"| Time, s | Footprint, MiB | RSS, MiB | Heap allocated, MiB | Live heap, MiB | New space, MiB | External, MiB | Malloced, MiB |",
				"| 300 | 110 | 120 | 48 | 16 | 16 | 8 | 1 |",
			},
			wantAbsent:    []string{"EXCEEDED", "## Failures", "First error", "First violation", "First failed reading"},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:   "a soak whose bets went wrong",
			report: broken,
			want: []string{
				"# Load report: soak, FAIL",
				"## Failures",
				"- no bet was answered PLACE_BET_REJECTION_CODE_ODDS_CHANGED: the scenario did not reach that rule",
				"| First error | PlaceBet: rpc error: code = Internal |",
				"| First violation | the key k got two answers |",
				"| First problem of the events | no BetAccepted of the bet b |",
				"| bet errors, calls | 1 | <= 0 | EXCEEDED |",
				"| idempotency violations, keys | 1 | <= 0 | EXCEEDED |",
				"| events lost, events | 1 | <= 0 | EXCEEDED |",
			},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:   "a soak whose sign-ins and renewals were repeated",
			report: repeated,
			want: []string{
				"# Load report: soak, FAIL",
				"| Repeats after a 503: POST /signup, DELETE /me, POST /signin, POST /token/refresh | 0, 0, 2, 1 |",
				"| k6 users' repeats after a 503: POST /signin, POST /token/refresh | 2, 0 |",
				"| signin retries, repeats | 4 | <= 3 | EXCEEDED |",
				"| refresh retries, repeats | 1 | <= 3 | ok |",
				"| Container readings; failed: docker stats, metrics | 0; 1, 0 |",
				"| First failed reading | the container keycloak is not running |",
				"| BFF's Keycloak calls over the load; connection wait p99 / worst, ms, at most | 1200; 750 / 1000 |",
				"| Token-free requests BFF refused at once over the load, BFF_OPEN_MAX_IN_FLIGHT full | 118 |",
			},
			wantAbsent:    []string{"| CPU, % of one CPU", "JVM collector pauses"},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:   "a soak whose BFF Redis pool waited",
			report: waited,
			want: []string{
				"# Load report: soak, FAIL",
				"| Pool bff redis of BFF in use, highest in a sample, no budget | 100% |",
				"| Requests that waited for a Redis pool turn over the run, time waited | 40, 1.5 s |",
				"| BFF Redis pool wait, s | 1.5 | <= 1 | EXCEEDED |",
			},
			wantAbsent:    []string{"pool in use peak bff redis", "Pool of Redis in use"},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:       "a run without bets",
			report:     requestsOnly,
			want:       []string{"# Load report: soak, PASS"},
			wantAbsent: []string{"- Bets:", "## Bets", "bet p50", "- Chain:", "## Chain", "line updates lost", "- Site:", "## The site"},
			wantRows:   61,
		},
		{
			name:          "a run that does not judge the waits in PgBouncer",
			report:        withoutPgBouncer,
			want:          []string{"# Load report: soak, PASS"},
			wantAbsent:    []string{"PgBouncer"},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:          "a soak with hangs",
			report:        exceeded,
			want:          []string{"# Load report: soak, FAIL", "| hangs, requests | 2 | <= 0 | EXCEEDED |"},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:   "a soak whose Kafka log was not read",
			report: kafkaUnread,
			want: []string{
				"# Load report: soak, PASS",
				"## Notes, not judged",
				"- The Kafka log was not read at the start of the chain, so the report has no growth for it: connection refused",
			},
			wantAbsent:    []string{"| Kafka log on the stand"},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:          "a soak that does not warm the site up",
			report:        coldSite,
			want:          []string{"# Load report: soak, PASS", "- Site: 12.5s old when the load started, no warm-up"},
			wantAbsent:    []string{"warmed up"},
			wantRows:      61,
			wantChainRows: 61,
			wantSiteRows:  61,
		},
		{
			name:   "a run the service did not survive",
			report: crashed,
			want: []string{
				"# Load report: soak, FAIL",
				"## Failures",
				"- the service exited during the run: exit status 2",
			},
			wantAbsent:    []string{"## Measured", "## Budgets", "## Chain\n"},
			wantRows:      7,
			wantChainRows: 7,
			wantSiteRows:  7,
		},
	}
}

// A Go process's memory row shows the slope its budget judges, of the
// memory less the reserve of its runtime, beside the slope of the memory
// itself; the site's shows the one slope it has. On macOS the memory is the
// footprint and the RSS has a row of its own.
func TestMemoryRows(t *testing.T) {
	defer func(was bool) { measure.FootprintMeasured = was }(measure.FootprintMeasured)
	raw := 1.125
	goProcess := measure.MemoryOutcome{
		MemorySlopeMiBPerMin: 0.05, RawMemorySlopeMiBPerMin: &raw, MemoryPeakMiB: 24.75,
		RSSSlopeMiBPerMin: 1.5, RSSPeakMiB: 40, HeapSlopeMiBPerMin: 0.1, HeapPeakMiB: 12,
	}
	site := measure.MemoryOutcome{MemorySlopeMiBPerMin: 0.3, MemoryPeakMiB: 160, RSSSlopeMiBPerMin: 0.5, RSSPeakMiB: 180}
	tests := []struct {
		name      string
		footprint bool
		memory    measure.MemoryOutcome
		want      []string
	}{
		{
			name: "a Go process on Linux", memory: goProcess,
			want: []string{
				"| RSS of the process | slope less the Go runtime's reserve 0.05 MiB/min, raw slope 1.125 MiB/min with no budget, peak 24.75 MiB |",
				"| Heap of the process | slope 0.1 MiB/min, peak 12 MiB |",
			},
		},
		{
			name: "a Go process on macOS", footprint: true, memory: goProcess,
			want: []string{
				"| Physical footprint of the process | slope less the Go runtime's reserve 0.05 MiB/min, raw slope 1.125 MiB/min with no budget, peak 24.75 MiB |",
				"| RSS of the process, no budget on macOS | slope 1.5 MiB/min, peak 40 MiB |",
			},
		},
		{
			name: "the site on macOS", footprint: true, memory: site,
			want: []string{"| Physical footprint of the process | slope 0.3 MiB/min, peak 160 MiB |"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measure.FootprintMeasured = tt.footprint
			var b strings.Builder
			memoryRows(&b, "the process", "Heap of the process", tt.memory)
			for _, want := range tt.want {
				if !strings.Contains(b.String(), want+"\n") {
					t.Errorf("the rows have no line %q:\n%s", want, b.String())
				}
			}
		})
	}
}
