package main

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

// healthyPlayer is what player-service and the players of a healthy soak
// come to.
func healthyPlayer() *playerOutcome {
	return &playerOutcome{
		playerMeasured: playerMeasured{
			Registered: playerCount + eraserCount, Erased: eraserCount, LimitsSet: 300, LimitChanges: 180, Reads: 300,
			LatencyMs:      latency{P50: 4, P95: 9, P99: 20, Worst: 40},
			EventsExpected: playerCount + eraserCount + 180 + eraserCount,
		},
		MemorySlopeMiBPerMin: 0.1, MemoryPeakMiB: 30, GoroutinesSlopePerMin: 0, GoroutinesPeak: 40,
		OutboxAgeWorstS: 0.2, PoolPeakShare: 0.4, PoolAcquireWaitS: 0,
	}
}

// healthyCanary is what the canary of a healthy run finds: nothing, in
// every source.
func healthyCanary() *canaryOutcome {
	return &canaryOutcome{
		Forms: len(canaryForms(testToken)),
		Sources: []canarySource{
			{Name: "soak-wallet.log", Bytes: 1 << 20, Items: 5000},
			{Name: "spans", Bytes: 50 << 20, Items: 2000},
			{Name: "kafka", Bytes: 10 << 20, Items: 90000},
			{Name: "table player.players", Bytes: 40000, Items: 105},
		},
		SpanBytesWritten: 5 << 20,
	}
}

// A limit is an amount: written another way it is the same limit, and an
// empty one is none.
func TestSameLimit(t *testing.T) {
	tests := []struct {
		a, b string
		same bool
	}{
		{"150", "150", true},
		{"150", "150.000000000000000000", true},
		{"150.5", "150.50", true},
		{"", "", true},
		{"150", "", false},
		{"", "0", false},
		{"150", "151", false},
		{"not an amount", "not an amount", false},
	}
	for _, tt := range tests {
		if got := sameLimit(tt.a, tt.b); got != tt.same {
			t.Errorf("sameLimit(%q, %q) = %v, want %v", tt.a, tt.b, got, tt.same)
		}
	}
}

// T-0015: every version the calls of the run caused has to reach
// player.events, and the last version of an erased player has to say
// deleted.
func TestPlayerEventsLost(t *testing.T) {
	a, b := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	expected := map[string]meState{
		a: {version: 3},
		b: {version: 2, erased: true},
	}
	tests := []struct {
		name     string
		versions map[string]map[int64]bool
		lost     int
		first    string
	}{
		{"every version", map[string]map[int64]bool{a: {1: false, 2: false, 3: false}, b: {1: false, 2: true}}, 0, ""},
		{"a version missing", map[string]map[int64]bool{a: {1: false, 3: false}, b: {1: false, 2: true}}, 1, "the version 2 of the player " + a},
		{"an erasure that does not say deleted", map[string]map[int64]bool{a: {1: false, 2: false, 3: false}, b: {1: false, 2: false}}, 1, "does not say deleted"},
		{"a player never seen", map[string]map[int64]bool{a: {1: false, 2: false, 3: false}}, 2, "the version 1 of the player " + b},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := &playerWatch{versions: tt.versions}
			expectedEvents, lost, first := w.lost(expected)
			if expectedEvents != 5 || lost != tt.lost || !strings.Contains(first, tt.first) {
				t.Errorf("lost = %d of %d, %q; want %d of 5, %q", lost, expectedEvents, first, tt.lost, tt.first)
			}
		})
	}
}

// T-0015: the projection of wallet-service holds every player of the run at
// the version the harness caused, deleted when it was erased, with its
// limit.
func TestProjectionMismatches(t *testing.T) {
	a := uuid.Must(uuid.NewV7()).String()
	expected := map[string]meState{a: {version: 3, limit: "150"}}
	tests := []struct {
		name  string
		found map[string]projectionRow
		count int
		first string
	}{
		{"as expected", map[string]projectionRow{a: {version: 3, limit: "150.000000000000000000"}}, 0, ""},
		{"missing", map[string]projectionRow{}, 1, "is not in the projection"},
		{"behind", map[string]projectionRow{a: {version: 2, limit: "150"}}, 1, "the version 2"},
		{"deleted", map[string]projectionRow{a: {version: 3, deleted: true, limit: "150"}}, 1, "is deleted true"},
		{"another limit", map[string]projectionRow{a: {version: 3}}, 1, "another daily limit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			count, first := projectionMismatches(expected, tt.found)
			if count != tt.count || !strings.Contains(first, tt.first) {
				t.Errorf("mismatches = %d, %q; want %d, %q", count, first, tt.count, tt.first)
			}
		})
	}
}

// The personal values of every player hold the marker of the run, and those
// of two players differ.
func TestPersonalValuesHoldTheMarker(t *testing.T) {
	for i := range 3 {
		for _, value := range []string{personalName(testToken, i), personalEmail(testToken, i, "run-x"), personalDocument(testToken, i)} {
			if !strings.Contains(value, testToken) {
				t.Errorf("%q does not hold the marker", value)
			}
		}
	}
	if personalEmail(testToken, 1, "run-x") == personalEmail(testToken, 2, "run-x") {
		t.Error("two players share an email")
	}
	if len(personalDocument(testToken, playerCount+eraserCount)) > 64 || len(personalEmail(testToken, playerCount+eraserCount, "run-20261212t070000")) > 254 {
		t.Error("a personal value is longer than player-service takes")
	}
}

// player-service is followed by its process, its outbox and its pool: every
// gauge must be in its /metrics.
func TestParsePlayerMetrics(t *testing.T) {
	body := `# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 3.145728e+07
# TYPE go_goroutines gauge
go_goroutines 41
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE go_memstats_heap_alloc_bytes gauge
go_memstats_heap_alloc_bytes 6.291456e+06
# TYPE outbox_oldest_age_seconds gauge
outbox_oldest_age_seconds 0.25
# TYPE db_pool_acquired_connections gauge
db_pool_acquired_connections{pool="player"} 2
# TYPE db_pool_max_connections gauge
db_pool_max_connections{pool="player"} 5
# TYPE db_pool_acquire_wait_seconds_total counter
db_pool_acquire_wait_seconds_total{pool="player"} 0.5
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="outbox-relay"} 1
`
	got, err := parsePlayerMetrics(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	want := playerScraped{RSSBytes: 31457280, Goroutines: 41, HeapInuseBytes: 8388608, HeapAllocBytes: 6291456, WatchdogStalls: 1, OutboxAge: 0.25, PoolAcquired: 2, PoolMax: 5, PoolWaitSeconds: 0.5}
	if got != want {
		t.Errorf("parsePlayerMetrics = %+v, want %+v", got, want)
	}
	if _, err := parsePlayerMetrics(strings.NewReader(strings.Replace(body, `pool="player"`, `pool="settlement"`, 1))); err == nil {
		t.Error("a /metrics without the pool of player-service was taken")
	}
}

// The budgets of player-service and of the canary are judged when they
// came: a hit of the canary fails the run, a lost event too.
func TestPlayerAndCanaryAreJudged(t *testing.T) {
	b := soakOfFiveMinutes().Budgets
	o := outcome{Player: healthyPlayer(), Canary: healthyCanary()}
	judged := 0
	for _, c := range judge(b, o) {
		// Sign-in and renewal repeats count k6's users too, so their checks
		// are named after their budgets alone.
		if strings.HasPrefix(c.Name, "player ") || strings.HasPrefix(c.Name, "PII ") || strings.HasSuffix(c.Name, " retries") {
			judged++
			if !c.Pass {
				t.Errorf("a healthy run fails %s: %+v", c.Name, c)
			}
		}
	}
	if judged != len(b.ofPlayer()) {
		t.Errorf("%d checks of player-service and the canary, want one for each of its %d budgets", judged, len(b.ofPlayer()))
	}
	// Three repeats of each are the floor of a run; a fourth of one fails
	// its budget and not the others. Sign-in and renewal repeats count the
	// harness's players and k6's users together.
	for _, tt := range []struct {
		name                       string
		signUps, erasures          int
		signIns, refreshes         int
		signInsOfK6, refreshesOfK6 int
		failing                    string
	}{
		{name: "three of each", signUps: 3, erasures: 3, signIns: 3, refreshes: 3},
		{name: "a fourth sign-up", signUps: 4, failing: "player signup retries"},
		{name: "a fourth erasure", erasures: 4, failing: "player erase retries"},
		{name: "a fourth sign-in", signIns: 4, failing: "signin retries"},
		{name: "a fourth renewal", refreshes: 4, failing: "refresh retries"},
		{name: "three of k6", signInsOfK6: 3, refreshesOfK6: 3},
		{name: "sign-ins by the harness and k6", signIns: 2, signInsOfK6: 2, failing: "signin retries"},
		{name: "renewals by the harness and k6", refreshes: 1, refreshesOfK6: 3, failing: "refresh retries"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o.Player.SignUpRetries, o.Player.EraseRetries = tt.signUps, tt.erasures
			o.Player.SigninRetries, o.Player.RefreshRetries = tt.signIns, tt.refreshes
			o.SigninRetries, o.RefreshRetries = tt.signInsOfK6, tt.refreshesOfK6
			for _, c := range judge(b, o) {
				if strings.HasSuffix(c.Name, " retries") && c.Pass == (c.Name == tt.failing) {
					t.Errorf("%s passes %v, want %q alone to fail", c.Name, c.Pass, tt.failing)
				}
			}
		})
	}
	o.Player.SignUpRetries, o.Player.EraseRetries, o.Player.SigninRetries, o.Player.RefreshRetries = 0, 0, 0, 0
	o.SigninRetries, o.RefreshRetries = 0, 0
	o.Canary.Hits = 1
	o.Player.EventsLost = 1
	o.Player.WatchdogStalls = 1
	failed := map[string]bool{}
	for _, c := range judge(b, o) {
		if !c.Pass {
			failed[c.Name] = true
		}
	}
	for _, name := range []string{"PII canary hits", "player events lost", "watchdog stalls"} {
		if !failed[name] {
			t.Errorf("%s did not fail: %v", name, failed)
		}
	}
}
