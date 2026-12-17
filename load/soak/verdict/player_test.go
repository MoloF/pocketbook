package verdict

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// The budgets of player-service and of the canary are judged when they
// came: a hit of the canary fails the run, a lost event too.
func TestJudge_playerAndCanary(t *testing.T) {
	b := measuretest.SoakOfFiveMinutes().Budgets
	o := measure.Outcome{Player: measuretest.HealthyPlayer(), Canary: measuretest.HealthyCanary()}
	judged := 0
	for _, c := range Judge(b, o) {
		// Sign-in and renewal repeats count k6's users too, so their checks
		// are named after their budgets alone.
		if strings.HasPrefix(c.Name, "player ") || strings.HasPrefix(c.Name, "PII ") || strings.HasSuffix(c.Name, " retries") {
			judged++
			if !c.Pass {
				t.Errorf("a healthy run fails %s: %+v", c.Name, c)
			}
		}
	}
	// player-service and the canary have 16 budgets, which profile's tests
	// count.
	if judged != 16 {
		t.Errorf("%d checks of player-service and the canary, want one for each of its 16 budgets", judged)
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
			for _, c := range Judge(b, o) {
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
	for _, c := range Judge(b, o) {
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

// The heap in use of the Go runtime has a budget of its own on both systems,
// read from the samples of player-service. A footprint that stands at 20 MiB
// and a heap that grows 2 MiB a minute give a heap slope of 2: a heap budget
// of 1 fails the run on the heap alone, under a memory budget of 5 that the
// heap would pass.
func TestJudge_playerHeapSlope(t *testing.T) {
	defer func(was bool) { measure.FootprintMeasured = was }(measure.FootprintMeasured)
	measure.FootprintMeasured = true
	run := 5 * time.Minute
	var samples []measure.ChainSample
	for at := time.Duration(0); at <= run; at += 5 * time.Second {
		samples = append(samples, measure.ChainSample{At: at, Player: &measure.PlayerScraped{
			RSSBytes: 40 * measure.MiB, FootprintBytes: 20 * measure.MiB,
			HeapInuseBytes: (8 + 2*at.Minutes()) * measure.MiB, Goroutines: 50,
		}})
	}
	var player measure.PlayerOutcome
	if err := player.FromSamples(samples, run); err != nil {
		t.Fatal(err)
	}
	if !measuretest.Near(player.HeapSlopeMiBPerMin, 2) || !measuretest.Near(player.MemorySlopeMiBPerMin, 0) || player.HeapPeakMiB != 18 {
		t.Fatalf("player-service: heap slope %v and peak %v, memory slope %v; want 2, 18 and 0",
			player.HeapSlopeMiBPerMin, player.HeapPeakMiB, player.MemorySlopeMiBPerMin)
	}

	checks := Judge(profile.Budgets{PlayerMemorySlopeMiBPerMin: measuretest.Value(5), PlayerHeapSlopeMiBPerMin: measuretest.Value(1)}, measure.Outcome{Player: &player})
	if got := failed(checks); got != "player heap slope" {
		t.Fatalf("the checks %+v exceeded %q, want the heap slope of player-service alone", checks, got)
	}
}
