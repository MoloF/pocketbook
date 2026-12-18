package profile

import (
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// The demo of `make demo` ships with the other profiles: no load, no
// length, no budgets, a feed a person can follow.
func TestLoad_shippedDemo(t *testing.T) {
	p, err := Load(shippedBudgets, "demo")
	if err != nil {
		t.Fatal(err)
	}
	if !p.Demo || p.FeedRate == 0 {
		t.Errorf("demo = %t, feed_rate = %d: want a demo with a feed", p.Demo, p.FeedRate)
	}
	if live := p.DemoLive(); live < demoLiveMin || live > demoLiveMax {
		t.Errorf("a match is live %s, want %s to %s", live, demoLiveMin, demoLiveMax)
	}
}

func TestLoad_demo(t *testing.T) {
	const demo = `"demo": true, "feed_rate": 10, "event_lifetime": "16m"`
	for _, tt := range []struct {
		name, file, wantErr string
	}{
		{name: "the demo", file: `{"demo": {` + demo + `}}`},
		{name: "a load", file: `{"demo": {` + demo + `, "rate": 20}}`, wantErr: "a demo loads nothing"},
		{name: "bets", file: `{"demo": {` + demo + `, "bet_rate": 1}}`, wantErr: "a demo loads nothing"},
		{name: "pages of the site", file: `{"demo": {` + demo + `, "site_rate": 5}}`, wantErr: "a demo loads nothing"},
		{name: "a warm-up of the site", file: `{"demo": {` + demo + `, "site_warmup": "3m"}}`, wantErr: "a demo loads nothing"},
		{name: "the end-to-end tests", file: `{"demo": {` + demo + `, "e2e": true}}`, wantErr: "a demo loads nothing"},
		{name: "a length", file: `{"demo": {` + demo + `, "duration": "5m"}}`, wantErr: "runs until it is interrupted"},
		{name: "a budget", file: `{"demo": {` + demo + `, "budgets": {"errors": 0}}}`, wantErr: "budget errors is set"},
		{name: "no feed", file: `{"demo": {"demo": true, "event_lifetime": "16m"}}`, wantErr: "feed_rate is 0"},
		{name: "a flood of odds", file: `{"demo": {"demo": true, "feed_rate": 100, "event_lifetime": "16m"}}`, wantErr: "feed_rate is 100"},
		// Live three quarters of the lifetime: 4m30s, then 15m45s.
		{name: "a match too short to bet on", file: `{"demo": {"demo": true, "feed_rate": 10, "event_lifetime": "6m"}}`, wantErr: "live 4m30s"},
		{name: "a match too long to wait for", file: `{"demo": {"demo": true, "feed_rate": 10, "event_lifetime": "21m"}}`, wantErr: "live 15m45s"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(soaktest.WriteBudgets(t, tt.file), "demo")
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("loadProfile: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("loadProfile error = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}
