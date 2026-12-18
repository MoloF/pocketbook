package profile

import (
	"encoding/json"
	"errors"
	"time"
)

// SoakProfile is the laptop's soak, SoakCIProfile the CI soak. CI runners of
// the same size differ tenfold and more in chain latency, so soak-ci takes
// its latency budgets and BFF's Redis pool wait from CI runs while the
// laptop keeps the strict ones. CI runs it without the site, so it has no
// site budgets.
const (
	SoakProfile   = "soak"
	SoakCIProfile = "soak-ci"
)

// Profile is one way to run the scenario: how hard, for how long, and what
// the run must hold. The profiles are written in the budgets file next to
// the scenario.
type Profile struct {
	// Name is the key of the profile in the budgets file.
	Name string `json:"-"`
	// Rate is the number of GET /healthz requests started per second.
	Rate int `json:"rate"`
	// BetRate is the number of PlaceBet calls the harness starts per
	// second, over gRPC straight to the service, while the requests run.
	// Zero: the run places no bets, and the four rates below are zero too.
	BetRate int `json:"bet_rate,omitempty"`
	// ReadRate is the number of GetBalance and GetBet calls per second.
	ReadRate int `json:"read_rate,omitempty"`
	// FeedRate is the number of odds updates, OddsReceived, that
	// feed-simulator publishes per second to feed.odds; line-service turns
	// them into the line the bets are placed against.
	FeedRate int `json:"feed_rate,omitempty"`
	// PlayerRate is the number of player states per second: a daily limit
	// set with PUT /me/limits and a profile read with GET /me, through BFF
	// to player-service.
	PlayerRate int `json:"player_rate,omitempty"`
	// ResultCorrectionShare is the share of the markets whose result
	// feed-simulator corrects with a version 2 after the first one, which
	// settles their bets again (FEED_RESULT_CORRECTION_SHARE).
	ResultCorrectionShare float64 `json:"result_correction_share,omitempty"`
	// SiteRate is the number of pages k6 asks per second through web-proxy,
	// both brands in turn (load/site.js); zero: it asks none. The site runs
	// in every run with bets. The soak asks 20: a page costs the laptop
	// about 3 ms CPU, where 50 a second pushed BFF's catalog over its
	// budgets on a four-CPU runner, and 20 asks twice the pages 10 would, so
	// a leak of 0.9 KiB a page shows in the slope (README, «The site in the
	// soak»).
	SiteRate int `json:"site_rate,omitempty"`
	// SiteWarmup is how long k6 asks the site's pages at SiteRate before the
	// load starts; zero: the load starts once the site answers. The site's
	// footprint climbs and falls for its first minutes, and the warm-up
	// keeps that out of the last two thirds of the load, where its slope is
	// judged (README, «The site in the soak»).
	SiteWarmup Duration `json:"site_warmup,omitempty"`
	// EndToEnd runs the web layer's end-to-end tests against the run's
	// services while its load goes on, and the run waits for them
	// (`make e2e`).
	EndToEnd bool `json:"e2e,omitempty"`
	// Demo runs the whole system for a person to try by hand until it is
	// interrupted (`make demo`): nothing loads it and nothing is judged.
	Demo bool `json:"demo,omitempty"`
	// EventLifetime is how long a match of feed-simulator lasts; zero: its
	// default. The end-to-end tests wait for a match to end and settle.
	EventLifetime Duration `json:"event_lifetime,omitempty"`
	// Duration is how long the load runs.
	Duration Duration `json:"duration"`
	Budgets  Budgets  `json:"budgets"`
}

// WatchesTheLine tells whether a run reads the feed and line topics to judge
// them. The watch keeps every message until the run ends, so a demo, which
// judges nothing and runs until it is stopped, has none.
func (p Profile) WatchesTheLine() bool {
	return !p.Demo
}

// defaultEventLifetime is FEED_EVENT_LIFETIME of feed-simulator, which a
// profile without event_lifetime runs with.
const defaultEventLifetime = 120 * time.Second

// MatchLifetime is how long one match of the run's feed lasts:
// event_lifetime, else feed-simulator's default.
func (p Profile) MatchLifetime() time.Duration {
	if p.EventLifetime > 0 {
		return time.Duration(p.EventLifetime)
	}
	return defaultEventLifetime
}

// Duration is a time.Duration written in JSON as a string like "5m".
type Duration time.Duration

// UnmarshalJSON reads the duration from a string time.ParseDuration takes.
func (d *Duration) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return errors.New(`want a duration in quotes, like "5m"`)
	}
	parsed, err := time.ParseDuration(text)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

// MarshalJSON writes the duration as a string, like "5m0s".
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}
