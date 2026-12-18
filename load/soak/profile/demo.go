package profile

import (
	"errors"
	"fmt"
	"time"
)

// The pace of a demo's feed: odds that visibly move without a flood, and a
// match live long enough to bet on it and see it settled.
const (
	demoFeedRateMax = 20
	demoLiveMin     = 5 * time.Minute
	demoLiveMax     = 15 * time.Minute
)

// DemoLive is how long a demo's match is live. feed-simulator kicks a match
// off a quarter into its lifetime and plays it to the end
// (internal/feedsim/scenario, story.go).
func (p Profile) DemoLive() time.Duration {
	return p.MatchLifetime() * 3 / 4
}

// validateDemo holds a demo to a pace a person can follow and keeps out
// what only a measured run has: a load, a length, budgets.
func (p Profile) validateDemo() error {
	switch {
	case p.Rate != 0 || p.BetRate != 0 || p.ReadRate != 0 || p.PlayerRate != 0 || p.SiteRate != 0 || p.SiteWarmup != 0 || p.EndToEnd:
		return errors.New("a demo loads nothing: rate, bet_rate, read_rate, player_rate, site_rate, site_warmup and e2e stay unset")
	case p.Duration != 0:
		return errors.New("a demo runs until it is interrupted: duration stays unset")
	case p.FeedRate < 1 || p.FeedRate > demoFeedRateMax:
		return fmt.Errorf("feed_rate is %d, want 1 to %d updates a second, a pace a person can follow", p.FeedRate, demoFeedRateMax)
	case p.DemoLive() < demoLiveMin || p.DemoLive() > demoLiveMax:
		return fmt.Errorf("event_lifetime is %s: a match would be live %s, want %s to %s", p.MatchLifetime(), p.DemoLive(), demoLiveMin, demoLiveMax)
	}
	for _, budget := range p.Budgets.Named() {
		if budget.Value != nil {
			return fmt.Errorf("budget %s is set: a demo judges nothing", budget.Name)
		}
	}
	return nil
}
