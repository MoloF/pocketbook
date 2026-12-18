package profile

import (
	"errors"
	"fmt"
	"time"
)

// maxBetRate is the highest rate of bets, reads, feed updates or player
// states a profile may ask for: the harness hands the bets, the reads and
// the states out by a ticker, one tick a call, and feed-simulator paces the
// feed itself.
const maxBetRate = 1000

// minGrowthRun is the shortest run on which memory growth is judged. Memory
// allocated while a process warms up can keep creeping past the first
// minutes, so a shorter run reports a leak that is not there, or misses one
// that is.
const minGrowthRun = 5 * time.Minute

// validate refuses a profile whose run could not be judged. The checks run
// in the order below and the first refusal is the error, so one profile
// always gets the same one.
func (p Profile) validate() error {
	if p.Demo {
		return p.validateDemo()
	}
	for _, check := range []func() error{
		p.validateLoad,
		p.validateBudgetValues,
		p.validateShares,
		p.validateBetBudgets,
		p.validateSite,
		p.validateSiteWarmup,
		p.validateFeed,
		p.validateGrowthRun,
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

// placesBets tells whether the run places bets. Most of the system runs only
// then, and a budget on a part that does not run holds nothing.
func (p Profile) placesBets() bool {
	return p.BetRate > 0
}

// validateLoad checks the rates of the load and the length of the run.
func (p Profile) validateLoad() error {
	if p.Rate <= 0 {
		return fmt.Errorf("rate is %d, want a positive number of requests per second", p.Rate)
	}
	for _, rate := range []struct {
		name  string
		value int
	}{
		{"bet_rate", p.BetRate},
		{"read_rate", p.ReadRate},
		{"feed_rate", p.FeedRate},
		{"player_rate", p.PlayerRate},
	} {
		if rate.value < 0 || rate.value > maxBetRate {
			return fmt.Errorf("%s is %d, want a number per second from 0 to %d", rate.name, rate.value, maxBetRate)
		}
	}
	// The bets need the line and the players to be placed against: a run
	// with one of them and not the other has nothing sensible to measure.
	for _, rate := range []int{p.ReadRate, p.FeedRate, p.PlayerRate} {
		if (rate > 0) != p.placesBets() {
			return errors.New("bet_rate, read_rate, feed_rate and player_rate are all set or all zero")
		}
	}
	if p.Duration <= 0 {
		return fmt.Errorf("duration is %s, want a positive one", time.Duration(p.Duration))
	}
	return nil
}

// validateBudgetValues checks every budget's value and that the profile sets
// the budgets its name promises.
func (p Profile) validateBudgetValues() error {
	isSiteBudget := make(map[string]bool)
	for _, budget := range p.Budgets.ofSite() {
		isSiteBudget[budget.Name] = true
	}
	set := 0
	for _, budget := range p.Budgets.Named() {
		switch {
		case budget.Value == nil:
			switch {
			case p.Name == SoakProfile:
				return fmt.Errorf("budget %s is not set: a soak checks every budget", budget.Name)
			case p.Name == SoakCIProfile && !isSiteBudget[budget.Name]:
				return fmt.Errorf("budget %s is not set: soak-ci checks every budget but the site's", budget.Name)
			}
		// SITE=off would drop it without a word, and soak-ci always runs
		// with SITE=off.
		case p.Name == SoakCIProfile && isSiteBudget[budget.Name]:
			return fmt.Errorf("budget %s is set: soak-ci runs without the site", budget.Name)
		case *budget.Value < 0:
			return fmt.Errorf("budget %s is %v, want zero or more", budget.Name, *budget.Value)
		default:
			set++
		}
	}
	if set == 0 {
		return errors.New("no budget is set: the run would check nothing")
	}
	return nil
}

// validateShares checks the budgets written as a share of something.
func (p Profile) validateShares() error {
	for _, share := range []NamedBudget{
		{"rate_share", p.Budgets.RateShare},
		{"bet_rate_share", p.Budgets.BetRateShare},
		{"pool_in_use_share", p.Budgets.PoolInUseShare},
		{"feed_rate_share", p.Budgets.FeedRateShare},
		{"site_5xx_share", p.Budgets.SiteServerErrorShare},
	} {
		if share.Value != nil && *share.Value > 1 {
			return fmt.Errorf("budget %s is %v, want a share between 0 and 1", share.Name, *share.Value)
		}
	}
	return nil
}

// validateBetBudgets refuses the budgets of everything that runs with the
// bets when the profile places none: such a budget would hold whatever the
// bets do.
func (p Profile) validateBetBudgets() error {
	if p.placesBets() {
		return nil
	}
	for _, group := range []struct {
		budgets []NamedBudget
		why     string
	}{
		{p.Budgets.ofBets(), "the run would have no bet to judge"},
		{p.Budgets.ofRealtime(), "realtime-service runs with the bets"},
		{p.Budgets.ofSettlement(), "settlement-service runs with the bets"},
		{p.Budgets.ofPlayer(), "player-service and its players run with the bets"},
	} {
		for _, budget := range group.budgets {
			if budget.Value != nil {
				return fmt.Errorf("budget %s is set and bet_rate is not: %s", budget.Name, group.why)
			}
		}
	}
	return nil
}

// validateSite checks the page rate and the site budgets against what the
// run starts: the site needs BFF, and its pages need k6 to ask for them.
func (p Profile) validateSite() error {
	if p.Name == SoakCIProfile && p.SiteRate != 0 {
		return fmt.Errorf("site_rate is %d: soak-ci runs without the site", p.SiteRate)
	}
	if (p.SiteRate > 0 || p.EndToEnd) && !p.placesBets() {
		return errors.New("site_rate or e2e is set and bet_rate is not: the site runs with BFF, which runs with the bets")
	}
	if p.SiteRate < 0 || p.SiteRate > maxBetRate {
		return fmt.Errorf("site_rate is %d, want a number per second from 0 to %d", p.SiteRate, maxBetRate)
	}
	for _, budget := range p.Budgets.ofSite() {
		if budget.Value != nil && !p.placesBets() {
			return fmt.Errorf("budget %s is set and bet_rate is not: the site runs with the bets", budget.Name)
		}
	}
	for _, budget := range p.Budgets.ofSitePages() {
		if budget.Value != nil && p.SiteRate == 0 {
			return fmt.Errorf("budget %s is set and site_rate is not: no page of the site would be asked", budget.Name)
		}
	}
	return nil
}

// validateSiteWarmup checks the site's warm-up: k6 asks its pages at the
// page rate, and soak-ci, which runs without the site, has none to ask.
func (p Profile) validateSiteWarmup() error {
	warmup := time.Duration(p.SiteWarmup)
	switch {
	case p.Name == SoakCIProfile && warmup != 0:
		return fmt.Errorf("site_warmup is %s: soak-ci runs without the site", warmup)
	case warmup < 0:
		return fmt.Errorf("site_warmup is %s, want zero or more", warmup)
	case warmup > 0 && p.SiteRate == 0:
		return errors.New("site_warmup is set and site_rate is not: k6 warms the site up with its pages at site_rate")
	}
	return nil
}

// validateFeed checks what needs the feed: without feed-simulator and
// line-service there is no chain to measure and no result to correct.
func (p Profile) validateFeed() error {
	if p.ResultCorrectionShare < 0 || p.ResultCorrectionShare > 1 {
		return fmt.Errorf("result_correction_share is %v, want a share between 0 and 1", p.ResultCorrectionShare)
	}
	if p.ResultCorrectionShare > 0 && !p.placesBets() {
		return errors.New("result_correction_share is set and bet_rate is not: a correction settles bets again, and there would be none")
	}
	if p.FeedRate > 0 {
		return nil
	}
	for _, budget := range p.Budgets.ofChain() {
		if budget.Value != nil {
			return fmt.Errorf("budget %s is set and feed_rate is not: the run would have no feed to judge", budget.Name)
		}
	}
	return nil
}

// validateGrowthRun refuses a run too short to judge memory growth on. The
// rule follows the budget, not the profile's name, and a soak sets every
// budget, so a short soak is refused here too.
func (p Profile) validateGrowthRun() error {
	if p.Budgets.MemorySlopeMiBPerMin != nil && time.Duration(p.Duration) < minGrowthRun {
		return fmt.Errorf("a run of %s with the budget memory_slope_mib_per_min is refused: memory growth is not judged on a run shorter than %s",
			time.Duration(p.Duration), minGrowthRun)
	}
	return nil
}
