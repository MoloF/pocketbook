package measure

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// lineView is the harness's copy of the line: the last state of every
// selection it has read from line.odds since it started. It is what the bets
// are placed against and what the catalog in Redis is compared with.
type lineView struct {
	states map[string]LineState
	// ids are the selections of states in no order, so that a bet can pick
	// one at random. The line holds a few hundred selections, so looking one
	// up to remove it costs nothing.
	ids []string
	// changed says when the harness last read a message about a match, and
	// is kept for a match that has left the line as well: the catalog in
	// Redis follows the line by up to one sync, so a match that has just
	// changed is still on its way there.
	changed map[string]time.Time
}

func newLineView() *lineView {
	return &lineView{states: map[string]LineState{}, changed: map[string]time.Time{}}
}

// apply takes one message of line.odds into the view. seen is when the
// harness read it, by its own clock.
func (v *lineView) apply(rec LineRecord, seen time.Time) {
	if rec.Tombstone {
		state, found := v.states[rec.Selection]
		if !found {
			return
		}
		delete(v.states, rec.Selection)
		if i := slices.Index(v.ids, rec.Selection); i >= 0 {
			v.ids = slices.Delete(v.ids, i, i+1)
		}
		v.changed[state.Event] = seen
		return
	}
	if _, found := v.states[rec.Selection]; !found {
		v.ids = append(v.ids, rec.Selection)
	}
	v.states[rec.Selection] = LineState{
		Selection: rec.Selection,
		Event:     rec.Event,
		Market:    rec.Market,
		Odds:      rec.Odds,
		Status:    rec.Status,
		Version:   rec.Version,
	}
	v.changed[rec.Event] = seen
}

// pick returns a selection of the view, whatever its status; found is false
// while the view is empty.
func (v *lineView) pick() (state LineState, found bool) {
	if len(v.ids) == 0 {
		return LineState{}, false
	}
	return v.states[v.ids[rand.IntN(len(v.ids))]], true
}

// counted is how many selections the view holds with each status.
func (v *lineView) counted() map[linev1.MarketStatus]int {
	counted := map[linev1.MarketStatus]int{}
	for _, state := range v.states {
		counted[state.Status]++
	}
	return counted
}

// settling are the matches the harness has read a message about less than
// settleFor ago. They are left out of the comparison of the catalog on both
// sides: the catalog follows the line by up to one sync, so a sync that is
// still to come would show as a mismatch of a line that is right.
func (v *lineView) settling(now time.Time, settleFor time.Duration) map[string]bool {
	recent := map[string]bool{}
	for id, changed := range v.changed {
		if now.Sub(changed) < settleFor {
			recent[id] = true
		}
	}
	return recent
}

// catalogMarket is one market of the catalog: its status and its selections.
type catalogMarket struct {
	Status linev1.MarketStatus
	// Selections are sorted, so that two markets compare by value.
	Selections []string
}

// CatalogMatch are the markets of one match, by market.
type CatalogMatch map[string]catalogMarket

// catalog is what the catalog in Redis must hold for the line the view has:
// the matches of the line with their markets, the status of every market and
// its selections.
//
// The status of a market is that of its selections, as line-service decides
// it: a market whose result came is CLOSED, and its selections with it;
// otherwise the market is OPEN while one of its selections is, and SUSPENDED
// when none is.
func (v *lineView) catalog() map[string]CatalogMatch {
	matches := map[string]CatalogMatch{}
	for _, state := range v.states {
		match := matches[state.Event]
		if match == nil {
			match = CatalogMatch{}
			matches[state.Event] = match
		}
		market := match[state.Market]
		market.Selections = append(market.Selections, state.Selection)
		market.Status = marketStatus(market.Status, state.Status)
		match[state.Market] = market
	}
	for _, match := range matches {
		for id, market := range match {
			slices.Sort(market.Selections)
			match[id] = market
		}
	}
	return matches
}

// marketStatus adds the status of one selection to the status its market has
// from the selections before it.
func marketStatus(market, selection linev1.MarketStatus) linev1.MarketStatus {
	switch {
	case market == linev1.MarketStatus_MARKET_STATUS_CLOSED,
		selection == linev1.MarketStatus_MARKET_STATUS_CLOSED:
		return linev1.MarketStatus_MARKET_STATUS_CLOSED
	case market == linev1.MarketStatus_MARKET_STATUS_OPEN,
		selection == linev1.MarketStatus_MARKET_STATUS_OPEN:
		return linev1.MarketStatus_MARKET_STATUS_OPEN
	default:
		return linev1.MarketStatus_MARKET_STATUS_SUSPENDED
	}
}

// Settled returns the matches of a catalog that are not settling.
func Settled(matches map[string]CatalogMatch, settling map[string]bool) map[string]CatalogMatch {
	judged := make(map[string]CatalogMatch, len(matches))
	for id, match := range matches {
		if !settling[id] {
			judged[id] = match
		}
	}
	return judged
}

// CompareCatalogs tells how the catalog in Redis differs from the line:
// every match, market, status and set of selections of its own, one line
// each. An empty result is a catalog that holds the line.
func CompareCatalogs(wanted, got map[string]CatalogMatch) []string {
	var found []string
	for _, id := range slices.Sorted(maps.Keys(wanted)) {
		match, inCatalog := got[id]
		if !inCatalog {
			found = append(found, fmt.Sprintf("the catalog has no match %s", id))
			continue
		}
		found = append(found, matchDifferences(id, wanted[id], match)...)
	}
	for _, id := range slices.Sorted(maps.Keys(got)) {
		if _, inLine := wanted[id]; !inLine {
			found = append(found, fmt.Sprintf("the catalog has the match %s, which the line does not", id))
		}
	}
	return found
}

// matchDifferences tells how one match of the catalog differs from the line,
// market by market.
func matchDifferences(id string, want, got CatalogMatch) []string {
	var found []string
	for _, marketID := range slices.Sorted(maps.Keys(want)) {
		market, inMatch := got[marketID]
		switch {
		case !inMatch:
			found = append(found, fmt.Sprintf("the catalog has no market %s of the match %s", marketID, id))
		case market.Status != want[marketID].Status:
			found = append(found, fmt.Sprintf("the market %s of the match %s is %s in the catalog and %s in the line",
				marketID, id, market.Status, want[marketID].Status))
		case !slices.Equal(market.Selections, want[marketID].Selections):
			found = append(found, fmt.Sprintf("the market %s of the match %s has the selections %s in the catalog and %s in the line",
				marketID, id, strings.Join(market.Selections, ", "), strings.Join(want[marketID].Selections, ", ")))
		}
	}
	for _, marketID := range slices.Sorted(maps.Keys(got)) {
		if _, inLine := want[marketID]; !inLine {
			found = append(found, fmt.Sprintf("the catalog has the market %s of the match %s, which the line does not", marketID, id))
		}
	}
	return found
}
