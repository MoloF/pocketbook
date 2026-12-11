package main

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The chain of a run: feed-simulator publishes the odds of the feed to
// feed.odds, line-service turns them into the line on line.odds and keeps
// the catalog of matches in Redis, and wallet-service reads the line back to
// take the bets against it. The harness reads both topics from their ends as
// they were when it started, as a consumer of its own, and measures what the
// chain did with every update (MEC-LINE, MEC-FEED).
//
// The records below are what the harness read; every measurement is a
// function of them, so the numbers of a run can be told from the report and
// checked without a stand.

const (
	// lineUpdateDeadline is how long one update of the feed has to show in a
	// state on line.odds. Longer than that, and the update is lost.
	lineUpdateDeadline = 30 * time.Second
	// closeExcuse: an update whose market was closed less than this after
	// the update was sent is not counted lost. The line drops the odds of a
	// closed market, and the odds and the results travel on two topics, so
	// which of the two reaches line-service first is a race the feed is
	// allowed to lose.
	closeExcuse = 5 * time.Second
)

// feedRecord is one OddsReceived the harness read from feed.odds.
type feedRecord struct {
	// At is the timestamp of the message in Kafka. The brokers of the stand
	// run on the machine of the harness, so their clock and its own are the
	// same within a moment.
	At        time.Time
	Selection string
	// FeedVersion is envelope.entity_version: the version the feed numbers
	// the updates of a selection with.
	FeedVersion int64
}

// lineRecord is one message of line.odds: a state of a selection, or the
// tombstone that takes the selection out of the line.
type lineRecord struct {
	At        time.Time
	Selection string
	// Tombstone says the message had no value: the selection is gone and
	// every field below is zero.
	Tombstone bool
	Event     string
	Market    string
	// Odds are the odds with the margin, a decimal string such as "1.85".
	Odds   string
	Status linev1.MarketStatus
	// Version is envelope.entity_version, the version of the selection in
	// the line; FeedVersion the version of the feed of the odds in it.
	Version     int64
	FeedVersion int64
}

// lineState is the last state of a selection the harness has read from
// line.odds: what a bet is placed against.
type lineState struct {
	Selection string
	Event     string
	Market    string
	Odds      string
	Status    linev1.MarketStatus
	Version   int64
}

// lineView is the harness's copy of the line: the last state of every
// selection it has read from line.odds since it started. It is what the bets
// are placed against and what the catalog in Redis is compared with.
type lineView struct {
	states map[string]lineState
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
	return &lineView{states: map[string]lineState{}, changed: map[string]time.Time{}}
}

// apply takes one message of line.odds into the view. seen is when the
// harness read it, by its own clock.
func (v *lineView) apply(rec lineRecord, seen time.Time) {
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
	v.states[rec.Selection] = lineState{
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
func (v *lineView) pick() (state lineState, found bool) {
	if len(v.ids) == 0 {
		return lineState{}, false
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

// catalogMarket is one market of the catalog: its status and its selections.
type catalogMarket struct {
	Status linev1.MarketStatus
	// Selections are sorted, so that two markets compare by value.
	Selections []string
}

// catalogMatch are the markets of one match, by market.
type catalogMatch map[string]catalogMarket

// catalog is what the catalog in Redis must hold for the line the view has:
// the matches of the line with their markets, the status of every market and
// its selections.
//
// The status of a market is that of its selections, as line-service decides
// it: a market whose result came is CLOSED, and its selections with it;
// otherwise the market is OPEN while one of its selections is, and SUSPENDED
// when none is.
func (v *lineView) catalog() map[string]catalogMatch {
	matches := map[string]catalogMatch{}
	for _, state := range v.states {
		match := matches[state.Event]
		if match == nil {
			match = catalogMatch{}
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

// settled returns the matches of a catalog that are not settling.
func settled(matches map[string]catalogMatch, settling map[string]bool) map[string]catalogMatch {
	judged := make(map[string]catalogMatch, len(matches))
	for id, match := range matches {
		if !settling[id] {
			judged[id] = match
		}
	}
	return judged
}

// compareCatalogs tells how the catalog in Redis differs from the line:
// every match, market, status and set of selections of its own, one line
// each. An empty result is a catalog that holds the line.
func compareCatalogs(wanted, got map[string]catalogMatch) []string {
	var found []string
	for _, id := range slices.Sorted(maps.Keys(wanted)) {
		match, inCatalog := got[id]
		if !inCatalog {
			found = append(found, fmt.Sprintf("the catalog has no match %s", id))
			continue
		}
		want := wanted[id]
		for _, marketID := range slices.Sorted(maps.Keys(want)) {
			market, inMatch := match[marketID]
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
		for _, marketID := range slices.Sorted(maps.Keys(match)) {
			if _, inLine := want[marketID]; !inLine {
				found = append(found, fmt.Sprintf("the catalog has the market %s of the match %s, which the line does not", marketID, id))
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(got)) {
		if _, inLine := wanted[id]; !inLine {
			found = append(found, fmt.Sprintf("the catalog has the match %s, which the line does not", id))
		}
	}
	return found
}

// chainMeasured is what the harness read of feed.odds and line.odds, in the
// numbers the budgets of the chain are written in.
type chainMeasured struct {
	// UpdatesSeen is the OddsReceived read from feed.odds, UpdatesInWindow
	// those whose timestamp falls inside the load.
	UpdatesSeen     int     `json:"updates_seen"`
	UpdatesInWindow int     `json:"updates_in_window"`
	FeedRateShare   float64 `json:"feed_rate_share"`
	// StatesSeen is the LineUpdated read from line.odds, Tombstones the
	// messages that took a selection out of the line.
	StatesSeen int `json:"line_updates_seen"`
	Tombstones int `json:"tombstones_seen"`
	// LatencyMs is the time from the timestamp of an update of the feed to
	// that of the first state of the line which carries its version, for the
	// updates sent during the load.
	LatencyMs latency `json:"line_latency_ms"`
	// UpdatesLost counts the new versions of the feed that reached line.odds
	// in no state within lineUpdateDeadline; UpdatesExcused those excused by
	// the close of their market, UpdatesInFlight those whose deadline had
	// not passed when the harness stopped reading.
	UpdatesLost     int `json:"line_updates_lost"`
	UpdatesExcused  int `json:"line_updates_excused"`
	UpdatesInFlight int `json:"line_updates_in_flight"`
	// VersionRegressions counts the states whose version of the line is not
	// above the one the state before it had.
	VersionRegressions int    `json:"line_version_regressions"`
	FirstProblem       string `json:"first_problem,omitempty"`
}

// window is the time the load ran, by the clock of the harness.
type window struct {
	from, to time.Time
}

func (w window) holds(at time.Time) bool {
	return !at.Before(w.from) && !at.After(w.to)
}

// measureChain turns the records of the two topics into the numbers of the
// chain. load is the time the load ran, rate the target rate of the feed and
// readUntil the moment the harness stopped reading: an update whose deadline
// falls after it is still on its way, not lost.
func measureChain(feed []feedRecord, states []lineRecord, load window, rate int, readUntil time.Time) chainMeasured {
	measured := chainMeasured{UpdatesSeen: len(feed)}
	problem := func(format string, args ...any) {
		if measured.FirstProblem == "" {
			measured.FirstProblem = fmt.Sprintf(format, args...)
		}
	}

	// What line.odds says of every selection: when each version of the feed
	// first showed in a state, when the market was closed, and the version
	// of the line of the state before this one.
	type history struct {
		carried   map[int64]time.Time
		closedAt  time.Time
		closed    bool
		version   int64
		versioned bool
	}
	line := map[string]*history{}
	of := func(selection string) *history {
		seen := line[selection]
		if seen == nil {
			seen = &history{carried: map[int64]time.Time{}}
			line[selection] = seen
		}
		return seen
	}

	for _, state := range states {
		seen := of(state.Selection)
		if state.Tombstone {
			measured.Tombstones++
			// A tombstone forgets the selection: the version of the line
			// starts over if the selection ever comes back.
			seen.versioned = false
			continue
		}
		measured.StatesSeen++
		if seen.versioned && state.Version <= seen.version {
			measured.VersionRegressions++
			problem("the selection %s went from version %d to %d", state.Selection, seen.version, state.Version)
		}
		seen.version, seen.versioned = state.Version, true
		if _, carried := seen.carried[state.FeedVersion]; !carried {
			seen.carried[state.FeedVersion] = state.At
		}
		if state.Status == linev1.MarketStatus_MARKET_STATUS_CLOSED && !seen.closed {
			seen.closedAt, seen.closed = state.At, true
		}
	}

	// The newest version of the feed seen of every selection so far: an
	// update that is not above it is a repeat or a stale one, which
	// line-service is meant to drop.
	newest := map[string]int64{}
	var latencies []time.Duration
	for _, update := range feed {
		// Every update counts towards the rate of the feed, a repeat and a
		// stale version included: the feed paces all of them.
		inLoad := load.holds(update.At)
		if inLoad {
			measured.UpdatesInWindow++
		}
		if known, found := newest[update.Selection]; found && update.FeedVersion <= known {
			continue
		}
		newest[update.Selection] = update.FeedVersion

		seen := of(update.Selection)
		carriedAt, carried := seen.carried[update.FeedVersion]
		switch {
		case carried && carriedAt.Sub(update.At) <= lineUpdateDeadline:
			if inLoad {
				latencies = append(latencies, max(carriedAt.Sub(update.At), 0))
			}
		case seen.closed && seen.closedAt.Before(update.At.Add(closeExcuse)):
			measured.UpdatesExcused++
		case readUntil.Sub(update.At) < lineUpdateDeadline:
			measured.UpdatesInFlight++
		default:
			measured.UpdatesLost++
			problem("the version %d of the feed of the selection %s reached no state of the line", update.FeedVersion, update.Selection)
		}
	}
	measured.LatencyMs = percentiles(latencies)
	if seconds := load.to.Sub(load.from).Seconds(); seconds > 0 && rate > 0 {
		measured.FeedRateShare = float64(measured.UpdatesInWindow) / (float64(rate) * seconds)
	}
	return measured
}
