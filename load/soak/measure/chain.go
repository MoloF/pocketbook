package measure

import (
	"fmt"
	"time"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The chain of a run: feed-simulator publishes the odds of the feed to
// feed.odds, line-service turns them into the line on line.odds, and the
// harness reads both topics from their ends as they were when it started.
// Every measurement below is a function of the records it read, so the
// numbers of a run can be told from the report and checked without a stand.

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

// FeedRecord is one OddsReceived the harness read from feed.odds.
type FeedRecord struct {
	// At is the timestamp of the message in Kafka. The brokers of the stand
	// run on the machine of the harness, so their clock and its own are the
	// same within a moment.
	At        time.Time
	Market    string
	Selection string
	// FeedVersion is envelope.entity_version: the version the feed numbers
	// the updates of a selection with.
	FeedVersion int64
}

// LineRecord is one message of line.odds: a state of a selection, or the
// tombstone that takes the selection out of the line.
type LineRecord struct {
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

// LineState is the last state of a selection the harness has read from
// line.odds: what a bet is placed against.
type LineState struct {
	Selection string
	Event     string
	Market    string
	Odds      string
	Status    linev1.MarketStatus
	Version   int64
}

// ChainMeasured is what the harness read of feed.odds, feed.results and
// line.odds, in the numbers the budgets of the chain are written in.
type ChainMeasured struct {
	// UpdatesSeen is the OddsReceived read from feed.odds, UpdatesInWindow
	// those whose timestamp falls inside the load.
	UpdatesSeen     int     `json:"updates_seen"`
	UpdatesInWindow int     `json:"updates_in_window"`
	FeedRateShare   float64 `json:"feed_rate_share"`
	// StatesSeen is the LineUpdated read from line.odds, Tombstones the
	// messages that took a selection out of the line.
	StatesSeen int `json:"line_updates_seen"`
	Tombstones int `json:"tombstones_seen"`
	// LatencyMs runs from a feed update's timestamp to that of the first
	// line state carrying its version, for the updates sent during the
	// load.
	LatencyMs Latency `json:"line_latency_ms"`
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

// Window is the time the load ran, by the clock of the harness.
type Window struct {
	From, To time.Time
}

func (w Window) holds(at time.Time) bool {
	return !at.Before(w.From) && !at.After(w.To)
}

// Chain turns the records of feed.odds, feed.results and line.odds into the
// numbers of the chain. load is the time the load ran, rate the target rate
// of the feed and readUntil the moment the harness stopped reading: an
// update whose deadline falls after it is still on its way, not lost.
func Chain(feed []FeedRecord, results []ResultRecord, states []LineRecord, load Window, rate int, readUntil time.Time) ChainMeasured {
	walk := chainWalk{
		measured: ChainMeasured{UpdatesSeen: len(feed)},
		line:     map[string]*selectionHistory{},
		resulted: map[string]time.Time{},
	}
	walk.readResults(results)
	walk.readStates(states)
	latencies := walk.readFeed(feed, load, readUntil)

	measured := walk.measured
	measured.LatencyMs = Percentiles(latencies)
	if seconds := load.To.Sub(load.From).Seconds(); seconds > 0 && rate > 0 {
		measured.FeedRateShare = float64(measured.UpdatesInWindow) / (float64(rate) * seconds)
	}
	return measured
}

// selectionHistory is what line.odds says about one selection: when each
// feed version first showed in a state, when the market was closed, and the
// line version of the state before this one.
type selectionHistory struct {
	carried   map[int64]time.Time
	closedAt  time.Time
	closed    bool
	version   int64
	versioned bool
}

// chainWalk reads the records of the topics into the numbers of the chain,
// the results and the states before the feed they judge.
type chainWalk struct {
	measured ChainMeasured
	line     map[string]*selectionHistory
	// resulted is when feed.results first carried the result of each
	// market: line-service closes the market on it.
	resulted map[string]time.Time
}

// problem keeps the first problem of the run, which the report names.
func (w *chainWalk) problem(format string, args ...any) {
	if w.measured.FirstProblem == "" {
		w.measured.FirstProblem = fmt.Sprintf(format, args...)
	}
}

func (w *chainWalk) of(selection string) *selectionHistory {
	seen := w.line[selection]
	if seen == nil {
		seen = &selectionHistory{carried: map[int64]time.Time{}}
		w.line[selection] = seen
	}
	return seen
}

// readResults notes the first result of every market.
func (w *chainWalk) readResults(results []ResultRecord) {
	for _, result := range results {
		if first, found := w.resulted[result.Market]; !found || result.At.Before(first) {
			w.resulted[result.Market] = result.At
		}
	}
}

// readStates takes what line.odds says of every selection.
func (w *chainWalk) readStates(states []LineRecord) {
	for _, state := range states {
		seen := w.of(state.Selection)
		if state.Tombstone {
			w.measured.Tombstones++
			// A tombstone forgets the selection: the version of the line
			// starts over if the selection ever comes back.
			seen.versioned = false
			continue
		}
		w.measured.StatesSeen++
		if seen.versioned && state.Version <= seen.version {
			w.measured.VersionRegressions++
			w.problem("the selection %s went from version %d to %d", state.Selection, seen.version, state.Version)
		}
		seen.version, seen.versioned = state.Version, true
		if _, carried := seen.carried[state.FeedVersion]; !carried {
			seen.carried[state.FeedVersion] = state.At
		}
		if state.Status == linev1.MarketStatus_MARKET_STATUS_CLOSED && !seen.closed {
			seen.closedAt, seen.closed = state.At, true
		}
	}
}

// readFeed judges every update of the feed against the states already read,
// and returns the times the updates of the load took to reach the line.
func (w *chainWalk) readFeed(feed []FeedRecord, load Window, readUntil time.Time) []time.Duration {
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
			w.measured.UpdatesInWindow++
		}
		if known, found := newest[update.Selection]; found && update.FeedVersion <= known {
			continue
		}
		newest[update.Selection] = update.FeedVersion

		seen := w.of(update.Selection)
		carriedAt, carried := seen.carried[update.FeedVersion]
		switch {
		case carried && carriedAt.Sub(update.At) <= lineUpdateDeadline:
			if inLoad {
				latencies = append(latencies, max(carriedAt.Sub(update.At), 0))
			}
		case w.closedSoonAfter(update, seen):
			w.measured.UpdatesExcused++
		case readUntil.Sub(update.At) < lineUpdateDeadline:
			w.measured.UpdatesInFlight++
		default:
			w.measured.UpdatesLost++
			w.problem("the version %d of the feed of the selection %s reached no state of the line", update.FeedVersion, update.Selection)
		}
	}
	return latencies
}

// closedSoonAfter tells whether the market of the update closed less than
// closeExcuse after the update was sent. The close is the CLOSED state of
// the selection. A selection that has none goes by its market's first
// result instead: a first odds the result beat to line-service is dropped,
// and its selection has no state to be closed in. The result is sent before
// the line closes the market, by the line's lag, so for a selection with a
// CLOSED state it would excuse more than the close does.
func (w *chainWalk) closedSoonAfter(update FeedRecord, seen *selectionHistory) bool {
	excusedUntil := update.At.Add(closeExcuse)
	if seen.closed {
		return seen.closedAt.Before(excusedUntil)
	}
	resultAt, resulted := w.resulted[update.Market]
	return resulted && resultAt.Before(excusedUntil)
}
