package measure

import (
	"reflect"
	"testing"
	"time"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The statuses of a market, short.
const (
	open      = linev1.MarketStatus_MARKET_STATUS_OPEN
	suspended = linev1.MarketStatus_MARKET_STATUS_SUSPENDED
	closed    = linev1.MarketStatus_MARKET_STATUS_CLOSED
)

// The chain tests' load start, and a one-minute load window.
var (
	loadStart    = time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)
	oneMinute    = Window{From: loadStart, To: loadStart.Add(time.Minute)}
	readToTheEnd = loadStart.Add(10 * time.Minute)
)

// at is a moment of the run, in milliseconds from the start of the load.
func at(millis int) time.Time {
	return loadStart.Add(time.Duration(millis) * time.Millisecond)
}

// update is one OddsReceived of a selection at a version of the feed. Its
// market is the one of every state below.
func update(millis int, selection string, feedVersion int64) FeedRecord {
	return FeedRecord{At: at(millis), Market: "market-1", Selection: selection, FeedVersion: feedVersion}
}

// result is the first version of a market's result in feed.results.
func result(millis int, market string) ResultRecord {
	return ResultRecord{At: at(millis), Market: market, Version: 1}
}

// state is one LineUpdated of a selection: its version of the line, the
// version of the feed it carries and its status.
func state(millis int, selection string, version, feedVersion int64, status linev1.MarketStatus) LineRecord {
	return LineRecord{
		At: at(millis), Selection: selection, Event: "match-1", Market: "market-1",
		Odds: "1.85", Status: status, Version: version, FeedVersion: feedVersion,
	}
}

// tombstone is the message that takes a selection out of the line.
func tombstone(millis int, selection string) LineRecord {
	return LineRecord{At: at(millis), Selection: selection, Tombstone: true}
}

// What the harness read of feed.odds, feed.results and line.odds becomes the
// numbers of the budgets of the chain. The records are made up here, so
// every number can be read off the table.
func TestChain(t *testing.T) {
	tests := []struct {
		name    string
		feed    []FeedRecord
		results []ResultRecord
		line    []LineRecord
		// readUntil is when the harness stopped reading; the end of the run
		// unless the case says otherwise.
		readUntil time.Time
		want      ChainMeasured
	}{
		{
			name: "every update of the feed reaches a state of the line",
			feed: []FeedRecord{update(1000, "s1", 1), update(2000, "s2", 1), update(3000, "s1", 2)},
			line: []LineRecord{
				state(1020, "s1", 1, 1, open),
				state(2050, "s2", 1, 1, open),
				state(3100, "s1", 2, 2, open),
			},
			want: ChainMeasured{
				UpdatesSeen: 3, UpdatesInWindow: 3, FeedRateShare: 3.0 / 60,
				StatesSeen: 3,
				LatencyMs:  Latency{P50: 50, P95: 100, P99: 100, Worst: 100},
			},
		},
		{
			// A repeat and a version below the newest are what the feed sends
			// on purpose and line-service drops: neither is a new update, and
			// neither is measured.
			name: "repeats and stale versions of the feed count towards the rate and nothing else",
			feed: []FeedRecord{update(1000, "s1", 2), update(2000, "s1", 2), update(3000, "s1", 1)},
			line: []LineRecord{state(1010, "s1", 1, 2, open)},
			want: ChainMeasured{
				UpdatesSeen: 3, UpdatesInWindow: 3, FeedRateShare: 3.0 / 60,
				StatesSeen: 1,
				LatencyMs:  Latency{P50: 10, P95: 10, P99: 10, Worst: 10},
			},
		},
		{
			name: "an update that reaches no state within 30 s is lost",
			feed: []FeedRecord{update(1000, "s1", 1), update(2000, "s2", 1)},
			line: []LineRecord{state(1010, "s1", 1, 1, open), state(40_000, "s2", 1, 1, open)},
			want: ChainMeasured{
				UpdatesSeen: 2, UpdatesInWindow: 2, FeedRateShare: 2.0 / 60,
				StatesSeen: 2, UpdatesLost: 1,
				LatencyMs:    Latency{P50: 10, P95: 10, P99: 10, Worst: 10},
				FirstProblem: "the version 1 of the feed of the selection s2 reached no state of the line",
			},
		},
		{
			// The line drops the odds of a closed market, and the odds and
			// the results travel on two topics: an update sent just before
			// the close is excused.
			name: "an update whose market closed a moment later is excused",
			feed: []FeedRecord{update(10_000, "s1", 1)},
			line: []LineRecord{state(13_000, "s1", 1, 0, closed)},
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 1, UpdatesExcused: 1,
			},
		},
		{
			name: "an update whose market was closed long before is excused too",
			feed: []FeedRecord{update(30_000, "s1", 2)},
			line: []LineRecord{state(10_000, "s1", 1, 1, closed)},
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 1, UpdatesExcused: 1,
			},
		},
		{
			name: "an update whose market closed more than 5 s later is lost",
			feed: []FeedRecord{update(10_000, "s1", 1)},
			line: []LineRecord{state(16_000, "s1", 1, 0, closed)},
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 1, UpdatesLost: 1,
				FirstProblem: "the version 1 of the feed of the selection s1 reached no state of the line",
			},
		},
		{
			// The feed sends a selection's first odds and its market's result
			// in one batch to two topics. When the result is applied first,
			// the line drops the odds and the selection never has a state.
			name:    "a first odds that lost the race to its market's result is excused",
			feed:    []FeedRecord{update(10_000, "s1", 1)},
			results: []ResultRecord{result(10_000, "market-1")},
			line:    nil,
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				UpdatesExcused: 1,
			},
		},
		{
			name:    "an update whose result came 5 s later is lost",
			feed:    []FeedRecord{update(10_000, "s1", 1)},
			results: []ResultRecord{result(15_000, "market-1")},
			line:    nil,
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				UpdatesLost:  1,
				FirstProblem: "the version 1 of the feed of the selection s1 reached no state of the line",
			},
		},
		{
			name:    "an update whose market had its result long before is excused too",
			feed:    []FeedRecord{update(30_000, "s1", 1)},
			results: []ResultRecord{result(10_000, "market-1")},
			line:    nil,
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				UpdatesExcused: 1,
			},
		},
		{
			// The result goes out before the line closes the market, by the
			// line's lag: a selection with a CLOSED state is judged by it,
			// and an update the line lost 5.5 s before it stays lost.
			name:    "a selection's own close outweighs the earlier result",
			feed:    []FeedRecord{update(1000, "s1", 1), update(10_000, "s1", 2)},
			results: []ResultRecord{result(14_500, "market-1")},
			line:    []LineRecord{state(1010, "s1", 1, 1, open), state(15_500, "s1", 2, 1, closed)},
			want: ChainMeasured{
				UpdatesSeen: 2, UpdatesInWindow: 2, FeedRateShare: 2.0 / 60,
				StatesSeen: 2, UpdatesLost: 1,
				LatencyMs:    Latency{P50: 10, P95: 10, P99: 10, Worst: 10},
				FirstProblem: "the version 2 of the feed of the selection s1 reached no state of the line",
			},
		},
		{
			name:    "the result of another market excuses nothing",
			feed:    []FeedRecord{update(10_000, "s1", 1)},
			results: []ResultRecord{result(10_000, "market-2")},
			line:    nil,
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				UpdatesLost:  1,
				FirstProblem: "the version 1 of the feed of the selection s1 reached no state of the line",
			},
		},
		{
			// The harness stopped reading 10 s after the update: its 30 s
			// were not up, so nothing is said of it.
			name:      "an update whose deadline had not passed is still on its way",
			feed:      []FeedRecord{update(50_000, "s1", 1)},
			line:      nil,
			readUntil: at(60_000),
			want: ChainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				UpdatesInFlight: 1,
			},
		},
		{
			// Only the updates sent during the load count towards the rate
			// and the latency: the ones before and after are the line
			// starting up and closing down.
			name: "updates outside the load are read and not judged",
			feed: []FeedRecord{update(-5000, "s1", 1), update(30_000, "s2", 1), update(70_000, "s3", 1)},
			line: []LineRecord{
				state(-4900, "s1", 1, 1, open),
				state(30_200, "s2", 1, 1, open),
				state(70_900, "s3", 1, 1, open),
			},
			want: ChainMeasured{
				UpdatesSeen: 3, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 3,
				LatencyMs:  Latency{P50: 200, P95: 200, P99: 200, Worst: 200},
			},
		},
		{
			name: "a version of the line that does not count up is a regression",
			feed: nil,
			line: []LineRecord{
				state(1000, "s1", 1, 1, open),
				state(2000, "s1", 3, 2, open),
				state(3000, "s1", 3, 3, open),
				state(4000, "s1", 2, 4, open),
			},
			want: ChainMeasured{
				StatesSeen: 4, VersionRegressions: 2,
				FirstProblem: "the selection s1 went from version 3 to 3",
			},
		},
		{
			// A tombstone forgets the selection: a line-service that starts
			// the versions over for a selection that comes back is right.
			name: "a version that starts over after a tombstone is no regression",
			feed: nil,
			line: []LineRecord{
				state(1000, "s1", 7, 1, open),
				tombstone(2000, "s1"),
				state(3000, "s1", 1, 2, open),
				state(4000, "s1", 2, 3, open),
			},
			want: ChainMeasured{StatesSeen: 3, Tombstones: 1},
		},
		{
			name: "a feed that published nothing reaches none of its rate",
			feed: nil,
			line: nil,
			want: ChainMeasured{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			readUntil := tt.readUntil
			if readUntil.IsZero() {
				readUntil = readToTheEnd
			}
			got := Chain(tt.feed, tt.results, tt.line, oneMinute, 1, readUntil)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("measureChain =\n%+v\nwant\n%+v", got, tt.want)
			}
		})
	}
}
