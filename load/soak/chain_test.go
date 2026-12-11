package main

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The statuses of a market, short.
const (
	open      = linev1.MarketStatus_MARKET_STATUS_OPEN
	suspended = linev1.MarketStatus_MARKET_STATUS_SUSPENDED
	closed    = linev1.MarketStatus_MARKET_STATUS_CLOSED
)

// The start of the load of the tests of the chain, and the window of a load
// of one minute.
var (
	loadStart    = time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)
	oneMinute    = window{from: loadStart, to: loadStart.Add(time.Minute)}
	readToTheEnd = loadStart.Add(10 * time.Minute)
)

// at is a moment of the run, in milliseconds from the start of the load.
func at(millis int) time.Time {
	return loadStart.Add(time.Duration(millis) * time.Millisecond)
}

// update is one OddsReceived of a selection at a version of the feed.
func update(millis int, selection string, feedVersion int64) feedRecord {
	return feedRecord{At: at(millis), Selection: selection, FeedVersion: feedVersion}
}

// state is one LineUpdated of a selection: its version of the line, the
// version of the feed it carries and its status.
func state(millis int, selection string, version, feedVersion int64, status linev1.MarketStatus) lineRecord {
	return lineRecord{
		At: at(millis), Selection: selection, Event: "match-1", Market: "market-1",
		Odds: "1.85", Status: status, Version: version, FeedVersion: feedVersion,
	}
}

// tombstone is the message that takes a selection out of the line.
func tombstone(millis int, selection string) lineRecord {
	return lineRecord{At: at(millis), Selection: selection, Tombstone: true}
}

// RM-0006: what the harness read of feed.odds and line.odds becomes the
// numbers of the budgets of the chain. The records are made up here, so
// every number can be read off the table.
func TestMeasureChain(t *testing.T) {
	tests := []struct {
		name string
		feed []feedRecord
		line []lineRecord
		// readUntil is when the harness stopped reading; the end of the run
		// unless the case says otherwise.
		readUntil time.Time
		want      chainMeasured
	}{
		{
			name: "every update of the feed reaches a state of the line",
			feed: []feedRecord{update(1000, "s1", 1), update(2000, "s2", 1), update(3000, "s1", 2)},
			line: []lineRecord{
				state(1020, "s1", 1, 1, open),
				state(2050, "s2", 1, 1, open),
				state(3100, "s1", 2, 2, open),
			},
			want: chainMeasured{
				UpdatesSeen: 3, UpdatesInWindow: 3, FeedRateShare: 3.0 / 60,
				StatesSeen: 3,
				LatencyMs:  latency{P50: 50, P95: 100, P99: 100, Worst: 100},
			},
		},
		{
			// A repeat and a version below the newest are what the feed sends
			// on purpose and line-service drops: neither is a new update, and
			// neither is measured.
			name: "repeats and stale versions of the feed count towards the rate and nothing else",
			feed: []feedRecord{update(1000, "s1", 2), update(2000, "s1", 2), update(3000, "s1", 1)},
			line: []lineRecord{state(1010, "s1", 1, 2, open)},
			want: chainMeasured{
				UpdatesSeen: 3, UpdatesInWindow: 3, FeedRateShare: 3.0 / 60,
				StatesSeen: 1,
				LatencyMs:  latency{P50: 10, P95: 10, P99: 10, Worst: 10},
			},
		},
		{
			name: "an update that reaches no state within 30 s is lost",
			feed: []feedRecord{update(1000, "s1", 1), update(2000, "s2", 1)},
			line: []lineRecord{state(1010, "s1", 1, 1, open), state(40_000, "s2", 1, 1, open)},
			want: chainMeasured{
				UpdatesSeen: 2, UpdatesInWindow: 2, FeedRateShare: 2.0 / 60,
				StatesSeen: 2, UpdatesLost: 1,
				LatencyMs:    latency{P50: 10, P95: 10, P99: 10, Worst: 10},
				FirstProblem: "the version 1 of the feed of the selection s2 reached no state of the line",
			},
		},
		{
			// The line drops the odds of a closed market, and the odds and
			// the results travel on two topics: an update sent just before
			// the close is excused.
			name: "an update whose market closed a moment later is excused",
			feed: []feedRecord{update(10_000, "s1", 1)},
			line: []lineRecord{state(13_000, "s1", 1, 0, closed)},
			want: chainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 1, UpdatesExcused: 1,
			},
		},
		{
			name: "an update whose market was closed long before is excused too",
			feed: []feedRecord{update(30_000, "s1", 2)},
			line: []lineRecord{state(10_000, "s1", 1, 1, closed)},
			want: chainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 1, UpdatesExcused: 1,
			},
		},
		{
			name: "an update whose market closed more than 5 s later is lost",
			feed: []feedRecord{update(10_000, "s1", 1)},
			line: []lineRecord{state(16_000, "s1", 1, 0, closed)},
			want: chainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 1, UpdatesLost: 1,
				FirstProblem: "the version 1 of the feed of the selection s1 reached no state of the line",
			},
		},
		{
			// The harness stopped reading 10 s after the update: its 30 s
			// were not up, so nothing is said of it.
			name:      "an update whose deadline had not passed is still on its way",
			feed:      []feedRecord{update(50_000, "s1", 1)},
			line:      nil,
			readUntil: at(60_000),
			want: chainMeasured{
				UpdatesSeen: 1, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				UpdatesInFlight: 1,
			},
		},
		{
			// Only the updates sent during the load count towards the rate
			// and the latency: the ones before and after are the line
			// starting up and closing down.
			name: "updates outside the load are read and not judged",
			feed: []feedRecord{update(-5000, "s1", 1), update(30_000, "s2", 1), update(70_000, "s3", 1)},
			line: []lineRecord{
				state(-4900, "s1", 1, 1, open),
				state(30_200, "s2", 1, 1, open),
				state(70_900, "s3", 1, 1, open),
			},
			want: chainMeasured{
				UpdatesSeen: 3, UpdatesInWindow: 1, FeedRateShare: 1.0 / 60,
				StatesSeen: 3,
				LatencyMs:  latency{P50: 200, P95: 200, P99: 200, Worst: 200},
			},
		},
		{
			name: "a version of the line that does not count up is a regression",
			feed: nil,
			line: []lineRecord{
				state(1000, "s1", 1, 1, open),
				state(2000, "s1", 3, 2, open),
				state(3000, "s1", 3, 3, open),
				state(4000, "s1", 2, 4, open),
			},
			want: chainMeasured{
				StatesSeen: 4, VersionRegressions: 2,
				FirstProblem: "the selection s1 went from version 3 to 3",
			},
		},
		{
			// A tombstone forgets the selection: a line-service that starts
			// the versions over for a selection that comes back is right.
			name: "a version that starts over after a tombstone is no regression",
			feed: nil,
			line: []lineRecord{
				state(1000, "s1", 7, 1, open),
				tombstone(2000, "s1"),
				state(3000, "s1", 1, 2, open),
				state(4000, "s1", 2, 3, open),
			},
			want: chainMeasured{StatesSeen: 3, Tombstones: 1},
		},
		{
			name: "a feed that published nothing reaches none of its rate",
			feed: nil,
			line: nil,
			want: chainMeasured{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			readUntil := tt.readUntil
			if readUntil.IsZero() {
				readUntil = readToTheEnd
			}
			got := measureChain(tt.feed, tt.line, oneMinute, 1, readUntil)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("measureChain =\n%+v\nwant\n%+v", got, tt.want)
			}
		})
	}
}

// The view of the line is the last state of every selection the harness has
// read: what a bet is placed against, and what the catalog in Redis is
// compared with.
func TestLineView(t *testing.T) {
	view := newLineView()
	first := lineRecord{
		At: at(1000), Selection: "s1", Event: "e1", Market: "m1",
		Odds: "1.85", Status: open, Version: 1, FeedVersion: 1,
	}
	view.apply(first, at(1000))
	view.apply(lineRecord{
		At: at(2000), Selection: "s1", Event: "e1", Market: "m1",
		Odds: "2.10", Status: suspended, Version: 2, FeedVersion: 2,
	}, at(2000))
	view.apply(lineRecord{
		At: at(3000), Selection: "s2", Event: "e1", Market: "m1",
		Odds: "1.50", Status: open, Version: 1, FeedVersion: 1,
	}, at(3000))

	t.Run("the last state of a selection stands", func(t *testing.T) {
		if got := view.states["s1"]; got.Odds != "2.10" || got.Status != suspended || got.Version != 2 {
			t.Errorf("the state of s1 = %+v, want the odds 2.10, suspended, version 2", got)
		}
		if len(view.states) != 2 || len(view.ids) != 2 {
			t.Errorf("the view holds %d states and %d ids, want 2 and 2", len(view.states), len(view.ids))
		}
	})

	t.Run("a bet picks a selection of the view", func(t *testing.T) {
		picked := map[string]bool{}
		for range 100 {
			state, found := view.pick()
			if !found {
				t.Fatal("pick found nothing in a view of two selections")
			}
			picked[state.Selection] = true
		}
		if len(picked) != 2 {
			t.Errorf("100 picks found %v, want both selections", picked)
		}
	})

	t.Run("the statuses are counted", func(t *testing.T) {
		want := map[linev1.MarketStatus]int{open: 1, suspended: 1}
		if got := view.counted(); !reflect.DeepEqual(got, want) {
			t.Errorf("counted = %v, want %v", got, want)
		}
	})

	t.Run("a tombstone takes the selection out", func(t *testing.T) {
		view.apply(tombstone(4000, "s1"), at(4000))
		if _, found := view.states["s1"]; found {
			t.Error("s1 is still in the view after its tombstone")
		}
		if len(view.ids) != 1 || view.ids[0] != "s2" {
			t.Errorf("the ids of the view are %v, want only s2", view.ids)
		}
		// A tombstone of a selection the view never had changes nothing.
		view.apply(tombstone(5000, "s9"), at(5000))
		if len(view.states) != 1 {
			t.Errorf("the view holds %d states, want 1", len(view.states))
		}
	})

	t.Run("an empty view has nothing to bet on", func(t *testing.T) {
		empty := newLineView()
		if state, found := empty.pick(); found {
			t.Errorf("pick = %+v in an empty view, want nothing", state)
		}
	})
}

// The catalog the line asks for: its matches with their markets, the status
// of every market and its selections.
func TestCatalogOfTheView(t *testing.T) {
	tests := []struct {
		name    string
		records []lineRecord
		want    map[string]catalogMatch
	}{
		{
			name: "a market is open while one of its selections is",
			records: []lineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: open, Version: 1},
				{Selection: "s2", Event: "e1", Market: "m1", Status: suspended, Version: 1},
			},
			want: map[string]catalogMatch{"e1": {"m1": {Status: open, Selections: []string{"s1", "s2"}}}},
		},
		{
			name: "a market is suspended when none of its selections is open",
			records: []lineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: suspended, Version: 1},
				{Selection: "s2", Event: "e1", Market: "m1", Status: suspended, Version: 1},
			},
			want: map[string]catalogMatch{"e1": {"m1": {Status: suspended, Selections: []string{"s1", "s2"}}}},
		},
		{
			name: "a market whose result came is closed",
			records: []lineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: closed, Version: 2},
				{Selection: "s2", Event: "e1", Market: "m1", Status: open, Version: 1},
			},
			want: map[string]catalogMatch{"e1": {"m1": {Status: closed, Selections: []string{"s1", "s2"}}}},
		},
		{
			name: "the markets of a match and the matches of the line stand apart",
			records: []lineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: open, Version: 1},
				{Selection: "s2", Event: "e1", Market: "m2", Status: suspended, Version: 1},
				{Selection: "s3", Event: "e2", Market: "m1", Status: open, Version: 1},
			},
			want: map[string]catalogMatch{
				"e1": {
					"m1": {Status: open, Selections: []string{"s1"}},
					"m2": {Status: suspended, Selections: []string{"s2"}},
				},
				"e2": {"m1": {Status: open, Selections: []string{"s3"}}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			view := newLineView()
			for _, record := range tt.records {
				view.apply(record, at(1000))
			}
			if got := view.catalog(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("catalog = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// RM-0006: at the end of a run the catalog in Redis must hold the line, down
// to the status of every market and the set of its selections.
func TestCompareCatalogs(t *testing.T) {
	line := map[string]catalogMatch{
		"e1": {
			"m1": {Status: open, Selections: []string{"s1", "s2"}},
			"m2": {Status: closed, Selections: []string{"s3"}},
		},
		"e2": {"m1": {Status: suspended, Selections: []string{"s4"}}},
	}
	// inRedis is the line with one entry changed by change.
	inRedis := func(change func(map[string]catalogMatch)) map[string]catalogMatch {
		copied := map[string]catalogMatch{}
		for id, match := range line {
			markets := catalogMatch{}
			for marketID, market := range match {
				markets[marketID] = catalogMarket{Status: market.Status, Selections: slices.Clone(market.Selections)}
			}
			copied[id] = markets
		}
		change(copied)
		return copied
	}

	tests := []struct {
		name string
		got  map[string]catalogMatch
		want string
	}{
		{name: "the catalog holds the line", got: inRedis(func(map[string]catalogMatch) {})},
		{
			name: "a match is missing",
			got:  inRedis(func(c map[string]catalogMatch) { delete(c, "e2") }),
			want: "the catalog has no match e2",
		},
		{
			name: "a match is there and the line does not have it",
			got: inRedis(func(c map[string]catalogMatch) {
				c["e9"] = catalogMatch{"m1": {Status: open, Selections: []string{"s9"}}}
			}),
			want: "the catalog has the match e9, which the line does not",
		},
		{
			name: "a market is missing",
			got:  inRedis(func(c map[string]catalogMatch) { delete(c["e1"], "m2") }),
			want: "the catalog has no market m2 of the match e1",
		},
		{
			name: "a market is there and the line does not have it",
			got: inRedis(func(c map[string]catalogMatch) {
				c["e1"]["m9"] = catalogMarket{Status: open, Selections: []string{"s9"}}
			}),
			want: "the catalog has the market m9 of the match e1, which the line does not",
		},
		{
			name: "a status differs",
			got: inRedis(func(c map[string]catalogMatch) {
				c["e2"]["m1"] = catalogMarket{Status: open, Selections: []string{"s4"}}
			}),
			want: "the market m1 of the match e2 is MARKET_STATUS_OPEN in the catalog and MARKET_STATUS_SUSPENDED in the line",
		},
		{
			name: "a set of selections differs",
			got: inRedis(func(c map[string]catalogMatch) {
				c["e1"]["m1"] = catalogMarket{Status: open, Selections: []string{"s1"}}
			}),
			want: "the market m1 of the match e1 has the selections s1 in the catalog and s1, s2 in the line",
		},
		{
			name: "an empty catalog is every match missing",
			got:  map[string]catalogMatch{},
			want: "the catalog has no match e1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := compareCatalogs(line, tt.got)
			if tt.want == "" {
				if len(got) != 0 {
					t.Errorf("compareCatalogs = %v, want no mismatch", got)
				}
				return
			}
			if len(got) == 0 || got[0] != tt.want {
				t.Errorf("compareCatalogs = %v, want it to begin with %q", got, tt.want)
			}
		})
	}

	t.Run("an empty line and an empty catalog agree", func(t *testing.T) {
		if got := compareCatalogs(map[string]catalogMatch{}, map[string]catalogMatch{}); len(got) != 0 {
			t.Errorf("compareCatalogs = %v, want no mismatch", got)
		}
	})
}

// The catalog follows the line by up to one sync, so a match the harness has
// just read a message about is left out of the comparison on both sides.
func TestMatchesStillSettlingAreNotCompared(t *testing.T) {
	view := newLineView()
	now := at(100_000)
	// e1 changed three seconds ago, e2 a moment ago.
	view.apply(lineRecord{Selection: "s1", Event: "e1", Market: "m1", Status: open, Version: 1}, now.Add(-3*time.Second))
	view.apply(lineRecord{Selection: "s2", Event: "e2", Market: "m1", Status: open, Version: 1}, now.Add(-100*time.Millisecond))

	settling := view.settling(now, 2*time.Second)
	if want := map[string]bool{"e2": true}; !reflect.DeepEqual(settling, want) {
		t.Fatalf("settling = %v, want %v", settling, want)
	}
	wanted := settled(view.catalog(), settling)
	if len(wanted) != 1 || wanted["e1"] == nil {
		t.Fatalf("the matches to judge are %v, want only e1", wanted)
	}
	// Redis holds e1 as the line has it and e2 not at all: the match that is
	// still settling is no mismatch.
	ofRedis := map[string]catalogMatch{"e1": {"m1": {Status: open, Selections: []string{"s1"}}}}
	if got := compareCatalogs(wanted, settled(ofRedis, settling)); len(got) != 0 {
		t.Errorf("compareCatalogs = %v, want no mismatch while e2 is settling", got)
	}

	// A match removed from the line a moment ago is settling as well: its
	// entry is still in Redis until the next sync.
	view.apply(tombstone(100_000, "s2"), now)
	settling = view.settling(now, 2*time.Second)
	withEntry := map[string]catalogMatch{
		"e1": {"m1": {Status: open, Selections: []string{"s1"}}},
		"e2": {"m1": {Status: open, Selections: []string{"s2"}}},
	}
	if got := compareCatalogs(settled(view.catalog(), settling), settled(withEntry, settling)); len(got) != 0 {
		t.Errorf("compareCatalogs = %v, want no mismatch while the match that left is settling", got)
	}
	// Once it has settled, the entry Redis kept is a mismatch.
	later := now.Add(3 * time.Second)
	settled := view.settling(later, 2*time.Second)
	if got := compareCatalogs(view.catalog(), withEntry); len(settled) != 0 || len(got) != 1 ||
		!strings.Contains(got[0], "the catalog has the match e2") {
		t.Errorf("compareCatalogs = %v (settling %v), want the entry of e2 named", got, settled)
	}
}

// chainRecord is a message of one of the two topics as its sender writes it:
// the key, the timestamp and the header event-type.
func chainRecord(t *testing.T, topic, key string, millis int, event proto.Message) *kgo.Record {
	t.Helper()
	record := &kgo.Record{Topic: topic, Key: []byte(key), Timestamp: at(millis)}
	if event == nil {
		// A tombstone: the type of a state, and no value.
		record.Headers = []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineUpdatedType)}}
		return record
	}
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	record.Value = value
	record.Headers = []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(event.ProtoReflect().Descriptor().FullName())}}
	return record
}

// The harness reads the two topics as the services write them: the odds of
// the feed with the version it numbers them by, the states of the line with
// their odds, status and versions, and the tombstones that take a selection
// out. A message of another type is not the chain's and is skipped.
func TestTheReaderOfTheTwoTopics(t *testing.T) {
	watch := &lineWatch{view: newLineView()}
	watch.note(chainRecord(t, feedTopic, "e1", 1000, &feedv1.OddsReceived{
		Envelope: &commonv1.Envelope{EventId: "one", EntityVersion: 4},
		EventId:  "e1", MarketId: "m1", SelectionId: "s1", RawOdds: "2.00",
	}), at(1000))
	watch.note(chainRecord(t, lineTopic, "s1", 1100, &linev1.LineUpdated{
		Envelope: &commonv1.Envelope{EventId: "two", EntityVersion: 9},
		EventId:  "e1", MarketId: "m1", SelectionId: "s1", Odds: "1.90",
		MarketStatus: suspended, FeedVersion: 4,
	}), at(1100))
	// A message of another type on either topic is not the chain's.
	watch.note(chainRecord(t, feedTopic, "e1", 1200, &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: "three", EntityVersion: 1}, EventId: "e1", MarketId: "m1",
	}), at(1200))
	watch.note(chainRecord(t, lineTopic, "s1", 1300, nil), at(1300))

	feed, line, undecodable := watch.records()
	wantFeed := []feedRecord{{At: at(1000), Selection: "s1", FeedVersion: 4}}
	wantLine := []lineRecord{
		{
			At: at(1100), Selection: "s1", Event: "e1", Market: "m1",
			Odds: "1.90", Status: suspended, Version: 9, FeedVersion: 4,
		},
		{At: at(1300), Selection: "s1", Tombstone: true},
	}
	if !reflect.DeepEqual(feed, wantFeed) {
		t.Errorf("the records of %s = %+v, want %+v", feedTopic, feed, wantFeed)
	}
	if !reflect.DeepEqual(line, wantLine) {
		t.Errorf("the records of %s = %+v, want %+v", lineTopic, line, wantLine)
	}
	if undecodable != 0 {
		t.Errorf("%d messages could not be read, want none", undecodable)
	}
	// The state and its tombstone leave the view empty.
	if got := watch.selections(); got != 0 {
		t.Errorf("the view holds %d selections after the tombstone, want none", got)
	}

	t.Run("a message that is no event of its type is counted", func(t *testing.T) {
		broken := &kgo.Record{
			Topic: lineTopic, Key: []byte("s1"), Timestamp: at(1400), Value: []byte("not a LineUpdated"),
			Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineUpdatedType)}},
		}
		watch.note(broken, at(1400))
		if _, _, undecodable := watch.records(); undecodable != 1 {
			t.Errorf("%d messages could not be read, want 1", undecodable)
		}
	})
}
