package measure

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The topics of the chain: feed-simulator writes the odds of the feed,
// line-service the line.
const (
	FeedTopic = "feed.odds"
	LineTopic = "line.odds"
)

// The event types the harness reads out of the two topics, as their senders
// write them in the header event-type; the tombstones of line.odds carry the
// type of a state as well. They are taken from the contracts, so a message
// renamed there does not leave the harness reading nothing.
var (
	oddsReceivedType   = string((&feedv1.OddsReceived{}).ProtoReflect().Descriptor().FullName())
	resultReportedType = string((&feedv1.ResultReported{}).ProtoReflect().Descriptor().FullName())
	lineUpdatedType    = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())
)

// LineWatch reads feed.odds, feed.results and line.odds from their ends as
// they were when it started, without a consumer group: what it reads is the
// chain of this run and nothing an earlier one left. It keeps every record
// for the measurements and the last state of every selection as the view the
// bets are placed against.
type LineWatch struct {
	client *kgo.Client

	mu     sync.Mutex
	feed   []FeedRecord
	states []LineRecord
	view   *lineView
	// results are the versions of the results of the markets: what the
	// bets of the run are settled by.
	results []ResultRecord
	// undecodable counts the messages of the two topics that are no event
	// the harness can read.
	undecodable int
}

// StartLineWatch notes the ends of the two topics and begins to read from
// them. Run does the reading, until Stop.
func StartLineWatch(ctx context.Context, broker string) (*LineWatch, error) {
	ends, err := EndsOf(ctx, broker, FeedTopic, ResultsTopic, LineTopic)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumePartitions(ends))
	if err != nil {
		return nil, fmt.Errorf("the reader of the chain: %w", err)
	}
	return &LineWatch{client: client, view: newLineView()}, nil
}

// Run reads until ctx is cancelled.
func (w *LineWatch) Run(ctx context.Context) {
	for {
		fetches := w.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachRecord(func(record *kgo.Record) { w.note(record, time.Now()) })
	}
}

// note takes one message of the two topics. at is when the harness read it,
// by its own clock; the timestamp of the message is what the measurements
// use.
func (w *LineWatch) note(record *kgo.Record, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch record.Topic {
	case FeedTopic:
		if HeaderValue(record, kafkax.HeaderEventType) != oddsReceivedType {
			return
		}
		event := &feedv1.OddsReceived{}
		if proto.Unmarshal(record.Value, event) != nil {
			w.undecodable++
			return
		}
		w.feed = append(w.feed, FeedRecord{
			At:          record.Timestamp,
			Market:      event.GetMarketId(),
			Selection:   event.GetSelectionId(),
			FeedVersion: event.GetEnvelope().GetEntityVersion(),
		})
	case ResultsTopic:
		if HeaderValue(record, kafkax.HeaderEventType) != resultReportedType {
			return
		}
		event := &feedv1.ResultReported{}
		if proto.Unmarshal(record.Value, event) != nil {
			w.undecodable++
			return
		}
		result := ResultRecord{
			At:       record.Timestamp,
			Market:   event.GetMarketId(),
			Version:  event.GetEnvelope().GetEntityVersion(),
			Outcomes: map[string]commonv1.Outcome{},
		}
		for _, selection := range event.GetResults() {
			result.Outcomes[selection.GetSelectionId()] = selection.GetOutcome()
		}
		w.results = append(w.results, result)
	case LineTopic:
		if HeaderValue(record, kafkax.HeaderEventType) != lineUpdatedType {
			return
		}
		// A selection that has left the line is a tombstone: the key of the
		// selection, this event type and no value.
		if len(record.Value) == 0 {
			rec := LineRecord{At: record.Timestamp, Selection: string(record.Key), Tombstone: true}
			w.states = append(w.states, rec)
			w.view.apply(rec, at)
			return
		}
		event := &linev1.LineUpdated{}
		if proto.Unmarshal(record.Value, event) != nil {
			w.undecodable++
			return
		}
		rec := LineRecord{
			At:          record.Timestamp,
			Selection:   event.GetSelectionId(),
			Event:       event.GetEventId(),
			Market:      event.GetMarketId(),
			Odds:        event.GetOdds(),
			Status:      event.GetMarketStatus(),
			Version:     event.GetEnvelope().GetEntityVersion(),
			FeedVersion: event.GetFeedVersion(),
		}
		w.states = append(w.states, rec)
		w.view.apply(rec, at)
	}
}

// Stop ends the reading; Run has returned by then.
func (w *LineWatch) Stop() {
	w.client.Close()
}

// Apply notes rec as read at seen, as the reader does for each line.odds
// message. A zero LineWatch takes records this way without a broker: the
// tests of the packages that read a watch feed it so.
func (w *LineWatch) Apply(rec LineRecord, seen time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.view == nil {
		w.view = newLineView()
	}
	w.view.apply(rec, seen)
}

// Pick returns a selection of the view, whatever its status; found is false
// while the view is empty.
func (w *LineWatch) Pick() (LineState, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.view.pick()
}

// counted is how many selections the view holds with each status.
func (w *LineWatch) counted() map[linev1.MarketStatus]int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.view.counted()
}

// Selections is how many selections the view holds.
func (w *LineWatch) Selections() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.view.states)
}

// CatalogOfTheLine is the catalog the line asks for at the moment now, and
// the matches left out of it because the harness has just read a message
// about them: the sync of the catalog that carries it may still be to come.
func (w *LineWatch) CatalogOfTheLine(now time.Time, settleFor time.Duration) (wanted map[string]CatalogMatch, settling map[string]bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	settling = w.view.settling(now, settleFor)
	return Settled(w.view.catalog(), settling), settling
}

// SomeTopics returns, picked at random from the view, up to events event
// topics and markets market topics for a realtime-service client to
// subscribe to.
func (w *LineWatch) SomeTopics(events, markets int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var topics []string
	seen := map[string]bool{}
	for _, i := range rand.Perm(len(w.view.ids)) {
		if events == 0 && markets == 0 {
			break
		}
		state := w.view.states[w.view.ids[i]]
		if event := "event:" + state.Event; events > 0 && !seen[event] {
			seen[event] = true
			topics = append(topics, event)
			events--
		} else if market := "market:" + state.Market; markets > 0 && !seen[market] {
			seen[market] = true
			topics = append(topics, market)
			markets--
		}
	}
	return topics
}

// ProbeTopics returns up to n topics of the view, the events first: those
// have the largest snapshots.
func (w *LineWatch) ProbeTopics(n int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var events, markets []string
	seen := map[string]bool{}
	for _, id := range w.view.ids {
		state := w.view.states[id]
		for _, topic := range []string{"event:" + state.Event, "market:" + state.Market} {
			if seen[topic] {
				continue
			}
			seen[topic] = true
			if strings.HasPrefix(topic, "event:") {
				events = append(events, topic)
			} else {
				markets = append(markets, topic)
			}
		}
	}
	topics := append(events, markets...)
	return topics[:min(n, len(topics))]
}

// ResultsSoFar returns the versions of the results the harness has read so
// far.
func (w *LineWatch) ResultsSoFar() []ResultRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.results)
}

// Records returns what the harness has read of the two topics so far, and
// the number of messages it could not read.
func (w *LineWatch) Records() (feed []FeedRecord, states []LineRecord, undecodable int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.feed), slices.Clone(w.states), w.undecodable
}

// WaitForTheLine returns once the view holds a selection that is OPEN: a bet
// needs one. An error means the limit or ctx ran out first.
func (w *LineWatch) WaitForTheLine(ctx context.Context, limit time.Duration) error {
	return harness.Until(ctx, limit, func() bool {
		return w.counted()[linev1.MarketStatus_MARKET_STATUS_OPEN] > 0
	}, func() error {
		return fmt.Errorf("no selection of the line is open %s after feed-simulator started: the harness read %s and %s", limit, FeedTopic, LineTopic)
	})
}

// WaitForTheMarketsToClose returns once no selection of the view is OPEN or
// SUSPENDED: feed-simulator has published the results of every market it
// kept live, and line-service has closed them. An error means the limit or
// ctx ran out first.
func (w *LineWatch) WaitForTheMarketsToClose(ctx context.Context, limit time.Duration) error {
	return harness.Until(ctx, limit, func() bool {
		counted := w.counted()
		return counted[linev1.MarketStatus_MARKET_STATUS_OPEN]+counted[linev1.MarketStatus_MARKET_STATUS_SUSPENDED] == 0
	}, func() error {
		counted := w.counted()
		// A run that was cut short leaves its selections in the line, and
		// the feed of this run knows nothing about them: line-service
		// suspends them and no result ever closes them. `make down` and
		// `make up` give the next run a clean topic.
		return fmt.Errorf("%d selections of the line are still open and %d suspended %s after feed-simulator stopped;"+
			" a stand an earlier run left dirty keeps selections no feed closes",
			counted[linev1.MarketStatus_MARKET_STATUS_OPEN], counted[linev1.MarketStatus_MARKET_STATUS_SUSPENDED], limit)
	})
}
