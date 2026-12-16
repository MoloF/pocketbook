package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The topics the service writes the events of the bets and of the balances
// to (MEC-KAFKA).
const (
	betsTopic   = "bet.events"
	walletTopic = "wallet.events"
)

// eventsDrain is how long the events of the last bets are waited for once
// the load has ended.
const eventsDrain = 30 * time.Second

// eventWatch reads bet.events and wallet.events while the bets run, as
// settlement-service and realtime-service will: every event of the brand of
// the run is noted. An event of another brand is one an earlier run left in
// the topic.
//
// An event may come twice, which the consumers drop by its event_id: the
// harness counts the effects of an event, not its deliveries. A bet has one
// effect, BetAccepted, and an operation of the ledger one, BalanceChanged:
// a second event_id for either is a duplicate effect.
type eventWatch struct {
	client *kgo.Client
	brand  string

	mu sync.Mutex
	// betAccepted has, by bet_id, the event_ids of its BetAccepted and
	// when the first one came.
	betAccepted map[string]arrived
	// balances has, by the operation of the ledger, the event_ids of its
	// BalanceChanged and its reason.
	balances map[string]arrived
	reasons  map[string]walletv1.BalanceChangeReason
	// applied are the BetSettlementApplied of the bets of the run, in the
	// order of their partitions, and settled the bets that have one.
	applied []appliedRecord
	settled map[string]bool
	// undecodable counts the messages of the two topics that are no event
	// the harness can read.
	undecodable int
}

type arrived struct {
	eventIDs map[string]bool
	first    time.Time
}

// startEventWatch begins to read both topics from their ends as they are
// now: the events of the run come after. It reads in a goroutine of its own
// until stop.
func startEventWatch(ctx context.Context, broker, brand string) (*eventWatch, error) {
	ends, err := endsOf(ctx, broker, betsTopic, walletTopic)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumePartitions(ends))
	if err != nil {
		return nil, fmt.Errorf("the reader of the events: %w", err)
	}
	return &eventWatch{
		client:      client,
		brand:       brand,
		betAccepted: map[string]arrived{},
		balances:    map[string]arrived{},
		reasons:     map[string]walletv1.BalanceChangeReason{},
		settled:     map[string]bool{},
	}, nil
}

// endsOf returns the ends of the partitions of the topics, as offsets to
// start reading at.
func endsOf(ctx context.Context, broker string, topics ...string) (map[string]map[int32]kgo.Offset, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return nil, err
	}
	defer client.Close()
	listCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	ends, err := kadm.NewClient(client).ListEndOffsets(listCtx, topics...)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("the ends of %v: %w", topics, err)
	}
	offsets := map[string]map[int32]kgo.Offset{}
	ends.Each(func(end kadm.ListedOffset) {
		if offsets[end.Topic] == nil {
			offsets[end.Topic] = map[int32]kgo.Offset{}
		}
		offsets[end.Topic][end.Partition] = kgo.NewOffset().At(end.Offset)
	})
	for _, topic := range topics {
		if len(offsets[topic]) == 0 {
			return nil, fmt.Errorf("the topic %s has no partitions: `make up` declares it", topic)
		}
	}
	return offsets, nil
}

// run reads until ctx is cancelled.
func (w *eventWatch) run(ctx context.Context) {
	for {
		fetches := w.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachRecord(func(record *kgo.Record) { w.note(record, time.Now()) })
	}
}

// note takes one message of the topics.
func (w *eventWatch) note(record *kgo.Record, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch eventType := headerValue(record, kafkax.HeaderEventType); eventType {
	case "pocketbook.bet.v1.BetAccepted":
		event := &betv1.BetAccepted{}
		if proto.Unmarshal(record.Value, event) != nil {
			w.undecodable++
			return
		}
		if event.GetEnvelope().GetBrandId() == w.brand {
			noteArrival(w.betAccepted, event.GetBetId(), event.GetEnvelope().GetEventId(), at)
		}
	case "pocketbook.bet.v1.BetSettlementApplied":
		event := &betv1.BetSettlementApplied{}
		if proto.Unmarshal(record.Value, event) != nil {
			w.undecodable++
			return
		}
		if event.GetEnvelope().GetBrandId() == w.brand {
			w.applied = append(w.applied, appliedRecord{At: record.Timestamp, Bet: event.GetBetId(), ResultVersion: event.GetResultVersion(), Manual: event.GetManual()})
			w.settled[event.GetBetId()] = true
		}
	case "pocketbook.wallet.v1.BalanceChanged":
		event := &walletv1.BalanceChanged{}
		if proto.Unmarshal(record.Value, event) != nil {
			w.undecodable++
			return
		}
		if event.GetEnvelope().GetBrandId() == w.brand {
			noteArrival(w.balances, event.GetLedgerTxId(), event.GetEnvelope().GetEventId(), at)
			w.reasons[event.GetLedgerTxId()] = event.GetReason()
		}
	}
}

func noteArrival(of map[string]arrived, id, eventID string, at time.Time) {
	seen, found := of[id]
	if !found {
		seen = arrived{eventIDs: map[string]bool{}, first: at}
	}
	seen.eventIDs[eventID] = true
	of[id] = seen
}

func headerValue(record *kgo.Record, name string) string {
	for _, h := range record.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}

// appliedSoFar returns the BetSettlementApplied the harness has read so far.
func (w *eventWatch) appliedSoFar() []appliedRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.applied)
}

// isSettled reports whether a settlement of the bet has been applied.
func (w *eventWatch) isSettled(betID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.settled[betID]
}

// stop ends the reading; run has returned by then.
func (w *eventWatch) stop() {
	w.client.Close()
}

// eventsVerdict is what the events of a run came to.
type eventsVerdict struct {
	// lost counts the effects that did not arrive: a bet without its
	// BetAccepted, and the holds and deposits without a BalanceChanged.
	lost int
	// duplicates counts the effects beyond the first: a second event_id
	// for a bet or for an operation of the ledger, and a BetAccepted of a
	// bet the run never got accepted.
	duplicates   int
	firstProblem string
	// latencies has, for every bet, the time from the answer to its
	// BetAccepted.
	latencies []time.Duration
}

// judge compares the events with the bets accepted and the deposits made.
func (w *eventWatch) judge(accepted map[string]time.Time, deposits int) eventsVerdict {
	w.mu.Lock()
	defer w.mu.Unlock()
	var verdict eventsVerdict
	problem := func(format string, args ...any) {
		if verdict.firstProblem == "" {
			verdict.firstProblem = fmt.Sprintf(format, args...)
		}
	}
	for betID, answered := range accepted {
		seen, found := w.betAccepted[betID]
		if !found {
			verdict.lost++
			problem("no BetAccepted of the bet %s", betID)
			continue
		}
		verdict.latencies = append(verdict.latencies, max(seen.first.Sub(answered), 0))
	}
	for betID, seen := range w.betAccepted {
		if _, ours := accepted[betID]; !ours {
			verdict.duplicates++
			problem("a BetAccepted of the bet %s, which the run never got accepted", betID)
		}
		if extra := len(seen.eventIDs) - 1; extra > 0 {
			verdict.duplicates += extra
			problem("%d BetAccepted with different event_ids for the bet %s", len(seen.eventIDs), betID)
		}
	}
	holds, topUps := 0, 0
	for txID, seen := range w.balances {
		switch w.reasons[txID] {
		case walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_ACCEPTED:
			holds++
		case walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_DEPOSIT:
			topUps++
		}
		if extra := len(seen.eventIDs) - 1; extra > 0 {
			verdict.duplicates += extra
			problem("%d BalanceChanged with different event_ids for the operation %s", len(seen.eventIDs), txID)
		}
	}
	if missing := len(accepted) - holds; missing > 0 {
		verdict.lost += missing
		problem("%d BalanceChanged of the holds of %d bets", holds, len(accepted))
	}
	if missing := deposits - topUps; missing > 0 {
		verdict.lost += missing
		problem("%d BalanceChanged of %d deposits", topUps, deposits)
	}
	if w.undecodable > 0 {
		problem("%d messages of %s and %s that are no event", w.undecodable, betsTopic, walletTopic)
	}
	return verdict
}

// drain waits until every bet accepted has its BetAccepted and every hold
// and deposit its BalanceChanged, at most eventsDrain. An error means ctx
// ended first.
func (w *eventWatch) drain(ctx context.Context, accepted map[string]time.Time, deposits int) error {
	limit := time.NewTimer(eventsDrain)
	defer limit.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		if verdict := w.judge(accepted, deposits); verdict.lost == 0 {
			return nil
		}
		select {
		case <-tick.C:
		case <-limit.C:
			return nil
		case <-ctx.Done():
			return errors.New("interrupted while the last events were on their way")
		}
	}
}
