package line

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// The line's statuses and match states beside the contract's, one table
// each, read both ways: a value added here reaches line.odds and the
// catalog alike.
var (
	marketStatuses = map[Status]linev1.MarketStatus{
		Open:      linev1.MarketStatus_MARKET_STATUS_OPEN,
		Suspended: linev1.MarketStatus_MARKET_STATUS_SUSPENDED,
		Closed:    linev1.MarketStatus_MARKET_STATUS_CLOSED,
	}
	eventStates = map[MatchState]commonv1.EventState{
		Prematch: commonv1.EventState_EVENT_STATE_PREMATCH,
		Live:     commonv1.EventState_EVENT_STATE_LIVE,
		Finished: commonv1.EventState_EVENT_STATE_FINISHED,
	}
)

// MarketStatus is the contract's value of the status.
func (s Status) MarketStatus() linev1.MarketStatus {
	return marketStatuses[s]
}

// EventState is the contract's value of the state; unspecified for a match
// the feed has not described.
func (s MatchState) EventState() commonv1.EventState {
	return eventStates[s]
}

// statusOf reads a contract's market status; known is false for one the
// line does not have.
func statusOf(contract linev1.MarketStatus) (s Status, known bool) {
	return keyOf(marketStatuses, contract)
}

// matchStateOf reads a contract's match state; known is false for one the
// line does not have.
func matchStateOf(contract commonv1.EventState) (s MatchState, known bool) {
	return keyOf(eventStates, contract)
}

// keyOf returns the key under which m holds the value.
func keyOf[K, V comparable](m map[K]V, value V) (K, bool) {
	for k, v := range m {
		if v == value {
			return k, true
		}
	}
	var zero K
	return zero, false
}

// odds is an update of the feed as the line reads it.
type odds struct {
	event       ids.MatchID
	market      ids.MarketID
	selection   ids.SelectionID
	feedVersion int64
	sent        time.Time
	raw         decimal.Decimal
}

// readOdds reads an update of the feed: the ids are UUIDs, the version is 1
// or more, the feed says when it sent it, and the raw odds are a number
// above 1.
func readOdds(update *feedv1.OddsReceived) (odds, error) {
	eventID, err := parseID("event_id", update.GetEventId())
	if err != nil {
		return odds{}, err
	}
	marketID, err := parseID("market_id", update.GetMarketId())
	if err != nil {
		return odds{}, err
	}
	selectionID, err := parseID("selection_id", update.GetSelectionId())
	if err != nil {
		return odds{}, err
	}
	o := odds{
		event:       ids.MatchID{UUID: eventID},
		market:      ids.MarketID{UUID: marketID},
		selection:   ids.SelectionID{UUID: selectionID},
		feedVersion: update.GetEnvelope().GetEntityVersion(),
	}
	if o.feedVersion < 1 {
		return odds{}, fmt.Errorf("%w: the odds of the selection %s have the version %d, versions start at 1", ErrInvalid, o.selection, o.feedVersion)
	}
	sent := update.GetEnvelope().GetOccurredAt()
	if sent == nil {
		return odds{}, fmt.Errorf("%w: the odds of the selection %s do not say when the feed sent them", ErrInvalid, o.selection)
	}
	o.sent = sent.AsTime()
	if o.raw, err = parseRawOdds(update.GetRawOdds()); err != nil {
		return odds{}, fmt.Errorf("%w: the selection %s: %w", ErrInvalid, o.selection, err)
	}
	return o, nil
}

// readResult reads a result of the feed: the market it closes.
func readResult(result *feedv1.ResultReported) (marketKey, error) {
	eventID, err := parseID("event_id", result.GetEventId())
	if err != nil {
		return marketKey{}, err
	}
	marketID, err := parseID("market_id", result.GetMarketId())
	if err != nil {
		return marketKey{}, err
	}
	if version := result.GetEnvelope().GetEntityVersion(); version < 1 {
		return marketKey{}, fmt.Errorf("%w: the result of the market %s has the version %d, versions start at 1", ErrInvalid, marketID, version)
	}
	return marketKey{ids.MatchID{UUID: eventID}, ids.MarketID{UUID: marketID}}, nil
}

// readState reads a selection's state out of its event of line.odds, and
// when line-service wrote it: zero when the envelope does not say.
func readState(update *linev1.LineUpdated) (State, time.Time, error) {
	selectionID, err := parseID("selection_id", update.GetSelectionId())
	if err != nil {
		return State{}, time.Time{}, err
	}
	eventID, err := parseID("event_id", update.GetEventId())
	if err != nil {
		return State{}, time.Time{}, err
	}
	marketID, err := parseID("market_id", update.GetMarketId())
	if err != nil {
		return State{}, time.Time{}, err
	}
	version := update.GetEnvelope().GetEntityVersion()
	if version < 1 {
		return State{}, time.Time{}, fmt.Errorf("%w: the selection %s has the version %d in line.odds", ErrInvalid, selectionID, version)
	}
	status, known := statusOf(update.GetMarketStatus())
	if !known {
		return State{}, time.Time{}, fmt.Errorf("%w: the selection %s has the status %s in line.odds", ErrInvalid, selectionID, update.GetMarketStatus())
	}
	return State{
		Selection:   ids.SelectionID{UUID: selectionID},
		Event:       ids.MatchID{UUID: eventID},
		Market:      ids.MarketID{UUID: marketID},
		Odds:        update.GetOdds(),
		Status:      status,
		Version:     version,
		FeedVersion: update.GetFeedVersion(),
	}, timeOf(update.GetEnvelope().GetOccurredAt()), nil
}

// readDescription reads a description of the feed: the ids are UUIDs, the
// version is 1 or more, the feed says when it sent it, and the state is one
// of the three.
func readDescription(update *feedv1.EventDescribed) (ids.MatchID, *description, error) {
	parsed, err := parseID("event_id", update.GetEventId())
	if err != nil {
		return ids.MatchID{}, nil, err
	}
	eventID := ids.MatchID{UUID: parsed}
	version := update.GetEnvelope().GetEntityVersion()
	if version < 1 {
		return ids.MatchID{}, nil, fmt.Errorf("%w: the description of the match %s has the version %d, versions start at 1", ErrInvalid, eventID, version)
	}
	written := update.GetEnvelope().GetOccurredAt()
	if written == nil {
		return ids.MatchID{}, nil, fmt.Errorf("%w: the description of the match %s does not say when the feed sent it", ErrInvalid, eventID)
	}
	state, known := matchStateOf(update.GetState())
	if !known {
		return ids.MatchID{}, nil, fmt.Errorf("%w: the match %s is described in the state %s", ErrInvalid, eventID, update.GetState())
	}
	d := &description{
		version: version,
		written: written.AsTime(),
		match: Match{
			Sport:     update.GetSport(),
			League:    update.GetLeague(),
			HomeTeam:  update.GetHomeTeam(),
			AwayTeam:  update.GetAwayTeam(),
			StartsAt:  timeOf(update.GetStartsAt()),
			State:     state,
			Period:    update.GetPeriod(),
			Minute:    update.GetMinute(),
			HomeScore: update.GetHomeScore(),
			AwayScore: update.GetAwayScore(),
		},
		markets:    make(map[ids.MarketID]Kind, len(update.GetMarkets())),
		selections: map[ids.SelectionID]selectionKind{},
	}
	for _, market := range update.GetMarkets() {
		if err := d.readMarket(market); err != nil {
			return ids.MatchID{}, nil, err
		}
	}
	return eventID, d, nil
}

// readMarket keeps the kinds of a described market and of its selections.
func (d *description) readMarket(market *feedv1.EventDescribed_Market) error {
	parsed, err := parseID("market_id", market.GetMarketId())
	if err != nil {
		return err
	}
	marketID := ids.MarketID{UUID: parsed}
	d.markets[marketID] = Kind{Name: market.GetKind(), Parameter: market.GetParameter()}
	for _, s := range market.GetSelections() {
		selectionID, err := parseID("selection_id", s.GetSelectionId())
		if err != nil {
			return err
		}
		d.selections[ids.SelectionID{UUID: selectionID}] = selectionKind{Kind: Kind{Name: s.GetKind(), Parameter: s.GetParameter()}, market: marketID}
	}
	return nil
}

// timeOf is a contract's time, zero when the message carries none.
func timeOf(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

func parseID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: %s %q is not a UUID", ErrInvalid, field, value)
	}
	return id, nil
}
