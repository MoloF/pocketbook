package settle

import (
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// Result is one version of a market's result: the outcome of each selection
// it names.
type Result struct {
	EventID    ids.EventID
	MatchID    ids.MatchID
	MarketID   ids.MarketID
	Version    int64
	Selections map[ids.SelectionID]Outcome
}

// ReadResult reads a ResultReported; what cannot be read is ErrInvalid.
func ReadResult(event *feedv1.ResultReported) (Result, error) {
	eventID, ok := parseID(event.GetEnvelope().GetEventId())
	if !ok {
		return Result{}, invalid("event_id %q of the envelope is not a UUID", event.GetEnvelope().GetEventId())
	}
	matchID, ok := parseID(event.GetEventId())
	if !ok {
		return Result{}, invalid("the match %q is not a UUID", event.GetEventId())
	}
	marketID, ok := parseID(event.GetMarketId())
	if !ok {
		return Result{}, invalid("the market %q is not a UUID", event.GetMarketId())
	}
	res := Result{
		EventID:  ids.EventID{UUID: eventID},
		MatchID:  ids.MatchID{UUID: matchID},
		MarketID: ids.MarketID{UUID: marketID},
		Version:  event.GetEnvelope().GetEntityVersion(),
	}
	if res.Version < 1 {
		return Result{}, invalid("the result of the market %s has version %d, versions start at 1", res.MarketID, res.Version)
	}
	var err error
	if res.Selections, err = readSelections(res.MarketID, event.GetResults()); err != nil {
		return Result{}, err
	}
	return res, nil
}

func readSelections(marketID ids.MarketID, results []*feedv1.ResultReported_SelectionResult) (map[ids.SelectionID]Outcome, error) {
	if len(results) == 0 {
		return nil, invalid("the result of the market %s names no selection", marketID)
	}
	selections := make(map[ids.SelectionID]Outcome, len(results))
	for _, s := range results {
		parsed, ok := parseID(s.GetSelectionId())
		if !ok {
			return nil, invalid("the selection %q of the market %s is not a UUID", s.GetSelectionId(), marketID)
		}
		id := ids.SelectionID{UUID: parsed}
		o, known := outcomeOf(s.GetOutcome())
		if !known {
			return nil, invalid("the selection %s of the market %s has the outcome %s", id, marketID, s.GetOutcome())
		}
		if _, twice := selections[id]; twice {
			return nil, invalid("the result of the market %s names the selection %s twice", marketID, id)
		}
		selections[id] = o
	}
	return selections, nil
}

// SelectionResult is the result a selection's row carries: the latest
// version that names the selection, with its outcome there.
type SelectionResult struct {
	SelectionID ids.SelectionID
	Version     int64
	Outcome     Outcome
}

// CheckRepeat checks a version that comes again against what the rows of
// its selections carry. Other outcomes under the same version are
// ErrInvalid: the feed has two results under one version, and neither may be
// chosen silently. A selection a later version has moved on is not compared.
func (r Result) CheckRepeat(kept []SelectionResult) error {
	for _, row := range kept {
		if row.Version == r.Version && row.Outcome != r.Selections[row.SelectionID] {
			return invalid("version %d of the result of the market %s comes again with %s for the selection %s, kept with %s",
				r.Version, r.MarketID, r.Selections[row.SelectionID], row.SelectionID, row.Outcome)
		}
	}
	return nil
}
