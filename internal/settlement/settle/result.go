package settle

import (
	"github.com/google/uuid"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

// Result is one version of a market's result: the outcome of each selection
// it names.
type Result struct {
	EventID    uuid.UUID
	MatchID    uuid.UUID
	MarketID   uuid.UUID
	Version    int64
	Selections map[uuid.UUID]Outcome
}

// ReadResult reads a ResultReported; what cannot be read is ErrInvalid.
func ReadResult(event *feedv1.ResultReported) (Result, error) {
	var res Result
	var ok bool
	if res.EventID, ok = parseID(event.GetEnvelope().GetEventId()); !ok {
		return Result{}, invalid("event_id %q of the envelope is not a UUID", event.GetEnvelope().GetEventId())
	}
	if res.MatchID, ok = parseID(event.GetEventId()); !ok {
		return Result{}, invalid("the match %q is not a UUID", event.GetEventId())
	}
	if res.MarketID, ok = parseID(event.GetMarketId()); !ok {
		return Result{}, invalid("the market %q is not a UUID", event.GetMarketId())
	}
	if res.Version = event.GetEnvelope().GetEntityVersion(); res.Version < 1 {
		return Result{}, invalid("the result of the market %s has version %d, versions start at 1", res.MarketID, res.Version)
	}
	var err error
	if res.Selections, err = readSelections(res.MarketID, event.GetResults()); err != nil {
		return Result{}, err
	}
	return res, nil
}

func readSelections(marketID uuid.UUID, results []*feedv1.ResultReported_SelectionResult) (map[uuid.UUID]Outcome, error) {
	if len(results) == 0 {
		return nil, invalid("the result of the market %s names no selection", marketID)
	}
	selections := make(map[uuid.UUID]Outcome, len(results))
	for _, s := range results {
		id, ok := parseID(s.GetSelectionId())
		if !ok {
			return nil, invalid("the selection %q of the market %s is not a UUID", s.GetSelectionId(), marketID)
		}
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
	SelectionID uuid.UUID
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
