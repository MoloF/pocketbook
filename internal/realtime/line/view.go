package line

import (
	"maps"
	"slices"
)

// SelectionView is a selection as a client sees it. In a delta it names its
// market, and a selection that left the line comes as removed.
type SelectionView struct {
	SelectionID string `json:"selection_id"`
	MarketID    string `json:"market_id,omitempty"`
	Odds        string `json:"odds,omitempty"`
	Status      string `json:"status,omitempty"`
	Version     int64  `json:"version,omitempty"`
	Removed     bool   `json:"removed,omitempty"`
}

// EventSnapshot is the snapshot of event:<id>.
type EventSnapshot struct {
	EventID string           `json:"event_id"`
	Markets []MarketSnapshot `json:"markets"`
}

// MarketSnapshot is the snapshot of market:<id>.
type MarketSnapshot struct {
	MarketID   string          `json:"market_id"`
	Selections []SelectionView `json:"selections"`
}

// LiveSnapshot is the snapshot of live.
type LiveSnapshot struct {
	Events []string `json:"events"`
}

// SelectionsDelta is the delta of an event or a market: the selections that
// changed.
type SelectionsDelta struct {
	Selections []SelectionView `json:"selections"`
}

// LiveDelta is the delta of live: an event that came into it or left it.
type LiveDelta struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
}

func (l *Line) eventView(eventID string) EventSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	view := EventSnapshot{EventID: eventID, Markets: []MarketSnapshot{}}
	for _, market := range slices.Sorted(maps.Keys(l.events[eventID])) {
		view.Markets = append(view.Markets, l.marketLocked(market))
	}
	return view
}

func (l *Line) marketView(marketID string) MarketSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.marketLocked(marketID)
}

func (l *Line) marketLocked(marketID string) MarketSnapshot {
	view := MarketSnapshot{MarketID: marketID, Selections: []SelectionView{}}
	for _, id := range slices.Sorted(maps.Keys(l.markets[marketID])) {
		state := l.selections[id]
		view.Selections = append(view.Selections, SelectionView{
			SelectionID: id, Odds: state.odds, Status: statusName(state.status), Version: state.version,
		})
	}
	return view
}

func (l *Line) liveView() LiveSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	events := slices.AppendSeq(make([]string, 0, len(l.open)), maps.Keys(l.open))
	slices.Sort(events)
	return LiveSnapshot{Events: events}
}
