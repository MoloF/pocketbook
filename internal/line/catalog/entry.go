package catalog

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// entryOf is the match's entry, nil when the line offers nothing on it.
func entryOf(id ids.MatchID, offer *line.Offer) *linev1.CatalogEvent {
	if offer == nil {
		return nil
	}
	m := offer.Match
	entry := &linev1.CatalogEvent{
		EventId:   id.String(),
		Sport:     m.Sport,
		League:    m.League,
		HomeTeam:  m.HomeTeam,
		AwayTeam:  m.AwayTeam,
		StartsAt:  timestamp(m.StartsAt),
		State:     m.State.EventState(),
		Period:    m.Period,
		Minute:    m.Minute,
		HomeScore: m.HomeScore,
		AwayScore: m.AwayScore,
	}
	for _, market := range offer.Markets {
		entry.Markets = append(entry.Markets, marketEntry(market))
	}
	return entry
}

func marketEntry(market line.MarketOffer) *linev1.CatalogEvent_Market {
	entry := &linev1.CatalogEvent_Market{
		MarketId:  market.ID.String(),
		Status:    market.Status.MarketStatus(),
		Kind:      market.Kind.Name,
		Parameter: market.Kind.Parameter,
	}
	for _, s := range market.Selections {
		entry.SelectionIds = append(entry.SelectionIds, s.ID.String())
		entry.Selections = append(entry.Selections, &linev1.CatalogEvent_Selection{
			SelectionId: s.ID.String(), Kind: s.Kind.Name, Parameter: s.Kind.Parameter,
		})
	}
	return entry
}

// indexOf is the index of the offered matches, in their order.
func indexOf(offered []ids.MatchID) *linev1.CatalogIndex {
	index := &linev1.CatalogIndex{}
	for _, id := range offered {
		index.EventIds = append(index.EventIds, id.String())
	}
	return index
}

// namesOf are the names of the changes.
func namesOf(c line.Changes) names {
	n := names{
		events:     make(map[ids.MatchID]*linev1.CatalogEventName, len(c.MatchNames)),
		selections: make(map[ids.SelectionID]*linev1.CatalogSelectionName, len(c.SelectionNames)),
	}
	for id, m := range c.MatchNames {
		n.events[id] = &linev1.CatalogEventName{
			Sport: m.Sport, League: m.League, HomeTeam: m.HomeTeam, AwayTeam: m.AwayTeam, StartsAt: timestamp(m.StartsAt),
		}
	}
	for id, s := range c.SelectionNames {
		n.selections[id] = &linev1.CatalogSelectionName{
			EventId:            s.Event.String(),
			MarketKind:         s.Market.Name,
			MarketParameter:    s.Market.Parameter,
			SelectionKind:      s.Selection.Name,
			SelectionParameter: s.Selection.Parameter,
		}
	}
	return n
}

// timestamp is the contract's time, none for the zero time.
func timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}
