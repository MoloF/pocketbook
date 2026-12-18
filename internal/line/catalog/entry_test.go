package catalog

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// Every field of an offer reaches the match's entry; a match the feed has
// not described has its fields empty, start and state included, and a nil
// offer is no entry: the sync deletes it.
func TestEntryOf(t *testing.T) {
	event, market := ids.MatchID{UUID: uuid.Must(uuid.NewV7())}, ids.MarketID{UUID: uuid.Must(uuid.NewV7())}
	home, away := ids.SelectionID{UUID: uuid.Must(uuid.NewV7())}, ids.SelectionID{UUID: uuid.Must(uuid.NewV7())}
	startsAt := time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC)
	marketOffer := line.MarketOffer{
		ID: market, Status: line.Suspended, Kind: line.Kind{Name: "handicap", Parameter: "-1.5"},
		Selections: []line.SelectionOffer{{ID: home, Kind: line.Kind{Name: "home", Parameter: "-1.5"}}, {ID: away}},
	}
	wantMarket := &linev1.CatalogEvent_Market{
		MarketId: market.String(), Status: linev1.MarketStatus_MARKET_STATUS_SUSPENDED, Kind: "handicap", Parameter: "-1.5",
		SelectionIds: []string{home.String(), away.String()},
		Selections:   []*linev1.CatalogEvent_Selection{{SelectionId: home.String(), Kind: "home", Parameter: "-1.5"}, {SelectionId: away.String()}},
	}
	tests := []struct {
		name  string
		offer *line.Offer
		want  *linev1.CatalogEvent
	}{
		{
			name: "described",
			offer: &line.Offer{
				Match: line.Match{
					Sport: "football", League: "Vellmoor League", HomeTeam: "Brenmarsh Otters", AwayTeam: "Quillford Herons",
					StartsAt: startsAt, State: line.Live, Period: 2, Minute: 61, HomeScore: 1, AwayScore: 2,
				},
				Markets: []line.MarketOffer{marketOffer},
			},
			want: &linev1.CatalogEvent{
				EventId: event.String(), Markets: []*linev1.CatalogEvent_Market{wantMarket},
				Sport: "football", League: "Vellmoor League", HomeTeam: "Brenmarsh Otters", AwayTeam: "Quillford Herons",
				StartsAt: timestamppb.New(startsAt), State: commonv1.EventState_EVENT_STATE_LIVE, Period: 2, Minute: 61, HomeScore: 1, AwayScore: 2,
			},
		},
		{
			name:  "not described",
			offer: &line.Offer{Markets: []line.MarketOffer{marketOffer}},
			want:  &linev1.CatalogEvent{EventId: event.String(), Markets: []*linev1.CatalogEvent_Market{wantMarket}},
		},
		{name: "nothing offered"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := entryOf(event, tt.offer); !proto.Equal(got, tt.want) || (got == nil) != (tt.want == nil) {
				t.Errorf("entryOf = %v, want %v", got, tt.want)
			}
		})
	}
}

// The names of the changes become the history's names: a match by its
// teams and start, a selection by its match and kinds.
func TestNamesOf(t *testing.T) {
	event, selection := ids.MatchID{UUID: uuid.Must(uuid.NewV7())}, ids.SelectionID{UUID: uuid.Must(uuid.NewV7())}
	startsAt := time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC)
	got := namesOf(line.Changes{
		MatchNames: map[ids.MatchID]line.Match{event: {
			Sport: "football", League: "Vellmoor League", HomeTeam: "Brenmarsh Otters", AwayTeam: "Quillford Herons",
			StartsAt: startsAt, State: line.Live, Period: 1, Minute: 12, HomeScore: 1,
		}},
		SelectionNames: map[ids.SelectionID]line.SelectionName{selection: {
			Event: event, Market: line.Kind{Name: "handicap", Parameter: "-1.5"}, Selection: line.Kind{Name: "home", Parameter: "-1.5"},
		}},
	})
	wantEvent := &linev1.CatalogEventName{
		Sport: "football", League: "Vellmoor League", HomeTeam: "Brenmarsh Otters", AwayTeam: "Quillford Herons", StartsAt: timestamppb.New(startsAt),
	}
	if len(got.events) != 1 || !proto.Equal(got.events[event], wantEvent) {
		t.Errorf("the match is named %v, want %v", got.events, wantEvent)
	}
	wantSelection := &linev1.CatalogSelectionName{
		EventId: event.String(), MarketKind: "handicap", MarketParameter: "-1.5", SelectionKind: "home", SelectionParameter: "-1.5",
	}
	if len(got.selections) != 1 || !proto.Equal(got.selections[selection], wantSelection) {
		t.Errorf("the selection is named %v, want %v", got.selections, wantSelection)
	}
}
