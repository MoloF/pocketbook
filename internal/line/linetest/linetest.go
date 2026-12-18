// Package linetest builds the feed's messages about a test match for the
// tests of line-service's packages. It is test support: only tests import
// it.
package linetest

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// Start is when the tests' clock starts, and Kickoff when their matches
// start.
var (
	Start   = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	Kickoff = timestamppb.New(Start.Add(time.Hour))
)

// Match is one match of a test: two markets of two selections each, a
// total and a handicap.
type Match struct {
	Event      ids.MatchID
	Markets    [2]ids.MarketID
	Selections [2][2]ids.SelectionID
}

// NewMatch returns a match with ids of its own.
func NewMatch() Match {
	m := Match{Event: ids.MatchID{UUID: uuid.Must(uuid.NewV7())}}
	for i := range m.Markets {
		m.Markets[i] = ids.MarketID{UUID: uuid.Must(uuid.NewV7())}
		for j := range m.Selections[i] {
			m.Selections[i][j] = ids.SelectionID{UUID: uuid.Must(uuid.NewV7())}
		}
	}
	return m
}

// Odds is an update of the feed for selection j of market i, sent at sent.
func (m Match) Odds(i, j int, raw string, version int64, sent time.Time) *feedv1.OddsReceived {
	return &feedv1.OddsReceived{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, OccurredAt: timestamppb.New(sent)},
		EventId:     m.Event.String(),
		MarketId:    m.Markets[i].String(),
		SelectionId: m.Selections[i][j].String(),
		RawOdds:     raw,
	}
}

// Result is the first version of market i's result.
func (m Match) Result(i int) *feedv1.ResultReported {
	return &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, OccurredAt: timestamppb.New(Start)},
		EventId:  m.Event.String(),
		MarketId: m.Markets[i].String(),
	}
}

// Description is the feed's description of the match, written at written:
// its two markets, a total and a handicap, each with its two selections.
func (m Match) Description(version int64, state commonv1.EventState, home, away int32, written time.Time) *feedv1.EventDescribed {
	d := &feedv1.EventDescribed{
		Envelope:  &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, OccurredAt: timestamppb.New(written)},
		EventId:   m.Event.String(),
		Sport:     "football",
		League:    "Vellmoor League",
		HomeTeam:  "Brenmarsh Otters",
		AwayTeam:  "Quillford Herons",
		StartsAt:  Kickoff,
		State:     state,
		HomeScore: home,
		AwayScore: away,
	}
	if state != commonv1.EventState_EVENT_STATE_PREMATCH {
		d.Period, d.Minute = 1, 12
	}
	kinds := [2]struct {
		kind, parameter string
		selections      [2][2]string
	}{
		{kind: "total", parameter: "2.5", selections: [2][2]string{{"over", ""}, {"under", ""}}},
		{kind: "handicap", parameter: "-1.5", selections: [2][2]string{{"home", "-1.5"}, {"away", "+1.5"}}},
	}
	for i, k := range kinds {
		market := &feedv1.EventDescribed_Market{MarketId: m.Markets[i].String(), Kind: k.kind, Parameter: k.parameter}
		for j, s := range k.selections {
			market.Selections = append(market.Selections, &feedv1.EventDescribed_Selection{
				SelectionId: m.Selections[i][j].String(), Kind: s[0], Parameter: s[1],
			})
		}
		d.Markets = append(d.Markets, market)
	}
	return d
}
