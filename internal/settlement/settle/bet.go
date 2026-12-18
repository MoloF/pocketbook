package settle

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// maxCurrencyLength is the width of settlement.bets.currency, varchar(8).
const maxCurrencyLength = 8

// oddsOfOne pay back the stake and no more: a bet is taken only above them.
var oddsOfOne = func() money.Amount {
	one, err := money.Parse("1")
	if err != nil {
		panic(err)
	}
	return one
}()

// Bet is an accepted bet as a result settles it.
type Bet struct {
	ID          ids.BetID
	BrandID     ids.BrandID
	PlayerID    ids.PlayerID
	Stake, Odds money.Amount
}

// Payout is what the bet pays in all under the outcome: for a win the stake
// times the odds, the digits past the 18th dropped in favour of the house;
// for a loss nothing; for a void the stake. A product with more than 18
// digits before the point is ErrPayoutTooLarge.
func (b Bet) Payout(o Outcome) (money.Amount, error) {
	switch o {
	case OutcomeWin:
		// Today no bet comes near it: WALLET_STAKE_MAX × FEED_RAW_ODDS_MAX
		// is 8000.
		payout, err := b.Stake.MulTrunc(b.Odds)
		if err != nil {
			return money.Amount{}, fmt.Errorf("%w: %w", ErrPayoutTooLarge, err)
		}
		return payout, nil
	case OutcomeLose:
		return money.Amount{}, nil
	case OutcomeVoid:
		return b.Stake, nil
	default:
		return money.Amount{}, fmt.Errorf("%w: the outcome %q", ErrInvalid, o)
	}
}

// Accepted is an accepted bet as the projection keeps it: a single bet, on
// one selection.
type Accepted struct {
	EventID     ids.EventID
	Bet         Bet
	SelectionID ids.SelectionID
	Currency    string
	AcceptedAt  time.Time
}

// ReadAccepted reads a BetAccepted; what cannot be read is ErrInvalid.
func ReadAccepted(event *betv1.BetAccepted) (Accepted, error) {
	eventID, ok := parseID(event.GetEnvelope().GetEventId())
	if !ok {
		return Accepted{}, invalid("event_id %q of the envelope is not a UUID", event.GetEnvelope().GetEventId())
	}
	brandID, ok := parseID(event.GetEnvelope().GetBrandId())
	if !ok {
		return Accepted{}, invalid("brand_id %q is not a UUID", event.GetEnvelope().GetBrandId())
	}
	betID, ok := parseID(event.GetBetId())
	if !ok {
		return Accepted{}, invalid("bet_id %q is not a UUID", event.GetBetId())
	}
	playerID, ok := parseID(event.GetPlayerId())
	if !ok {
		return Accepted{}, invalid("player_id %q is not a UUID", event.GetPlayerId())
	}
	in := Accepted{
		EventID: ids.EventID{UUID: eventID},
		Bet:     Bet{ID: ids.BetID{UUID: betID}, BrandID: ids.BrandID{UUID: brandID}, PlayerID: ids.PlayerID{UUID: playerID}},
	}
	if err := in.readTerms(event); err != nil {
		return Accepted{}, err
	}
	occurredAt := event.GetEnvelope().GetOccurredAt()
	if !occurredAt.IsValid() {
		return Accepted{}, invalid("the bet %s has no time of acceptance", in.Bet.ID)
	}
	in.AcceptedAt = occurredAt.AsTime()
	return in, nil
}

// readTerms reads what the bet was taken on: its selection, odds, stake and
// currency.
func (in *Accepted) readTerms(event *betv1.BetAccepted) error {
	// Only single bets are accepted.
	if len(event.GetSelections()) != 1 {
		return invalid("the bet %s has %d selections, want 1", in.Bet.ID, len(event.GetSelections()))
	}
	selection := event.GetSelections()[0]
	selectionID, ok := parseID(selection.GetSelectionId())
	if !ok {
		return invalid("the selection %q of the bet %s is not a UUID", selection.GetSelectionId(), in.Bet.ID)
	}
	in.SelectionID = ids.SelectionID{UUID: selectionID}
	var err error
	if in.Bet.Odds, err = money.Parse(selection.GetOdds()); err != nil || in.Bet.Odds.Cmp(oddsOfOne) <= 0 {
		return invalid("the bet %s has the odds %q", in.Bet.ID, selection.GetOdds())
	}
	if in.Bet.Stake, err = money.Parse(event.GetStake()); err != nil || in.Bet.Stake.Sign() <= 0 {
		return invalid("the bet %s has the stake %q", in.Bet.ID, event.GetStake())
	}
	// A text the database cannot store would fail the insert again and
	// again instead of going to the dead-letter topic.
	if in.Currency = event.GetCurrency(); !storableCurrency(in.Currency) {
		return invalid("the bet %s has the currency %q", in.Bet.ID, in.Currency)
	}
	return nil
}

// storableCurrency reports whether the currency column takes c: 1 to 8
// bytes of valid UTF-8 without a zero byte.
func storableCurrency(c string) bool {
	return c != "" && len(c) <= maxCurrencyLength && utf8.ValidString(c) && !strings.Contains(c, "\x00")
}

// Voided is a voided bet: no result settles it from then on.
type Voided struct {
	EventID  ids.EventID
	BetID    ids.BetID
	VoidedAt time.Time
}

// ReadVoided reads a BetVoided; what cannot be read is ErrInvalid.
func ReadVoided(event *betv1.BetVoided) (Voided, error) {
	eventID, ok := parseID(event.GetEnvelope().GetEventId())
	if !ok {
		return Voided{}, invalid("event_id %q of the envelope is not a UUID", event.GetEnvelope().GetEventId())
	}
	betID, ok := parseID(event.GetBetId())
	if !ok {
		return Voided{}, invalid("bet_id %q is not a UUID", event.GetBetId())
	}
	voidedAt := event.GetEnvelope().GetOccurredAt()
	if !voidedAt.IsValid() {
		return Voided{}, invalid("the void of the bet %s has no time", betID)
	}
	return Voided{EventID: ids.EventID{UUID: eventID}, BetID: ids.BetID{UUID: betID}, VoidedAt: voidedAt.AsTime()}, nil
}
