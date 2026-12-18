// Package betting is wallet-service's bet domain: a bet and its status, the
// copies of the line and the players a bet is checked against, and the rules
// that refuse a bet. It is the domain layer: it reaches no database, broker
// or network, and the scenarios in app run it inside their transactions.
//
// The rules are written in MEC-BET-PLACEMENT, MEC-BET-STATUS and MEC-PROJECTIONS.
package betting

import (
	"fmt"
	"time"

	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/latch"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Status is a bet's status, derived from its latches. The column
// bet.bets.status keeps it as text for indexes and reports; the values live
// here, and the database ties each one to its latches.
type Status string

// The statuses of a bet.
const (
	StatusAccepted Status = "accepted"
	StatusSettled  Status = "settled"
	StatusVoided   Status = "voided"
)

// Outcome is a bet's result as bet.bets.outcome keeps it: text, with the
// values listed here.
type Outcome string

// The outcomes of a bet.
const (
	OutcomeWin  Outcome = "win"
	OutcomeLose Outcome = "lose"
	OutcomeVoid Outcome = "void"
)

// Bet is a bet as bet.bets and bet.bet_selections keep it.
type Bet struct {
	ID       ids.BetID
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	// Stake is in the bet's currency, which its payout is in too.
	Stake money.Money
	// Selection is the bet's one selection: only single bets are taken.
	Selection Selection

	// The latches. AcceptedAt is set with the row, the others once each.
	AcceptedAt time.Time
	SettledAt  *time.Time
	VoidedAt   *time.Time
	// ManualAt is the latch of a settlement by hand; it sets SettledAt too
	// when that was not set yet.
	ManualAt *time.Time

	// The result last applied: read only once SettledAt is set.
	Outcome       Outcome
	Payout        money.Amount
	ResultVersion int64
}

// Selection is a bet's selection with the odds it was accepted at and their
// version, as the client saw them.
type Selection struct {
	ID          ids.SelectionID
	Odds        money.Odds
	OddsVersion int64
}

// Status derives the status from the latches. A row exists only for an
// accepted bet, so accepted is the base, and a void wins over a settlement.
func (b Bet) Status() Status {
	return latch.Status(StatusAccepted, latch.When(b.VoidedAt, StatusVoided), latch.When(b.SettledAt, StatusSettled))
}

// Payout is what a bet pays in all by an outcome: the stake times the odds
// for a win, nothing for a loss, the stake for a void. Digits past the 18th
// of a win are dropped in the house's favour.
func Payout(outcome Outcome, stake money.Amount, odds money.Odds) (money.Amount, error) {
	switch outcome {
	case OutcomeWin:
		return stake.MulTrunc(odds)
	case OutcomeLose:
		return money.Amount{}, nil
	case OutcomeVoid:
		return stake, nil
	}
	return money.Amount{}, fmt.Errorf("the outcome %q", outcome)
}
