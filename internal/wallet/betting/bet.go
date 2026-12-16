// Package betting is the module of the bets of wallet-service: it takes a
// bet against the copies of the line and of the player the service keeps,
// and writes the key of the request, the bet, the hold of its stake and its
// events in one transaction (MEC-BET-PLACEMENT, RULE-HOT-PATH-ONE-TX).
//
// The money is the ledger's: the module calls it and the ledger never calls
// the module. The events leave through the outbox, after the answer.
package betting

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/latch"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Status is the status of a bet: a projection of its latches. The column
// bet.bets.status keeps it as text for indexes and reports; the list of the
// values lives here, and the database ties each value to its latches.
type Status string

const (
	StatusAccepted Status = "accepted"
	StatusSettled  Status = "settled"
	StatusVoided   Status = "voided"
)

// Bet is a bet as bet.bets and bet.bet_selections keep it.
type Bet struct {
	ID       uuid.UUID
	PlayerID uuid.UUID
	Currency string
	Stake    money.Amount
	// Selection is the one selection of the bet: only single bets are taken.
	Selection Selection
	// The latches. accepted_at is set with the row; the other two are set
	// once each, by the settlement and the void of RM-0009.
	AcceptedAt time.Time
	SettledAt  *time.Time
	VoidedAt   *time.Time
	// ManualAt is the latch of a settlement by hand (DEC-100168), set with
	// settled_at when that was not set yet.
	ManualAt *time.Time
	// The latest version of the result applied to the bet: its outcome, what
	// it pays in all and the version. Set with settled_at, and only read
	// when it is set.
	Outcome       Outcome
	Payout        money.Amount
	ResultVersion int64
}

// Outcome is the result of a bet as bet.bets.outcome keeps it: text, with the
// list of values here.
type Outcome string

const (
	OutcomeWin  Outcome = "win"
	OutcomeLose Outcome = "lose"
	OutcomeVoid Outcome = "void"
)

// outcomeOf reads the outcome of an event; ok is false for one that is not
// set or not known.
func outcomeOf(o commonv1.Outcome) (outcome Outcome, ok bool) {
	switch o {
	case commonv1.Outcome_OUTCOME_WIN:
		return OutcomeWin, true
	case commonv1.Outcome_OUTCOME_LOSE:
		return OutcomeLose, true
	case commonv1.Outcome_OUTCOME_VOID:
		return OutcomeVoid, true
	default:
		return "", false
	}
}

// proto returns the outcome as the contracts carry it: unspecified for a bet
// that has none.
func (o Outcome) proto() commonv1.Outcome {
	switch o {
	case OutcomeWin:
		return commonv1.Outcome_OUTCOME_WIN
	case OutcomeLose:
		return commonv1.Outcome_OUTCOME_LOSE
	case OutcomeVoid:
		return commonv1.Outcome_OUTCOME_VOID
	default:
		return commonv1.Outcome_OUTCOME_UNSPECIFIED
	}
}

// Selection is a selection of a bet with the odds it was accepted at and
// their version, as the client saw them.
type Selection struct {
	ID          uuid.UUID
	Odds        money.Amount
	OddsVersion int64
}

// Status derives the status from the latches. A row of bet.bets exists only
// for an accepted bet, so accepted is the base, and a void wins over a
// settlement.
func (b Bet) Status() Status {
	return latch.Status(StatusAccepted, latch.When(b.VoidedAt, StatusVoided), latch.When(b.SettledAt, StatusSettled))
}

// proto returns the bet as the contracts carry it.
func (b Bet) proto() *betv1.Bet {
	bet := &betv1.Bet{
		BetId:    b.ID.String(),
		PlayerId: b.PlayerID.String(),
		Selections: []*betv1.BetSelection{{
			SelectionId: b.Selection.ID.String(),
			Odds:        b.Selection.Odds.String(),
			OddsVersion: b.Selection.OddsVersion,
		}},
		Stake:      b.Stake.String(),
		Currency:   b.Currency,
		Status:     statusProto(b.Status()),
		AcceptedAt: timestamppb.New(b.AcceptedAt),
	}
	if b.SettledAt != nil {
		bet.SettledAt = timestamppb.New(*b.SettledAt)
		bet.Outcome = b.Outcome.proto()
		bet.Payout = b.Payout.String()
		bet.ResultVersion = b.ResultVersion
	}
	if b.VoidedAt != nil {
		bet.VoidedAt = timestamppb.New(*b.VoidedAt)
	}
	if b.ManualAt != nil {
		bet.ManualSettlementAt = timestamppb.New(*b.ManualAt)
	}
	return bet
}

func statusProto(s Status) betv1.BetStatus {
	switch s {
	case StatusAccepted:
		return betv1.BetStatus_BET_STATUS_ACCEPTED
	case StatusSettled:
		return betv1.BetStatus_BET_STATUS_SETTLED
	case StatusVoided:
		return betv1.BetStatus_BET_STATUS_VOIDED
	default:
		return betv1.BetStatus_BET_STATUS_UNSPECIFIED
	}
}
