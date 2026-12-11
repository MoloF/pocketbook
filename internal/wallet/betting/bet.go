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
	}
	if b.VoidedAt != nil {
		bet.VoidedAt = timestamppb.New(*b.VoidedAt)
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
