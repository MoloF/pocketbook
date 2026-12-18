package app

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// The forms the contracts carry: the scenarios write them into events and
// stored answers, and the transport into the answers it builds.

// BetProto returns the bet as the contracts carry it.
func BetProto(b betting.Bet) *betv1.Bet {
	bet := &betv1.Bet{
		BetId:    b.ID.String(),
		PlayerId: b.PlayerID.String(),
		Selections: []*betv1.BetSelection{{
			SelectionId: b.Selection.ID.String(),
			Odds:        b.Selection.Odds.String(),
			OddsVersion: b.Selection.OddsVersion,
		}},
		Stake:      b.Stake.Amount().String(),
		Currency:   b.Stake.Currency().String(),
		Status:     statusProto(b.Status()),
		AcceptedAt: timestamppb.New(b.AcceptedAt),
	}
	if b.SettledAt != nil {
		bet.SettledAt = timestamppb.New(*b.SettledAt)
		bet.Outcome = OutcomeProto(b.Outcome)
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

func statusProto(s betting.Status) betv1.BetStatus {
	switch s {
	case betting.StatusAccepted:
		return betv1.BetStatus_BET_STATUS_ACCEPTED
	case betting.StatusSettled:
		return betv1.BetStatus_BET_STATUS_SETTLED
	case betting.StatusVoided:
		return betv1.BetStatus_BET_STATUS_VOIDED
	default:
		return betv1.BetStatus_BET_STATUS_UNSPECIFIED
	}
}

// OutcomeProto returns the outcome as the contracts carry it: unspecified for
// a bet that has none.
func OutcomeProto(o betting.Outcome) commonv1.Outcome {
	switch o {
	case betting.OutcomeWin:
		return commonv1.Outcome_OUTCOME_WIN
	case betting.OutcomeLose:
		return commonv1.Outcome_OUTCOME_LOSE
	case betting.OutcomeVoid:
		return commonv1.Outcome_OUTCOME_VOID
	default:
		return commonv1.Outcome_OUTCOME_UNSPECIFIED
	}
}

// ReadOutcome reads an outcome of the contracts; ok is false for one that is
// not set or not known.
func ReadOutcome(o commonv1.Outcome) (outcome betting.Outcome, ok bool) {
	switch o {
	case commonv1.Outcome_OUTCOME_WIN:
		return betting.OutcomeWin, true
	case commonv1.Outcome_OUTCOME_LOSE:
		return betting.OutcomeLose, true
	case commonv1.Outcome_OUTCOME_VOID:
		return betting.OutcomeVoid, true
	default:
		return "", false
	}
}

// BalanceProto returns the balance as the contracts carry it.
func BalanceProto(b ledger.Balance) *walletv1.Balance {
	return &walletv1.Balance{Currency: b.Currency.String(), Available: b.Available.String(), Held: b.Held.String()}
}

// refusalCodes are the codes the answers carry for the refusals.
var refusalCodes = map[betting.Refusal]walletv1.PlaceBetRejectionCode{
	betting.PlayerBlocked:     walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED,
	betting.LimitExceeded:     walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED,
	betting.MarketSuspended:   walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_MARKET_SUSPENDED,
	betting.LineStale:         walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LINE_STALE,
	betting.OddsChanged:       walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED,
	betting.InsufficientFunds: walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS,
}

func envelope(eventID uuid.UUID, version int64, brandID ids.BrandID, at time.Time) *commonv1.Envelope {
	return &commonv1.Envelope{
		EventId:       eventID.String(),
		EntityVersion: version,
		BrandId:       brandID.String(),
		OccurredAt:    timestamppb.New(at),
	}
}
