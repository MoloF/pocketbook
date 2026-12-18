package app

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// Every event is keyed by its player, so a player's events reach a consumer
// in the order they were written.

// betAccepted is the accepted bet's event: the bet's first version.
func betAccepted(topic string, bet betting.Bet) (outbox.Event, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("make the id of the event: %w", err)
	}
	return outbox.Event{
		Topic: topic,
		Key:   bet.PlayerID.String(),
		Message: &betv1.BetAccepted{
			Envelope:   envelope(eventID, 1, bet.BrandID, bet.AcceptedAt),
			BetId:      bet.ID.String(),
			PlayerId:   bet.PlayerID.String(),
			Selections: BetProto(bet).GetSelections(),
			Stake:      bet.Stake.Amount().String(),
			Currency:   bet.Stake.Currency().String(),
		},
	}, nil
}

// settlementApplied is the event of a result applied to the bet, by the
// feed or by hand; version is the bet's version after it.
func settlementApplied(topic string, bet betting.Bet, version int64, op ledger.Operation, manual bool) (outbox.Event, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("make the id of the event: %w", err)
	}
	// A settlement by hand happens at its latch; one of the feed when its
	// money moved.
	at := op.CreatedAt
	if manual {
		at = *bet.ManualAt
	}
	return outbox.Event{
		Topic: topic,
		Key:   bet.PlayerID.String(),
		Message: &betv1.BetSettlementApplied{
			Envelope:      envelope(eventID, version, bet.BrandID, at),
			BetId:         bet.ID.String(),
			PlayerId:      bet.PlayerID.String(),
			Outcome:       OutcomeProto(bet.Outcome),
			Payout:        bet.Payout.String(),
			ResultVersion: bet.ResultVersion,
			Manual:        manual,
		},
	}, nil
}

// betVoided is the voided bet's event; version is the bet's version after
// the void. What the bet pays in all after a void is its stake.
func betVoided(topic string, bet betting.Bet, version int64) (outbox.Event, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("make the id of the event: %w", err)
	}
	return outbox.Event{
		Topic: topic,
		Key:   bet.PlayerID.String(),
		Message: &betv1.BetVoided{
			Envelope:      envelope(eventID, version, bet.BrandID, *bet.VoidedAt),
			BetId:         bet.ID.String(),
			PlayerId:      bet.PlayerID.String(),
			Outcome:       OutcomeProto(bet.Outcome),
			Payout:        bet.Stake.Amount().String(),
			ResultVersion: bet.ResultVersion,
		},
	}, nil
}

// balanceChanged is the event of the balance a ledger operation left,
// carrying the balance's version.
func balanceChanged(
	topic string, brandID ids.BrandID, playerID ids.PlayerID, balance ledger.Balance, op ledger.Operation, reason walletv1.BalanceChangeReason,
) (outbox.Event, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("make the id of the event: %w", err)
	}
	return outbox.Event{
		Topic: topic,
		Key:   playerID.String(),
		Message: &walletv1.BalanceChanged{
			Envelope:   envelope(eventID, balance.Version, brandID, op.CreatedAt),
			PlayerId:   playerID.String(),
			Currency:   balance.Currency.String(),
			Available:  balance.Available.String(),
			Held:       balance.Held.String(),
			LedgerTxId: op.ID.String(),
			Reason:     reason,
		},
	}, nil
}

// addBalanceChanged writes BalanceChanged when the operation moved the cash
// or the hold: only then has the balance a new version. A resettlement that
// went to the debt whole leaves the balance as it was, and its event would
// carry a version a consumer has already.
func addBalanceChanged(ctx context.Context, tx pgx.Tx, topic string, bet betting.Bet, op ledger.Operation, reason walletv1.BalanceChangeReason) error {
	if !op.BalanceMoved {
		return nil
	}
	// Read under the locks the operation took on the two accounts.
	balance, err := ledger.BalanceOf(ctx, tx, bet.BrandID, bet.PlayerID, bet.Stake.Currency())
	if err != nil {
		return err
	}
	changed, err := balanceChanged(topic, bet.BrandID, bet.PlayerID, balance, op, reason)
	if err != nil {
		return err
	}
	return outbox.Add(ctx, tx, changed)
}
