package betting

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/grpcx"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// The refusals of a settlement by hand, which the client tells apart.
var (
	errBetVoided         = errors.New("the bet is voided")
	errSettledByHandElse = errors.New("the bet is settled by hand with another outcome")
)

// SettleBetManually settles a bet by hand (DEC-100168), next to VoidBet and
// under the same lock of the row of the bet, in one transaction: the money
// to the payout of the outcome by the signed difference to what the bet has
// paid, the first settlement of a bet that has none; the latch
// manual_settlement_at, and settled_at when the bet had no settlement; the
// outcome and the payout of the hand and the next version of the bet; and
// the events BetSettlementApplied, marked manual, and BalanceChanged when
// the money moved. A result of the feed that comes later is skipped
// (Settler). No idempotency key is needed: the latch is set once, a repeat
// with the same outcome answers the bet and moves nothing, and the ledger
// keeps the key "manual:<bet_id>" besides.
//
// An empty player_id is the BFF acting for a member of staff of the brand.
func (s *Server) SettleBetManually(ctx context.Context, req *walletv1.SettleBetManuallyRequest) (*walletv1.SettleBetManuallyResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	player, err := parseOptionalPlayer(req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	betID, err := parseID("bet_id", req.GetBetId())
	if err != nil {
		return nil, err
	}
	outcome, known := outcomeOf(req.GetOutcome())
	if !known {
		return nil, invalid("outcome %s is not win, lose or void", req.GetOutcome())
	}

	var bet Bet
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		bet, err = s.settleManually(ctx, tx, brandID, player, betID, outcome)
		return err
	})
	switch {
	case errors.Is(err, errNoSuchBet):
		return nil, status.Error(codes.NotFound, "no such bet")
	case errors.Is(err, errBetVoided):
		return nil, grpcx.Refusal(codes.FailedPrecondition, errorDomain, ReasonBetVoided, "the bet is voided and is not settled any more")
	case errors.Is(err, errSettledByHandElse):
		return nil, grpcx.Refusal(codes.FailedPrecondition, errorDomain, ReasonAlreadySettledManually, "the bet is settled by hand with another outcome")
	case err != nil:
		return nil, s.internal(ctx, "SettleBetManually", err)
	}
	return &walletv1.SettleBetManuallyResponse{Bet: bet.proto()}, nil
}

// settleManually does the work of SettleBetManually in tx and returns the
// bet as it is after it.
func (s *Server) settleManually(ctx context.Context, tx pgx.Tx, brandID uuid.UUID, player uuid.NullUUID, betID uuid.UUID, outcome Outcome) (Bet, error) {
	queries := betdb.New()
	// The lock of the settlements and of the void: the three of one bet go
	// one after the other, and each reads what the one before it left.
	row, err := queries.LockBet(ctx, tx, betID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Bet{}, errNoSuchBet
	}
	if err != nil {
		return Bet{}, fmt.Errorf("lock the bet: %w", err)
	}
	if row.BrandID != brandID || (player.Valid && row.PlayerID != player.UUID) {
		return Bet{}, errNoSuchBet
	}
	bet := betOf(row.ID, row.PlayerID, row.Currency, row.Stake, row.AcceptedAt, row.SettledAt, row.VoidedAt,
		Selection{ID: row.SelectionID, Odds: row.Odds, OddsVersion: row.OddsVersion})
	bet.Outcome, bet.Payout, bet.ResultVersion, bet.ManualAt = Outcome(row.Outcome), row.Payout, row.ResultVersion, row.ManualSettlementAt
	switch {
	case row.VoidedAt != nil:
		return Bet{}, errBetVoided
	case row.SettledByHand && bet.Outcome == outcome:
		return bet, nil
	case row.SettledByHand:
		return Bet{}, errSettledByHandElse
	}

	payout, err := payoutOf(outcome, row.Stake, row.Odds)
	if err != nil {
		return Bet{}, fmt.Errorf("the payout of the bet: %w", err)
	}
	op, err := ledger.SettleManually(ctx, tx, ledger.ManualParams{
		BrandID: row.BrandID, PlayerID: row.PlayerID, Currency: row.Currency,
		Stake: row.Stake, Payout: payout, BetID: row.ID, Settled: row.SettledAt != nil,
	})
	if err != nil {
		return Bet{}, fmt.Errorf("move the money of the settlement by hand: %w", err)
	}
	settled, err := queries.SettleBetManually(ctx, tx, betdb.SettleBetManuallyParams{
		ID: row.ID, Status: string(StatusSettled), Outcome: string(outcome), Payout: payout,
	})
	if err != nil {
		return Bet{}, fmt.Errorf("set the latch manual_settlement_at: %w", err)
	}
	bet.SettledAt, bet.ManualAt, bet.Outcome, bet.Payout = settled.SettledAt, settled.ManualSettlementAt, outcome, payout

	eventID, err := uuid.NewV7()
	if err != nil {
		return Bet{}, fmt.Errorf("make the id of the event: %w", err)
	}
	err = outbox.Add(ctx, tx, outbox.Event{
		Topic: s.cfg.Topics.Bets,
		Key:   row.PlayerID.String(),
		Message: &betv1.BetSettlementApplied{
			Envelope:      envelope(eventID, settled.Version, row.BrandID, *settled.ManualSettlementAt),
			BetId:         row.ID.String(),
			PlayerId:      row.PlayerID.String(),
			Outcome:       outcome.proto(),
			Payout:        payout.String(),
			ResultVersion: row.ResultVersion,
			Manual:        true,
		},
	})
	if err != nil {
		return Bet{}, err
	}
	err = addBalanceChanged(ctx, tx, s.cfg.Topics.Wallet, row.BrandID, row.PlayerID, row.Currency, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_SETTLED)
	return bet, err
}

// payoutOf is what a bet pays in all by an outcome (MEC-SETTLEMENT): the
// stake times the odds for a win, the digits past the 18th dropped in favour
// of the house; nothing for a loss; the stake for a void.
func payoutOf(outcome Outcome, stake, odds money.Amount) (money.Amount, error) {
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
