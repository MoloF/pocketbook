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
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// errNoSuchBet means that the brand, or the player when one is named, has no
// bet with the id.
var errNoSuchBet = errors.New("no such bet")

// VoidBet returns a bet to its player: the latch voided_at, the money and the
// events BetVoided and BalanceChanged in one transaction (MEC-BET-STATUS,
// DEC-100136). A bet that is not settled has its hold released; a settled
// one gets the operation void of the ledger, which brings what the bet has
// paid to its stake. The settlements that come for the bet later move no
// money. A bet voided already is answered as it is: a repeat moves nothing.
//
// An empty player_id is the BFF acting for a member of staff of the brand.
func (s *Server) VoidBet(ctx context.Context, req *walletv1.VoidBetRequest) (*walletv1.VoidBetResponse, error) {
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

	var bet Bet
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		bet, err = s.void(ctx, tx, brandID, player, betID)
		return err
	})
	switch {
	case errors.Is(err, errNoSuchBet):
		return nil, status.Error(codes.NotFound, "no such bet")
	case err != nil:
		return nil, s.internal(ctx, "VoidBet", err)
	}
	return &walletv1.VoidBetResponse{Bet: bet.proto()}, nil
}

// void does the work of VoidBet in tx and returns the bet as it is after it.
func (s *Server) void(ctx context.Context, tx pgx.Tx, brandID uuid.UUID, player uuid.NullUUID, betID uuid.UUID) (Bet, error) {
	queries := betdb.New()
	// The lock of the settlements: a void and a settlement of one bet go
	// one after the other.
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
	if row.VoidedAt != nil {
		return bet, nil
	}

	var op ledger.Operation
	if row.SettledAt == nil {
		op, err = ledger.Release(ctx, tx, ledger.ReleaseParams{
			BrandID: row.BrandID, PlayerID: row.PlayerID, Currency: row.Currency, Amount: row.Stake, BetID: row.ID,
		})
	} else {
		op, err = ledger.Void(ctx, tx, ledger.VoidParams{
			BrandID: row.BrandID, PlayerID: row.PlayerID, Currency: row.Currency, BetID: row.ID,
		})
	}
	if err != nil {
		return Bet{}, fmt.Errorf("return the money of the bet: %w", err)
	}
	voided, err := queries.VoidBet(ctx, tx, betdb.VoidBetParams{ID: row.ID, Status: string(StatusVoided)})
	if err != nil {
		return Bet{}, fmt.Errorf("set the latch voided_at: %w", err)
	}
	bet.VoidedAt = voided.VoidedAt

	eventID, err := uuid.NewV7()
	if err != nil {
		return Bet{}, fmt.Errorf("make the id of the event: %w", err)
	}
	// What the bet pays in all after the void is its stake. A bet voided
	// before its settlement has no outcome and result version 0, as the
	// contract writes "not settled".
	err = outbox.Add(ctx, tx, outbox.Event{
		Topic: s.cfg.Topics.Bets,
		Key:   row.PlayerID.String(),
		Message: &betv1.BetVoided{
			Envelope:      envelope(eventID, voided.Version, row.BrandID, *voided.VoidedAt),
			BetId:         row.ID.String(),
			PlayerId:      row.PlayerID.String(),
			Outcome:       bet.Outcome.proto(),
			Payout:        row.Stake.String(),
			ResultVersion: row.ResultVersion,
		},
	})
	if err != nil {
		return Bet{}, err
	}
	err = addBalanceChanged(ctx, tx, s.cfg.Topics.Wallet, row.BrandID, row.PlayerID, row.Currency, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_VOIDED)
	return bet, err
}
