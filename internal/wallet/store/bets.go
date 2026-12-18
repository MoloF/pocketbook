// Package store keeps wallet-service's bets, its copy of the players and the
// brands' settings: the sqlc queries of the bet and wallet schemas, with
// their rows turned into the domain's types. It is the store layer: the
// scenarios in app call it inside their transactions, and it never commits.
// The money is the ledger's, which has queries of its own.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/store/betdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// DB is what the functions run on: a pool, a connection or a transaction.
type DB = betdb.DBTX

// queries keeps no state: every method takes the DB it runs on.
var queries = betdb.New()

// BetKeyTaken reports whether the player has a bet under the client's key.
// It can, though the key of the API is new: that key ran out and was
// deleted, while the bet stays.
func BetKeyTaken(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID, key string) (bool, error) {
	return queries.BetExistsForKey(ctx, db, betdb.BetExistsForKeyParams{BrandID: brandID.UUID, PlayerID: playerID.UUID, IdempotencyKey: key})
}

// FindPlayer reads the player's copy without a lock; found is false when
// there is none.
func FindPlayer(ctx context.Context, db DB, playerID ids.PlayerID) (player betting.Player, found bool, err error) {
	row, err := queries.FindPlayer(ctx, db, playerID.UUID)
	if errors.Is(err, pgx.ErrNoRows) {
		return betting.Player{}, false, nil
	}
	if err != nil {
		return betting.Player{}, false, err
	}
	return betting.Player{
		ID:         playerID,
		BrandID:    ids.BrandID{UUID: row.BrandID},
		Status:     betting.PlayerStatus(row.Status),
		Limited:    row.Limited,
		DailyStake: row.DailyStake,
		Deleted:    row.Deleted,
	}, true, nil
}

// ApplyPlayer writes the player's state over an older version only: applied
// is false when the copy has this version or a newer one.
func ApplyPlayer(ctx context.Context, db DB, player betting.Player) (applied bool, err error) {
	changed, err := queries.ApplyPlayer(ctx, db, betdb.ApplyPlayerParams{
		PlayerID:   player.ID.UUID,
		BrandID:    player.BrandID.UUID,
		Status:     string(player.Status),
		Currency:   player.Currency.String(),
		Version:    player.Version,
		Deleted:    player.Deleted,
		Limited:    player.Limited,
		DailyStake: player.DailyStake,
	})
	return changed == 1, err
}

// Day is a player's staking day in one currency, a UTC day.
type Day struct {
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	Currency money.Currency
}

// OpenDay creates today's row when it is missing.
func OpenDay(ctx context.Context, db DB, day Day) error {
	return queries.OpenDay(ctx, db, betdb.OpenDayParams{BrandID: day.BrandID.UUID, PlayerID: day.PlayerID.UUID, Currency: day.Currency})
}

// LockDay locks today's row and returns what the player has staked.
func LockDay(ctx context.Context, db DB, day Day) (staked money.Amount, err error) {
	return queries.LockDay(ctx, db, betdb.LockDayParams{BrandID: day.BrandID.UUID, PlayerID: day.PlayerID.UUID, Currency: day.Currency})
}

// AddToDay adds the stake, in the day's currency, to today's row, within
// the player's limit only, and returns how many rows changed.
func AddToDay(ctx context.Context, db DB, day Day, stake money.Amount, player betting.Player) (int64, error) {
	return queries.AddToDay(ctx, db, betdb.AddToDayParams{
		Stake:      stake,
		BrandID:    day.BrandID.UUID,
		PlayerID:   day.PlayerID.UUID,
		Currency:   day.Currency,
		Limited:    player.Limited,
		DailyStake: player.DailyStake,
	})
}

// InsertBet inserts the accepted bet without its selection and returns when
// it was accepted. inserted is false when the player has a bet under the
// key: the unique index decides, whatever BetKeyTaken said before.
func InsertBet(ctx context.Context, db DB, key string, bet betting.Bet) (acceptedAt time.Time, inserted bool, err error) {
	acceptedAt, err = queries.InsertBet(ctx, db, betdb.InsertBetParams{
		ID:             bet.ID.UUID,
		BrandID:        bet.BrandID.UUID,
		PlayerID:       bet.PlayerID.UUID,
		IdempotencyKey: key,
		Currency:       bet.Stake.Currency(),
		Stake:          bet.Stake.Amount(),
		Status:         string(betting.StatusAccepted),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return acceptedAt, true, nil
}

// InsertSelection inserts the bet's selection.
func InsertSelection(ctx context.Context, db DB, bet betting.Bet) error {
	return queries.InsertSelection(ctx, db, betdb.InsertSelectionParams{
		BetID:       bet.ID.UUID,
		SelectionID: bet.Selection.ID.UUID,
		Odds:        bet.Selection.Odds,
		OddsVersion: bet.Selection.OddsVersion,
	})
}

// GetBet reads a bet of the brand, of the player when one is named; found is
// false when there is none.
func GetBet(ctx context.Context, db DB, brandID ids.BrandID, player *ids.PlayerID, betID ids.BetID) (bet betting.Bet, found bool, err error) {
	params := betdb.GetBetParams{ID: betID.UUID, BrandID: brandID.UUID}
	if player != nil {
		params.PlayerID = uuid.NullUUID{UUID: player.UUID, Valid: true}
	}
	row, err := queries.GetBet(ctx, db, params)
	if errors.Is(err, pgx.ErrNoRows) {
		return betting.Bet{}, false, nil
	}
	if err != nil {
		return betting.Bet{}, false, err
	}
	bet, err = betOf(brandID, betdb.ListBrandBetsRow(row))
	return bet, err == nil, err
}

// LockBet locks the bet's row for the rest of the transaction and reads it;
// found is false when there is no such bet. The settlements and the void of
// one bet take this lock, so each reads what the one before it left.
func LockBet(ctx context.Context, db DB, betID ids.BetID) (bet betting.Bet, found bool, err error) {
	row, err := queries.LockBet(ctx, db, betID.UUID)
	if errors.Is(err, pgx.ErrNoRows) {
		return betting.Bet{}, false, nil
	}
	if err != nil {
		return betting.Bet{}, false, err
	}
	bet, err = betOf(ids.BrandID{UUID: row.BrandID}, betdb.ListBrandBetsRow{
		ID: row.ID, PlayerID: row.PlayerID, Currency: row.Currency, Stake: row.Stake,
		AcceptedAt: row.AcceptedAt, SettledAt: row.SettledAt, VoidedAt: row.VoidedAt,
		Outcome: row.Outcome, ResultVersion: row.ResultVersion, Payout: row.Payout, ManualSettlementAt: row.ManualSettlementAt,
		SelectionID: row.SelectionID, Odds: row.Odds, OddsVersion: row.OddsVersion,
	})
	return bet, err == nil, err
}

// BetPage names a page of bets, the newest first: the brand's, or the
// player's when one is named, of one status when one is named, accepted at
// From or later, after the bet at AfterAt and AfterID.
type BetPage struct {
	BrandID ids.BrandID
	Player  *ids.PlayerID
	Status  betting.Status
	From    time.Time
	AfterAt time.Time
	AfterID ids.BetID
	Limit   int32
}

// ListBets reads a page of bets. Each case has a query of its own, so that
// the statement's plan always has its index to go by.
func ListBets(ctx context.Context, db DB, page BetPage) ([]betting.Bet, error) {
	var rows []betdb.ListBrandBetsRow
	switch {
	case page.Player != nil:
		status := pgtype.Text{String: string(page.Status), Valid: page.Status != ""}
		found, err := queries.ListPlayerBets(ctx, db, betdb.ListPlayerBetsParams{
			BrandID: page.BrandID.UUID, PlayerID: page.Player.UUID, Status: status, AcceptedFrom: page.From,
			AfterAcceptedAt: page.AfterAt, AfterID: page.AfterID.UUID, PageSize: page.Limit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range found {
			rows = append(rows, betdb.ListBrandBetsRow(row))
		}
	case page.Status != "":
		found, err := queries.ListBrandBetsOfStatus(ctx, db, betdb.ListBrandBetsOfStatusParams{
			BrandID: page.BrandID.UUID, Status: string(page.Status), AcceptedFrom: page.From,
			AfterAcceptedAt: page.AfterAt, AfterID: page.AfterID.UUID, PageSize: page.Limit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range found {
			rows = append(rows, betdb.ListBrandBetsRow(row))
		}
	default:
		var err error
		rows, err = queries.ListBrandBets(ctx, db, betdb.ListBrandBetsParams{
			BrandID: page.BrandID.UUID, AcceptedFrom: page.From, AfterAcceptedAt: page.AfterAt, AfterID: page.AfterID.UUID, PageSize: page.Limit,
		})
		if err != nil {
			return nil, err
		}
	}
	bets := make([]betting.Bet, len(rows))
	for i, row := range rows {
		bet, err := betOf(page.BrandID, row)
		if err != nil {
			return nil, err
		}
		bets[i] = bet
	}
	return bets, nil
}

// betOf turns a row into a bet. The queries that read a bet select the same
// columns, so one row type stands for all of them.
func betOf(brandID ids.BrandID, row betdb.ListBrandBetsRow) (betting.Bet, error) {
	stake, err := money.New(row.Stake, row.Currency)
	if err != nil {
		return betting.Bet{}, fmt.Errorf("the bet %s: %w", row.ID, err)
	}
	return betting.Bet{
		ID:            ids.BetID{UUID: row.ID},
		BrandID:       brandID,
		PlayerID:      ids.PlayerID{UUID: row.PlayerID},
		Stake:         stake,
		Selection:     betting.Selection{ID: ids.SelectionID{UUID: row.SelectionID}, Odds: row.Odds, OddsVersion: row.OddsVersion},
		AcceptedAt:    row.AcceptedAt,
		SettledAt:     row.SettledAt,
		VoidedAt:      row.VoidedAt,
		ManualAt:      row.ManualSettlementAt,
		Outcome:       betting.Outcome(row.Outcome),
		Payout:        row.Payout,
		ResultVersion: row.ResultVersion,
	}, nil
}
