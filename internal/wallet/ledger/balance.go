package ledger

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Balance is a player's money in one currency: the cash it can stake and
// what its accepted bets hold.
type Balance struct {
	Currency  money.Currency
	Available money.Amount
	Held      money.Amount
	// Version is the sum of the cash and hold versions. Every operation on
	// either raises it and nothing lowers it, so a later state always has a
	// greater version. Zero before the first operation.
	Version int64
}

// Balances returns a player's balances in every currency it has had money
// in, by currency, reading and locking nothing. db is a pool, a connection
// or the caller's transaction; after an operation in that transaction it
// reads the balances the operation left.
func Balances(ctx context.Context, db ledgerdb.DBTX, brandID ids.BrandID, playerID ids.PlayerID) ([]Balance, error) {
	return readBalances(ctx, db, brandID, playerID, pgtype.Text{})
}

// BalanceOf returns a player's balance in one currency: zero at version
// zero when the player never had money in it.
func BalanceOf(ctx context.Context, db ledgerdb.DBTX, brandID ids.BrandID, playerID ids.PlayerID, currency money.Currency) (Balance, error) {
	balances, err := readBalances(ctx, db, brandID, playerID, pgtype.Text{String: currency.String(), Valid: true})
	if err != nil {
		return Balance{}, err
	}
	if len(balances) == 0 {
		return Balance{Currency: currency}, nil
	}
	return balances[0], nil
}

// readBalances reads the balances in the currency, or in every currency
// when currency is NULL.
func readBalances(ctx context.Context, db ledgerdb.DBTX, brandID ids.BrandID, playerID ids.PlayerID, currency pgtype.Text) ([]Balance, error) {
	rows, err := ledgerdb.New().ListBalanceAccounts(ctx, db, ledgerdb.ListBalanceAccountsParams{
		BrandID:  brandID.UUID,
		OwnerID:  playerID.UUID,
		Kinds:    []string{string(accountCash), string(accountHold)},
		Currency: currency,
	})
	if err != nil {
		return nil, fmt.Errorf("ledger: read the balances: %w", err)
	}
	// The rows come by currency, so one currency's accounts are adjacent.
	var balances []Balance
	for _, row := range rows {
		if len(balances) == 0 || balances[len(balances)-1].Currency != row.Currency {
			balances = append(balances, Balance{Currency: row.Currency})
		}
		balance := &balances[len(balances)-1]
		switch accountKind(row.Kind) {
		case accountCash:
			balance.Available = row.Balance
		case accountHold:
			balance.Held = row.Balance
		}
		balance.Version += row.Version
	}
	return balances, nil
}
