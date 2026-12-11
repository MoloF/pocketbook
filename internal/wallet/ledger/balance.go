package ledger

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Balance is the money of a player in one currency: its cash account, what
// it can stake, and its hold account, what accepted bets hold.
type Balance struct {
	Currency  string
	Available money.Amount
	Held      money.Amount
	// Version is the sum of the versions of the two accounts: it grows with
	// every operation that changes either of them and never goes back, so a
	// later state of the balance always has a greater version. Zero before
	// the first operation.
	Version int64
}

// Balances returns the balances of a player in every currency it has had
// money in, by currency. db is a pool, a connection or the transaction of
// the caller; nothing is written and no row is locked. In the transaction of
// an operation, after the operation, it reads the balances the operation
// left.
func Balances(ctx context.Context, db ledgerdb.DBTX, brandID, playerID uuid.UUID) ([]Balance, error) {
	return readBalances(ctx, db, brandID, playerID, pgtype.Text{})
}

// BalanceOf returns the balance of a player in one currency: zero, with
// version zero, when the player has never had money in it.
func BalanceOf(ctx context.Context, db ledgerdb.DBTX, brandID, playerID uuid.UUID, currency string) (Balance, error) {
	balances, err := readBalances(ctx, db, brandID, playerID, pgtype.Text{String: currency, Valid: true})
	if err != nil {
		return Balance{}, err
	}
	if len(balances) == 0 {
		return Balance{Currency: currency}, nil
	}
	return balances[0], nil
}

// readBalances reads the balances in the currency, or in every currency when
// currency is NULL.
func readBalances(ctx context.Context, db ledgerdb.DBTX, brandID, playerID uuid.UUID, currency pgtype.Text) ([]Balance, error) {
	rows, err := ledgerdb.New().ListBalanceAccounts(ctx, db, ledgerdb.ListBalanceAccountsParams{
		BrandID:  brandID,
		OwnerID:  playerID,
		Kinds:    []string{string(accountCash), string(accountHold)},
		Currency: currency,
	})
	if err != nil {
		return nil, fmt.Errorf("ledger: read the balances: %w", err)
	}
	// The rows come by currency, so the accounts of one currency follow
	// each other.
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
