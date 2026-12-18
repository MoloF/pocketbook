package ledger

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// OperationsParams are the arguments of Operations.
type OperationsParams struct {
	BrandID ids.BrandID
	// PlayerID owns the accounts whose entries are read.
	PlayerID ids.PlayerID
	// BetID keeps only the bet's operations; nil, every operation of the
	// player.
	BetID *ids.BetID
	// After is the id of the previous page's last operation; uuid.Max for
	// the first page.
	After ids.OperationID
	// Limit is the most operations returned.
	Limit int32
}

// Entry is an operation's entry on one of the player's accounts.
type Entry struct {
	// Account is the account kind: cash, hold or debt.
	Account string
	// Amount is positive for a credit, negative for a debit.
	Amount money.Amount
}

// OperationView is a ledger operation as the screens read it: what it is,
// when it was made and its entries on the player's accounts, without the
// house entries that balance them.
type OperationView struct {
	ID   ids.OperationID
	Kind string
	// BetID is nil for a deposit, which has no bet.
	BetID     *ids.BetID
	CreatedAt time.Time
	// ResultVersion is the feed result version a settlement or resettlement
	// applied, read from its key; 0 for any other operation.
	ResultVersion int64
	// Manual is true for a settlement by hand.
	Manual   bool
	Currency money.Currency
	Entries  []Entry
}

// ErrNotAPlayer means the owner named to Operations is no player: the zero
// UUID, or the house, whose entries are every operation of the brand.
var ErrNotAPlayer = errors.New("ledger: the owner is no player")

// operationRow is a stored operation, read for a page.
type operationRow struct {
	id             uuid.UUID
	kind           string
	betID          uuid.NullUUID
	idempotencyKey string
	createdAt      time.Time
}

// Operations reads a player's operations, or one bet's, newest first. Each
// comes with its entries on the player's cash, hold and debt, never on a
// house account. A page reads each of the player's accounts up to its own
// size, whatever the history, and takes no lock.
func Operations(ctx context.Context, db ledgerdb.DBTX, p OperationsParams) ([]OperationView, error) {
	if p.PlayerID.UUID == uuid.Nil || p.PlayerID.UUID == houseOwnerID {
		return nil, ErrNotAPlayer
	}
	queries := ledgerdb.New()
	rows, err := listOperations(ctx, db, queries, p)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	views := make([]OperationView, len(rows))
	byID := make(map[uuid.UUID]*OperationView, len(rows))
	txIDs := make([]uuid.UUID, len(rows))
	for i, row := range rows {
		views[i] = OperationView{ID: ids.OperationID{UUID: row.id}, Kind: row.kind, CreatedAt: row.createdAt}
		if row.betID.Valid {
			views[i].BetID = &ids.BetID{UUID: row.betID.UUID}
		}
		views[i].ResultVersion, views[i].Manual = readKey(row.idempotencyKey)
		byID[row.id] = &views[i]
		txIDs[i] = row.id
	}
	entries, err := queries.ListOwnerEntries(ctx, db, ledgerdb.ListOwnerEntriesParams{TxIds: txIDs, BrandID: p.BrandID.UUID, OwnerID: p.PlayerID.UUID})
	if err != nil {
		return nil, fmt.Errorf("ledger: read the entries of the operations: %w", err)
	}
	for _, entry := range entries {
		view := byID[entry.TxID]
		// An operation lies in one currency, so every entry names it.
		view.Currency = entry.Currency
		view.Entries = append(view.Entries, Entry{Account: entry.Kind, Amount: entry.Amount})
	}
	return views, nil
}

// listOperations reads the page's operations: the bet's when BetID is set,
// the player's otherwise.
func listOperations(ctx context.Context, db ledgerdb.DBTX, queries *ledgerdb.Queries, p OperationsParams) ([]operationRow, error) {
	var rows []operationRow
	if p.BetID == nil {
		found, err := queries.ListPlayerOperations(ctx, db, ledgerdb.ListPlayerOperationsParams{
			BrandID: p.BrandID.UUID, OwnerID: p.PlayerID.UUID, AfterID: p.After.UUID, PageSize: p.Limit,
		})
		if err != nil {
			return nil, fmt.Errorf("ledger: read the operations of the player: %w", err)
		}
		for _, r := range found {
			rows = append(rows, operationRow{r.ID, r.Kind, r.BetID, r.IdempotencyKey, r.CreatedAt})
		}
		return rows, nil
	}
	found, err := queries.ListBetOperations(ctx, db, ledgerdb.ListBetOperationsParams{
		BetID: uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}, BrandID: p.BrandID.UUID, OwnerID: p.PlayerID.UUID, AfterID: p.After.UUID, PageSize: p.Limit,
	})
	if err != nil {
		return nil, fmt.Errorf("ledger: read the operations of the bet: %w", err)
	}
	for _, r := range found {
		rows = append(rows, operationRow{r.ID, r.Kind, r.BetID, r.IdempotencyKey, r.CreatedAt})
	}
	return rows, nil
}

// readKey reads what an operation's stored key tells beyond its kind: a
// feed settlement's result version, and whether it is a settlement by hand.
func readKey(key string) (resultVersion int64, manual bool) {
	prefix, rest, _ := strings.Cut(key, ":")
	switch prefix {
	case manualKeyPrefix:
		return 0, true
	case settlementKeyPrefix:
		_, version, _ := strings.Cut(rest, ":")
		if v, err := strconv.ParseInt(version, 10, 64); err == nil {
			return v, false
		}
	}
	return 0, false
}
