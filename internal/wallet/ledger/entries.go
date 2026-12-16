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
	"github.com/MoloF/pocketbook/pkg/money"
)

// OperationsParams are the arguments of Operations.
type OperationsParams struct {
	BrandID uuid.UUID
	// PlayerID is the owner of the accounts whose entries are read.
	PlayerID uuid.UUID
	// BetID keeps only the operations of the bet; unset, every operation of
	// the player.
	BetID uuid.NullUUID
	// After is the id of the last operation of the page before; uuid.Max
	// for the first page.
	After uuid.UUID
	// Limit is the most operations returned.
	Limit int32
}

// Entry is an entry of an operation on an account of the player.
type Entry struct {
	// Account is the kind of the account: cash, hold or debt.
	Account string
	// Amount is positive for a credit, negative for a debit.
	Amount money.Amount
}

// OperationView is an operation of the ledger as the screens read it: what
// it is, when it was made, and its entries on the accounts of the player.
// The entries on the accounts of the house, which balance them, are left
// out.
type OperationView struct {
	ID        uuid.UUID
	Kind      string
	BetID     uuid.NullUUID
	CreatedAt time.Time
	// ResultVersion is the version of the result a settlement or a
	// resettlement of the feed applied, read from its key; 0 for any other
	// operation.
	ResultVersion int64
	// Manual is true for a settlement by hand.
	Manual   bool
	Currency string
	Entries  []Entry
}

// ErrNotAPlayer means that the owner named to Operations is no player: the
// zero UUID, or the owner of the accounts of the house, whose entries are
// every operation of the brand and nobody's to read by this call.
var ErrNotAPlayer = errors.New("ledger: the owner is no player")

// Operations reads the operations of a player of the brand, of one bet
// when BetID is set, the newest first, with their entries on the accounts
// of the player: the cash, the hold and the debt, never an account of the
// house. A page reads the index of the entries of each account of the
// player up to its own size, whatever the history of the player. It only
// reads, and takes no lock.
func Operations(ctx context.Context, db ledgerdb.DBTX, p OperationsParams) ([]OperationView, error) {
	if p.PlayerID == uuid.Nil || p.PlayerID == houseOwnerID {
		return nil, ErrNotAPlayer
	}
	queries := ledgerdb.New()
	type operationRow struct {
		id             uuid.UUID
		kind           string
		betID          uuid.NullUUID
		idempotencyKey string
		createdAt      time.Time
	}
	var rows []operationRow
	if p.BetID.Valid {
		found, err := queries.ListBetOperations(ctx, db, ledgerdb.ListBetOperationsParams{
			BetID: p.BetID, BrandID: p.BrandID, OwnerID: p.PlayerID, AfterID: p.After, PageSize: p.Limit,
		})
		if err != nil {
			return nil, fmt.Errorf("ledger: read the operations of the bet: %w", err)
		}
		for _, r := range found {
			rows = append(rows, operationRow{r.ID, r.Kind, r.BetID, r.IdempotencyKey, r.CreatedAt})
		}
	} else {
		found, err := queries.ListPlayerOperations(ctx, db, ledgerdb.ListPlayerOperationsParams{
			BrandID: p.BrandID, OwnerID: p.PlayerID, AfterID: p.After, PageSize: p.Limit,
		})
		if err != nil {
			return nil, fmt.Errorf("ledger: read the operations of the player: %w", err)
		}
		for _, r := range found {
			rows = append(rows, operationRow{r.ID, r.Kind, r.BetID, r.IdempotencyKey, r.CreatedAt})
		}
	}
	if len(rows) == 0 {
		return nil, nil
	}
	views := make([]OperationView, len(rows))
	byID := make(map[uuid.UUID]*OperationView, len(rows))
	ids := make([]uuid.UUID, len(rows))
	for i, row := range rows {
		views[i] = OperationView{ID: row.id, Kind: row.kind, BetID: row.betID, CreatedAt: row.createdAt}
		views[i].ResultVersion, views[i].Manual = readKey(row.idempotencyKey)
		byID[row.id] = &views[i]
		ids[i] = row.id
	}
	entries, err := queries.ListOwnerEntries(ctx, db, ledgerdb.ListOwnerEntriesParams{TxIds: ids, BrandID: p.BrandID, OwnerID: p.PlayerID})
	if err != nil {
		return nil, fmt.Errorf("ledger: read the entries of the operations: %w", err)
	}
	for _, entry := range entries {
		view := byID[entry.TxID]
		// An operation lies in one currency (party): every entry names it.
		view.Currency = entry.Currency
		view.Entries = append(view.Entries, Entry{Account: entry.Kind, Amount: entry.Amount})
	}
	return views, nil
}

// readKey reads what the stored key of an operation tells beyond its kind:
// the version of the result of a settlement of the feed, and whether it is
// a settlement by hand.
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
