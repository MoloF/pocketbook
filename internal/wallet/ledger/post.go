package ledger

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// party is whom an operation is about: a player in one brand and one
// currency. Every account of the operation, the player's and the house's,
// is made from this one value, so money never passes between currencies.
type party struct {
	brandID  ids.BrandID
	playerID ids.PlayerID
	currency money.Currency
}

// account returns the player's account of the kind.
func (p party) account(kind accountKind) account {
	return account{brandID: p.brandID.UUID, ownerID: p.playerID.UUID, kind: kind, currency: p.currency}
}

// house returns the house account of the kind, in the party's brand and
// currency.
func (p party) house(kind accountKind) account {
	return account{brandID: p.brandID.UUID, ownerID: houseOwnerID, kind: kind, currency: p.currency}
}

// account names a wallet.accounts row by its unique key.
type account struct {
	brandID  uuid.UUID
	ownerID  uuid.UUID
	kind     accountKind
	currency money.Currency
}

// isHouse reports whether the house owns the account. A house account has
// entries and no balance, so an operation neither updates nor locks its
// row: every bet of a brand touches it, and they would all queue on it.
func (a account) isHouse() bool {
	return a.ownerID == houseOwnerID
}

// mayGoNegative reports whether the balance may go below zero: only a
// player's debt may, being what a resettlement could not take back from the
// cash.
func (a account) mayGoNegative() bool {
	return a.kind == accountDebt
}

// accountRow is an account that exists, with its id.
type accountRow struct {
	account
	id int64
}

// transfer moves a positive amount from debit to credit and leaves two
// entries.
type transfer struct {
	debit  accountRow
	credit accountRow
	amount money.Amount
}

// operation is what wallet.ledger_tx keeps of an operation; key is stored
// with its prefix.
type operation struct {
	kind  operationKind
	key   string
	betID uuid.NullUUID
}

// post makes the operation of the transfers, or returns the one an earlier
// call with the same key made, or refuses. Resettle and Void work out their
// transfers only after their key is in, and take the same steps in correct.
//
// balances holds the caller's locked accounts; every account that can
// refuse a debit must be among them.
func post(
	ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries,
	op operation, transfers []transfer, balances map[int64]money.Amount,
) (_ Operation, err error) {
	ctx, span := startSpan(ctx, op.kind)
	defer func() { endSpan(span, err) }()

	// A refusal comes before the insert: operations are only added, so a
	// row once in cannot be taken out, and a refusal leaves nothing. The
	// balances were read under the lock and still hold when the debit runs.
	if !covered(transfers, balances) {
		return refuse(ctx, tx, queries, op, transfers)
	}

	// The unique indexes decide whether the operation is new, not a lookup
	// that found nothing: of two calls with one key at once, one inserts
	// and the other waits for its commit and inserts nothing.
	result, inserted, err := insertOperation(ctx, tx, queries, op)
	if err != nil {
		return Operation{}, err
	}
	if !inserted {
		return notInserted(ctx, tx, queries, op, transfers)
	}

	if err := applyAll(ctx, tx, queries, op.kind, result.ID, transfers); err != nil {
		return Operation{}, err
	}
	result.BalanceMoved = movesBalance(transfers)
	return result, nil
}

// refuse answers a call its locked balances do not cover. Too little money
// can also mean a repeat, whose first call took it, or a bet whose money
// another operation has taken out of the hold.
func refuse(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation, transfers []transfer) (Operation, error) {
	first, found, err := earlier(ctx, tx, queries, op, transfers)
	if err != nil || found {
		return first, err
	}
	if !op.kind.closesHold() {
		return Operation{}, ErrInsufficientFunds
	}
	// The insert would tell a closed hold; without it the answer is read,
	// which is safe for a refusal.
	closed, err := queries.BetHasOperation(ctx, tx, ledgerdb.BetHasOperationParams{
		BetID: op.betID,
		Kinds: []string{string(kindRelease), string(kindLoss), string(kindWin)},
	})
	if err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: look for the operation that closed the hold: %w", op.kind, err)
	}
	if closed {
		return Operation{}, ErrHoldClosed
	}
	return Operation{}, ErrInsufficientFunds
}

// notInserted answers a call whose operation a unique index kept out: the
// key is taken, or else the bet's hold is closed.
func notInserted(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation, transfers []transfer) (Operation, error) {
	first, found, err := earlier(ctx, tx, queries, op, transfers)
	if err != nil || found {
		return first, err
	}
	if op.kind.closesHold() {
		return Operation{}, ErrHoldClosed
	}
	return Operation{}, fmt.Errorf("ledger: %s: the operation was not inserted, and its key is free", op.kind)
}

// movesBalance reports whether the transfers move money on the player's
// cash or hold, the two accounts of the balance.
func movesBalance(transfers []transfer) bool {
	for _, t := range transfers {
		for _, a := range []accountRow{t.debit, t.credit} {
			if !a.isHouse() && (a.kind == accountCash || a.kind == accountHold) {
				return true
			}
		}
	}
	return false
}

// covered reports whether the accounts hold enough for every debit, taken
// in order. An account missing from balances counts as empty.
func covered(transfers []transfer, balances map[int64]money.Amount) bool {
	left := maps.Clone(balances)
	if left == nil {
		left = make(map[int64]money.Amount)
	}
	for _, t := range transfers {
		if !t.debit.isHouse() {
			left[t.debit.id] = left[t.debit.id].Sub(t.amount)
			if left[t.debit.id].Sign() < 0 && !t.debit.mayGoNegative() {
				return false
			}
		}
		if !t.credit.isHouse() {
			left[t.credit.id] = left[t.credit.id].Add(t.amount)
		}
	}
	return true
}

// insertOperation inserts the operation's row. inserted is false when a
// unique index already holds a row in its place, which does the transaction
// no harm.
func insertOperation(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation) (result Operation, inserted bool, err error) {
	id, err := uuid.NewV7()
	if err != nil {
		return Operation{}, false, fmt.Errorf("ledger: %s: make the id of the operation: %w", op.kind, err)
	}
	createdAt, err := queries.InsertTx(ctx, tx, ledgerdb.InsertTxParams{
		ID:             id,
		IdempotencyKey: op.key,
		Kind:           string(op.kind),
		BetID:          op.betID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Operation{}, false, nil
	}
	if err != nil {
		return Operation{}, false, fmt.Errorf("ledger: %s: insert the operation: %w", op.kind, err)
	}
	return op.made(id, createdAt, false), true, nil
}

// earlier looks for the operation stored under op's key and writes nothing.
// found is false when there is none. A stored operation of the same kind
// and transfers is returned as a repeat; any other is ErrKeyReused.
func earlier(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation, transfers []transfer) (first Operation, found bool, err error) {
	stored, err := queries.FindTxByKey(ctx, tx, op.key)
	if errors.Is(err, pgx.ErrNoRows) {
		return Operation{}, false, nil
	}
	if err != nil {
		return Operation{}, false, fmt.Errorf("ledger: %s: look for the idempotency key: %w", op.kind, err)
	}

	// A loss, a win and a resettlement share their key: a loss does not
	// repeat a win.
	if stored.Kind != string(op.kind) {
		return Operation{}, true, ErrKeyReused
	}
	entries, err := queries.ListTxEntries(ctx, tx, stored.ID)
	if err != nil {
		return Operation{}, false, fmt.Errorf("ledger: %s: read the entries of the first operation: %w", op.kind, err)
	}
	if len(entries) != 2*len(transfers) {
		return Operation{}, true, ErrKeyReused
	}
	for i, t := range transfers {
		debit, credit := entries[2*i], entries[2*i+1]
		same := debit.AccountID == t.debit.id && debit.Amount.Cmp(t.amount.Neg()) == 0 &&
			credit.AccountID == t.credit.id && credit.Amount.Cmp(t.amount) == 0
		if !same {
			return Operation{}, true, ErrKeyReused
		}
	}
	return op.made(stored.ID, stored.CreatedAt, true), true, nil
}

// made is the operation as the ledger functions return it, once its row is
// in.
func (op operation) made(id uuid.UUID, createdAt time.Time, repeated bool) Operation {
	return Operation{
		ID:         ids.OperationID{UUID: id},
		Kind:       string(op.kind),
		CreatedAt:  createdAt,
		ClosesHold: op.kind.closesHold(),
		Repeated:   repeated,
	}
}

// applyAll applies the transfers in order under the operation id.
func applyAll(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, kind operationKind, id ids.OperationID, transfers []transfer) error {
	for _, t := range transfers {
		if err := apply(ctx, tx, queries, kind, id, t); err != nil {
			return err
		}
	}
	return nil
}

// apply moves one transfer's amount and writes its two entries. The
// accounts with a balance are locked by now; a deposit's only one is locked
// by its update here.
func apply(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, kind operationKind, id ids.OperationID, t transfer) error {
	// One party makes every account of an operation, so this does not
	// happen; the database would not stop it, as an entry does not know its
	// account's currency.
	if t.debit.currency != t.credit.currency || t.debit.brandID != t.credit.brandID {
		return fmt.Errorf("ledger: %s: a transfer from %s to %s crosses a currency or a brand", kind, t.debit.kind, t.credit.kind)
	}
	if !t.debit.isHouse() {
		changed, err := queries.DebitAccount(ctx, tx, ledgerdb.DebitAccountParams{ID: t.debit.id, Amount: t.amount})
		if err != nil {
			return fmt.Errorf("ledger: %s: debit the %s account: %w", kind, t.debit.kind, err)
		}
		// The amount was there under the lock and the operation is in: this
		// is no refusal any more, and the transaction must roll back.
		if changed != 1 {
			return fmt.Errorf("ledger: %s: the %s account refused a debit that its balance under the lock covered", kind, t.debit.kind)
		}
	}
	if !t.credit.isHouse() {
		changed, err := queries.CreditAccount(ctx, tx, ledgerdb.CreditAccountParams{ID: t.credit.id, Amount: t.amount})
		if err != nil {
			return fmt.Errorf("ledger: %s: credit the %s account: %w", kind, t.credit.kind, err)
		}
		if changed != 1 {
			return fmt.Errorf("ledger: %s: the credit changed %d %s accounts instead of 1", kind, changed, t.credit.kind)
		}
	}
	err := queries.InsertEntries(ctx, tx, ledgerdb.InsertEntriesParams{
		TxID:            id.UUID,
		DebitAccountID:  t.debit.id,
		CreditAccountID: t.credit.id,
		Amount:          t.amount,
	})
	if err != nil {
		return fmt.Errorf("ledger: %s: insert the entries: %w", kind, err)
	}
	return nil
}

// checkHeld returns ErrNotHeld unless the bet's hold put exactly this amount
// on this hold account, the caller's player and currency. The hold account
// is shared by the player's bets: without the check a wrong call would take
// the other bets' money.
//
// The hold's entries never change, so the read needs no lock and does not
// get in a repeat's way.
func checkHeld(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation, hold accountRow, amount money.Amount) error {
	held, err := queries.SumEntriesOfBet(ctx, tx, ledgerdb.SumEntriesOfBetParams{
		BetID:      op.betID,
		Kinds:      []string{string(kindHold)},
		AccountIds: []int64{hold.id},
	})
	if err != nil {
		return fmt.Errorf("ledger: %s: read what is held for the bet: %w", op.kind, err)
	}
	if held.Cmp(amount) != 0 {
		return ErrNotHeld
	}
	return nil
}

// lockAccounts locks the accounts' rows, the smaller id first, and returns
// their balances. The order must not follow the money: a hold debits the
// account a release credits, and two transactions locking one pair in
// opposite orders wait for each other until PostgreSQL aborts one.
func lockAccounts(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, kind operationKind, accounts ...accountRow) (map[int64]money.Amount, error) {
	accountIDs := make([]int64, len(accounts))
	for i, a := range accounts {
		accountIDs[i] = a.id
	}
	rows, err := queries.LockAccounts(ctx, tx, accountIDs)
	if err != nil {
		return nil, fmt.Errorf("ledger: %s: lock the accounts: %w", kind, err)
	}
	if len(rows) != len(accountIDs) {
		return nil, fmt.Errorf("ledger: %s: locked %d accounts instead of %d", kind, len(rows), len(accountIDs))
	}
	balances := make(map[int64]money.Amount, len(rows))
	for _, row := range rows {
		balances[row.ID] = row.Balance
	}
	return balances, nil
}

// findAccount returns the account's row; found is false when there is none.
func findAccount(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, kind operationKind, a account) (row accountRow, found bool, err error) {
	id, err := queries.FindAccountID(ctx, tx, ledgerdb.FindAccountIDParams{
		BrandID:  a.brandID,
		OwnerID:  a.ownerID,
		Kind:     string(a.kind),
		Currency: a.currency,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return accountRow{}, false, nil
	}
	if err != nil {
		return accountRow{}, false, fmt.Errorf("ledger: %s: find the %s account: %w", kind, a.kind, err)
	}
	return accountRow{account: a, id: id}, true, nil
}

// openAccount returns the account's row, creating the account first when it
// is missing.
func openAccount(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, kind operationKind, a account) (accountRow, error) {
	row, found, err := findAccount(ctx, tx, queries, kind, a)
	if err != nil || found {
		return row, err
	}

	err = queries.CreateAccount(ctx, tx, ledgerdb.CreateAccountParams{
		BrandID:       a.brandID,
		OwnerID:       a.ownerID,
		Kind:          string(a.kind),
		Currency:      a.currency,
		AllowNegative: a.mayGoNegative(),
	})
	if err != nil {
		return accountRow{}, fmt.Errorf("ledger: %s: create the %s account: %w", kind, a.kind, err)
	}
	// Created here or, a moment ago, by another transaction that has
	// committed by now: either way the row is visible.
	row, found, err = findAccount(ctx, tx, queries, kind, a)
	if err != nil {
		return accountRow{}, err
	}
	if !found {
		return accountRow{}, fmt.Errorf("ledger: %s: the %s account is missing right after it was created", kind, a.kind)
	}
	return row, nil
}
