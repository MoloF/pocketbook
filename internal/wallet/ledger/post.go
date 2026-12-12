package ledger

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// party is whom an operation is about: a player, in one brand and in one
// currency. Every account of the operation, the player's and the house's, is
// made from this one value, so an operation has no second currency to name:
// money never passes from one currency into another.
type party struct {
	brandID  uuid.UUID
	playerID uuid.UUID
	currency string
}

// account returns the account of the player of the given kind.
func (p party) account(kind accountKind) account {
	return account{brandID: p.brandID, ownerID: p.playerID, kind: kind, currency: p.currency}
}

// house returns the house account of the given kind, of the same brand and
// in the same currency.
func (p party) house(kind accountKind) account {
	return account{brandID: p.brandID, ownerID: houseOwnerID, kind: kind, currency: p.currency}
}

// account names a row of wallet.accounts by its unique key.
type account struct {
	brandID  uuid.UUID
	ownerID  uuid.UUID
	kind     accountKind
	currency string
}

// isHouse reports whether the account belongs to the house. A house account
// has entries and no balance: its balance column stays zero, so an
// operation neither updates nor locks its row. Every bet of a brand touches
// the same house account, and with a balance to keep they would all queue up
// on that one row.
func (a account) isHouse() bool {
	return a.ownerID == houseOwnerID
}

// mayGoNegative reports whether the balance of the account may go below
// zero. Only the debt of a player may: it is what a resettlement could not
// take back from the cash.
func (a account) mayGoNegative() bool {
	return a.kind == accountDebt
}

// accountRow is an account that exists, with its id.
type accountRow struct {
	account
	id int64
}

// transfer is one movement of money inside an operation: amount passes from
// the account debit to the account credit and leaves two entries.
type transfer struct {
	debit  accountRow
	credit accountRow
	amount money.Amount // positive
}

// operation is what wallet.ledger_tx keeps about an operation.
type operation struct {
	kind operationKind
	// key is the idempotency key as it is stored, with its prefix.
	key   string
	betID uuid.NullUUID
}

// post makes the operation out of the transfers in the transaction of the
// caller, or returns the operation an earlier call with the same key made,
// or refuses. Five of the seven operations go through it; Resettle and Void
// work out their transfers only after their key is in, and follow the same
// steps themselves (correct).
//
// balances holds the balances of the accounts the caller has locked. Every
// account that can refuse a debit must be among them.
func post(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation, transfers []transfer, balances map[int64]money.Amount) (_ Operation, err error) {
	ctx, span := startSpan(ctx, op.kind)
	defer func() { endSpan(span, err) }()

	// A refusal has to come before the operation is inserted: operations
	// are only added, so a row that is in cannot be taken out again, and a
	// refusal must leave nothing behind. The balances were read under the
	// lock, so what they say now still holds when the debit runs.
	//
	// Too little money can also mean a repeat: the first call took it.
	if !covered(transfers, balances) {
		first, found, err := earlier(ctx, tx, queries, op, transfers)
		if err != nil || found {
			return first, err
		}
		// Or the money of the bet has left the hold by another
		// operation. The insert below would say so; without it the
		// answer is read, which is safe for a refusal.
		if op.kind.closesHold() {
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
		}
		return Operation{}, ErrInsufficientFunds
	}

	// The unique indexes of wallet.ledger_tx decide whether the operation
	// is new, not a query that looked and found nothing. Two calls with
	// one key at once both come here: one inserts, the other waits for it
	// to commit and then inserts nothing.
	result, inserted, err := insertOperation(ctx, tx, queries, op)
	if err != nil {
		return Operation{}, err
	}
	if !inserted {
		first, found, err := earlier(ctx, tx, queries, op, transfers)
		if err != nil || found {
			return first, err
		}
		// The key is free, so the insert ran into the other unique
		// index: the bet has an operation that closed its hold.
		if op.kind.closesHold() {
			return Operation{}, ErrHoldClosed
		}
		return Operation{}, fmt.Errorf("ledger: %s: the operation was not inserted, and its key is free", op.kind)
	}

	for _, t := range transfers {
		if err := apply(ctx, tx, queries, op.kind, result.ID, t); err != nil {
			return Operation{}, err
		}
	}
	result.BalanceMoved = movesBalance(transfers)
	return result, nil
}

// movesBalance reports whether the transfers move money on the cash or the
// hold account of the player: the two accounts of its balance.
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

// covered reports whether the accounts hold enough for every debit of the
// transfers, taken in their order. An account missing from balances counts
// as empty.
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

// insertOperation inserts the row of the operation. inserted is false when
// a unique index of wallet.ledger_tx already has a row in its place; the
// transaction is not harmed by that.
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
	return Operation{ID: id, CreatedAt: createdAt}, true, nil
}

// earlier looks for the operation stored under the key of op. found is false
// when there is none. When there is one, the answer is that operation if
// this call asks for the same thing, the same kind and the same transfers,
// and ErrKeyReused if it asks for another. It writes nothing.
func earlier(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation, transfers []transfer) (first Operation, found bool, err error) {
	stored, err := queries.FindTxByKey(ctx, tx, op.key)
	if errors.Is(err, pgx.ErrNoRows) {
		return Operation{}, false, nil
	}
	if err != nil {
		return Operation{}, false, fmt.Errorf("ledger: %s: look for the idempotency key: %w", op.kind, err)
	}

	// A loss, a win and a resettlement share their key, so the kind is
	// compared too: a loss does not repeat a win.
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
	return Operation{ID: stored.ID, CreatedAt: stored.CreatedAt, Repeated: true}, true, nil
}

// apply moves the amount of one transfer and writes its two entries. The
// accounts with a balance are locked by now, or, for a deposit, the only
// one is locked by its update here.
func apply(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, kind operationKind, id uuid.UUID, t transfer) error {
	// The accounts of an operation come from one party, so this does not
	// happen. The database would not stop it: an entry does not know the
	// currency of its account.
	if t.debit.currency != t.credit.currency || t.debit.brandID != t.credit.brandID {
		return fmt.Errorf("ledger: %s: a transfer from %s to %s crosses a currency or a brand", kind, t.debit.kind, t.credit.kind)
	}
	if !t.debit.isHouse() {
		changed, err := queries.DebitAccount(ctx, tx, ledgerdb.DebitAccountParams{ID: t.debit.id, Amount: t.amount})
		if err != nil {
			return fmt.Errorf("ledger: %s: debit the %s account: %w", kind, t.debit.kind, err)
		}
		// The amount was there under the lock, and the operation is
		// inserted already: this is not a refusal any more, the
		// transaction has to be rolled back.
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
		TxID:            id,
		DebitAccountID:  t.debit.id,
		CreditAccountID: t.credit.id,
		Amount:          t.amount,
	})
	if err != nil {
		return fmt.Errorf("ledger: %s: insert the entries: %w", kind, err)
	}
	return nil
}

// checkHeld returns ErrNotHeld unless the hold of the bet put exactly this
// amount on this hold account. The hold account is the one of the player
// and the currency the caller names, so a bet held for another player, in
// another currency or for another amount does not pass: without the check
// the operation would take, from the hold account they share, the money of
// the other bets of the player.
//
// It reads the entries of the hold, which never change, and so needs no
// lock and does not get in the way of a repeat.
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

// lockAccounts locks the rows of the accounts, the smaller id first, and
// returns their balances. The order must not follow the direction of the
// money: a hold debits the account a release credits, and two transactions
// that lock the same pair of rows in opposite orders wait for each other
// until PostgreSQL aborts one.
//
// Until the transaction ends no other operation changes these accounts.
func lockAccounts(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, kind operationKind, accounts ...accountRow) (map[int64]money.Amount, error) {
	ids := make([]int64, len(accounts))
	for i, a := range accounts {
		ids[i] = a.id
	}
	rows, err := queries.LockAccounts(ctx, tx, ids)
	if err != nil {
		return nil, fmt.Errorf("ledger: %s: lock the accounts: %w", kind, err)
	}
	if len(rows) != len(ids) {
		return nil, fmt.Errorf("ledger: %s: locked %d accounts instead of %d", kind, len(rows), len(ids))
	}
	balances := make(map[int64]money.Amount, len(rows))
	for _, row := range rows {
		balances[row.ID] = row.Balance
	}
	return balances, nil
}

// findAccount returns the row of the account; found is false when there is
// no such account.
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

// openAccount returns the row of the account and creates it first when it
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
