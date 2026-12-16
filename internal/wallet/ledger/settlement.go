package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The settlement of a bet. Its first settlement is a loss or a win: it takes
// the stake out of the hold, and a win pays out. Every later version of the
// result is a resettlement: it moves only the difference between the new
// payout and what was paid already. The caller knows which of the three to
// call, because it keeps the bet; the database refuses a first settlement
// that is not the first (ErrHoldClosed) and a second settlement by the same
// version (ErrKeyReused, or the first operation again).

// LoseParams are the arguments of Lose.
type LoseParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// Stake is the amount held for the bet. It must be positive.
	Stake money.Amount
	BetID uuid.UUID
	// ResultVersion is the version of the result the bet is settled by, 1
	// or more. With the bet it is the idempotency key of the settlement.
	ResultVersion int64
}

// Lose settles a bet that lost: the stake moves from the hold account of
// the player to the house account of bets. The stake, the player and the
// currency are those of the hold: it returns ErrNotHeld when the bet has no
// such hold, and ErrHoldClosed when the bet was released or has its first
// settlement.
func Lose(ctx context.Context, tx pgx.Tx, p LoseParams) (Operation, error) {
	op := operation{kind: kindLoss, key: settlementKey(p.BetID, p.ResultVersion), betID: uuid.NullUUID{UUID: p.BetID, Valid: true}}
	if err := errors.Join(checkPlayer(p.BrandID, p.PlayerID, p.Currency), checkSettlement(p.BetID, p.ResultVersion)); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Stake.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the stake must be positive", op.kind)
	}
	return lose(ctx, tx, op, party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}, p.Stake)
}

// lose is the work of Lose under the key of op, whatever made it.
func lose(ctx context.Context, tx pgx.Tx, op operation, who party, stake money.Amount) (Operation, error) {
	queries := ledgerdb.New()
	hold, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountHold))
	if err != nil {
		return Operation{}, err
	}
	if !found {
		return Operation{}, ErrNotHeld
	}
	if err := checkHeld(ctx, tx, queries, op, hold, stake); err != nil {
		return Operation{}, err
	}
	house, err := openAccount(ctx, tx, queries, op.kind, who.house(accountHouseBets))
	if err != nil {
		return Operation{}, err
	}
	// The stake came from the cash, so the account is there; it is locked
	// with the hold, the two accounts of the balance.
	cash, err := openAccount(ctx, tx, queries, op.kind, who.account(accountCash))
	if err != nil {
		return Operation{}, err
	}

	balances, err := lockAccounts(ctx, tx, queries, op.kind, hold, cash)
	if err != nil {
		return Operation{}, err
	}
	return post(ctx, tx, queries, op, []transfer{{debit: hold, credit: house, amount: stake}}, balances)
}

// WinParams are the arguments of Win.
type WinParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// Stake is the amount held for the bet. It must be positive.
	Stake money.Amount
	// Payout is what the player gets, the stake included. It must be
	// positive: a bet that pays nothing is a loss.
	Payout money.Amount
	BetID  uuid.UUID
	// ResultVersion is the version of the result the bet is settled by, 1
	// or more. With the bet it is the idempotency key of the settlement.
	ResultVersion int64
}

// Win settles a bet that won, in one operation of two transfers: the stake
// moves from the hold account of the player to the house account of bets,
// then the payout moves from that house account to the cash account of the
// player, in the same currency. It refuses like Lose.
func Win(ctx context.Context, tx pgx.Tx, p WinParams) (Operation, error) {
	op := operation{kind: kindWin, key: settlementKey(p.BetID, p.ResultVersion), betID: uuid.NullUUID{UUID: p.BetID, Valid: true}}
	if err := errors.Join(checkPlayer(p.BrandID, p.PlayerID, p.Currency), checkSettlement(p.BetID, p.ResultVersion)); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Stake.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the stake must be positive", op.kind)
	}
	if p.Payout.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the payout must be positive", op.kind)
	}
	return win(ctx, tx, op, party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}, p.Stake, p.Payout)
}

// win is the work of Win under the key of op, whatever made it.
func win(ctx context.Context, tx pgx.Tx, op operation, who party, stake, payout money.Amount) (Operation, error) {
	queries := ledgerdb.New()
	hold, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountHold))
	if err != nil {
		return Operation{}, err
	}
	if !found {
		return Operation{}, ErrNotHeld
	}
	if err := checkHeld(ctx, tx, queries, op, hold, stake); err != nil {
		return Operation{}, err
	}
	cash, err := openAccount(ctx, tx, queries, op.kind, who.account(accountCash))
	if err != nil {
		return Operation{}, err
	}
	house, err := openAccount(ctx, tx, queries, op.kind, who.house(accountHouseBets))
	if err != nil {
		return Operation{}, err
	}

	balances, err := lockAccounts(ctx, tx, queries, op.kind, hold, cash)
	if err != nil {
		return Operation{}, err
	}
	return post(ctx, tx, queries, op, []transfer{
		{debit: hold, credit: house, amount: stake},
		{debit: house, credit: cash, amount: payout},
	}, balances)
}

// ResettleParams are the arguments of Resettle.
type ResettleParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// Payout is what the bet pays by the new version of the result, in
	// all and not on top of what was paid: zero when the bet lost after
	// all. It must not be negative.
	Payout money.Amount
	BetID  uuid.UUID
	// ResultVersion is the new version of the result, 1 or more. With the
	// bet it is the idempotency key of the resettlement.
	ResultVersion int64
}

// Resettle corrects the settlement of a bet by a new version of its result.
// It moves the difference between the new payout and what the operations of
// the bet have paid so far: from the house account of bets to the cash
// account of the player when the payout grew, back when it shrank. What the
// cash does not hold of the amount to take back goes to the debt account of
// the player, so a resettlement is never refused for want of money.
//
// It returns ErrNotSettled when the bet has no first settlement for this
// player in this currency, and ErrKeyReused when the version is the one the
// bet was first settled by.
//
// The operation is stored even when the payout did not change and nothing
// moves: it then has no entries, and its row keeps the version from being
// applied to the bet a second time.
//
// A repeat of a resettlement is recognised by the bet and the version
// alone. Unlike the other operations it is not compared with the first
// call: what the first call was asked to pay cannot be read back from the
// difference it moved. A call for the same version with another payout
// therefore gets the first operation back and moves nothing.
func Resettle(ctx context.Context, tx pgx.Tx, p ResettleParams) (_ Operation, err error) {
	op := operation{kind: kindResettlement, key: settlementKey(p.BetID, p.ResultVersion), betID: uuid.NullUUID{UUID: p.BetID, Valid: true}}
	// Resettle does not go through post, so it starts the span itself.
	ctx, span := startSpan(ctx, op.kind)
	defer func() { endSpan(span, err) }()
	if err := errors.Join(checkPlayer(p.BrandID, p.PlayerID, p.Currency), checkSettlement(p.BetID, p.ResultVersion)); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Payout.Sign() < 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the payout must not be negative", op.kind)
	}
	payout := p.Payout
	return correct(ctx, tx, op, party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}, &payout)
}

// ManualParams are the arguments of SettleManually.
type ManualParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// Stake is the amount held for the bet. It must be positive.
	Stake money.Amount
	// Payout is what the bet pays in all by the hand: zero for a loss, the
	// stake for a void, the stake times the odds for a win. It must not be
	// negative.
	Payout money.Amount
	// BetID is the bet, and the idempotency key of the settlement by hand:
	// a bet is settled by hand once.
	BetID uuid.UUID
	// Settled tells whether the bet has its first settlement, by a result
	// of the feed: the caller knows it, because it keeps the bet.
	Settled bool
}

// SettleManually settles a bet by hand (DEC-100168), under the key
// "manual:<bet_id>". A bet without a settlement gets its first one, a loss
// for a payout of zero and a win for any other, as Lose and Win make it. A
// settled bet gets a resettlement to the payout, the signed difference to
// what the bet has paid, as Resettle makes it: what the cash does not hold of
// the amount to take back goes to the debt. It refuses as those do: a first
// settlement of a bet whose hold is closed is ErrHoldClosed, a resettlement
// of a bet that has no settlement ErrNotSettled.
//
// A repeat gets the first operation back and moves nothing. A call with
// another payout than the first is not compared with it, as for Resettle:
// the bet keeps its outcome by hand, and the caller refuses another one
// before it comes here.
func SettleManually(ctx context.Context, tx pgx.Tx, p ManualParams) (_ Operation, err error) {
	key := manualKeyPrefix + ":" + p.BetID.String()
	betID := uuid.NullUUID{UUID: p.BetID, Valid: true}
	if err := checkPlayer(p.BrandID, p.PlayerID, p.Currency); err != nil {
		return Operation{}, fmt.Errorf("ledger: settlement by hand: %w", err)
	}
	switch {
	case p.BetID == uuid.Nil:
		return Operation{}, errors.New("ledger: settlement by hand: the bet is not set")
	case p.Stake.Sign() <= 0:
		return Operation{}, errors.New("ledger: settlement by hand: the stake must be positive")
	case p.Payout.Sign() < 0:
		return Operation{}, errors.New("ledger: settlement by hand: the payout must not be negative")
	}
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}
	if p.Settled {
		op := operation{kind: kindResettlement, key: key, betID: betID}
		// correct does not go through post, so the span starts here.
		ctx, span := startSpan(ctx, op.kind)
		defer func() { endSpan(span, err) }()
		payout := p.Payout
		return correct(ctx, tx, op, who, &payout)
	}
	if p.Payout.IsZero() {
		return lose(ctx, tx, operation{kind: kindLoss, key: key, betID: betID}, who, p.Stake)
	}
	return win(ctx, tx, operation{kind: kindWin, key: key, betID: betID}, who, p.Stake, p.Payout)
}

// VoidParams are the arguments of Void.
type VoidParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// BetID is the bet that is voided after its settlement, and the
	// idempotency key of the void: a bet is voided once.
	BetID uuid.UUID
}

// Void returns the stake of a bet that is voided after it was settled
// (DEC-100136). It moves the difference between the stake and what the
// operations of the bet have paid so far, as Resettle does with a new
// payout: from the house account of bets to the cash account of the player
// when the bet paid less than its stake, back when it paid more, what the
// cash does not hold going to the debt account. The stake is the one that
// left the hold of the bet, read from the ledger.
//
// It returns ErrNotSettled when the bet has no settlement for this player in
// this currency: a bet that is not settled is voided with Release. The
// operation is stored even when the bet paid exactly its stake and nothing
// moves. A repeat gets the first operation back and moves nothing.
func Void(ctx context.Context, tx pgx.Tx, p VoidParams) (_ Operation, err error) {
	op := operation{kind: kindVoid, key: string(kindVoid) + ":" + p.BetID.String(), betID: uuid.NullUUID{UUID: p.BetID, Valid: true}}
	ctx, span := startSpan(ctx, op.kind)
	defer func() { endSpan(span, err) }()
	if err := checkPlayer(p.BrandID, p.PlayerID, p.Currency); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.BetID == uuid.Nil {
		return Operation{}, fmt.Errorf("ledger: %s: the bet is not set", op.kind)
	}
	return correct(ctx, tx, op, party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}, nil)
}

// correct is Resettle and Void: it brings what a settled bet has paid to a
// target, the payout of a new version of the result or, when target is nil,
// the stake of the bet. It stores the operation first, under its key, and
// works out the transfers after: their amounts depend on what the bet has
// paid, which a repeat must not move again.
func correct(ctx context.Context, tx pgx.Tx, op operation, who party, target *money.Amount) (Operation, error) {
	queries := ledgerdb.New()
	// The stake of a settled bet left the hold account of its player, and
	// the player has a cash account: the stake came from it.
	hold, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountHold))
	if err != nil {
		return Operation{}, err
	}
	if !found {
		return Operation{}, ErrNotSettled
	}
	cash, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountCash))
	if err != nil {
		return Operation{}, err
	}
	if !found {
		return Operation{}, ErrNotSettled
	}

	// The lock on the cash account does two things beyond keeping the
	// balance in one piece with the hold. It fixes the balance the debt is
	// worked out from. And it puts the settlements of one bet in a row: a
	// win and every correction lock this account before they read or
	// change what the bet has paid, so no two of them work from the same
	// sum.
	balances, err := lockAccounts(ctx, tx, queries, op.kind, cash, hold)
	if err != nil {
		return Operation{}, err
	}

	// Read under the lock: only a correction of this player creates the
	// debt account, and it holds the same lock while it does.
	debt, hasDebt, err := findAccount(ctx, tx, queries, op.kind, who.account(accountDebt))
	if err != nil {
		return Operation{}, err
	}

	// What the first settlement took out of the hold: the stake, negative.
	// A loss or a win still in flight holds the two accounts locked above:
	// the lock has waited for it, and its entries are seen here. A bet that
	// has none is ErrNotSettled.
	heldOut, err := queries.SumEntriesOfBet(ctx, tx, ledgerdb.SumEntriesOfBetParams{
		BetID:      op.betID,
		Kinds:      []string{string(kindLoss), string(kindWin)},
		AccountIds: []int64{hold.id},
	})
	if err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: look for the first settlement of the bet: %w", op.kind, err)
	}
	if heldOut.IsZero() {
		return Operation{}, ErrNotSettled
	}

	result, inserted, err := insertOperation(ctx, tx, queries, op)
	if err != nil {
		return Operation{}, err
	}
	if !inserted {
		stored, err := queries.FindTxByKey(ctx, tx, op.key)
		if err != nil {
			return Operation{}, fmt.Errorf("ledger: %s: read the operation stored under the key: %w", op.kind, err)
		}
		// The version of the first settlement: that one is not corrected
		// by itself.
		if stored.Kind != string(op.kind) {
			return Operation{}, ErrKeyReused
		}
		return Operation{ID: stored.ID, CreatedAt: stored.CreatedAt, Repeated: true}, nil
	}

	goal := heldOut.Neg()
	if target != nil {
		goal = *target
	}

	// Paid so far: what the win and the corrections of the bet have put on
	// the cash of the player, less what they took back from the cash and
	// from the debt.
	paidTo := []int64{cash.id}
	if hasDebt {
		paidTo = append(paidTo, debt.id)
	}
	paid, err := queries.SumEntriesOfBet(ctx, tx, ledgerdb.SumEntriesOfBetParams{
		BetID:      op.betID,
		Kinds:      []string{string(kindWin), string(kindResettlement), string(kindVoid)},
		AccountIds: paidTo,
	})
	if err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: sum what the bet has paid: %w", op.kind, err)
	}

	difference := goal.Sub(paid)
	if difference.IsZero() {
		return result, nil
	}
	house, err := openAccount(ctx, tx, queries, op.kind, who.house(accountHouseBets))
	if err != nil {
		return Operation{}, err
	}

	var transfers []transfer
	if difference.Sign() > 0 {
		transfers = []transfer{{debit: house, credit: cash, amount: difference}}
	} else {
		// Take back from the cash what it holds, and the rest from the
		// debt account.
		takeBack := difference.Neg()
		fromCash := takeBack
		if balances[cash.id].Cmp(takeBack) < 0 {
			fromCash = balances[cash.id]
		}
		fromDebt := takeBack.Sub(fromCash)

		if fromCash.Sign() > 0 {
			transfers = append(transfers, transfer{debit: cash, credit: house, amount: fromCash})
		}
		if fromDebt.Sign() > 0 {
			// The debt account is not locked beforehand. Only the
			// corrections of this player change it, one at a time
			// behind the lock on the cash; and its row is locked here
			// after the cash, the same order for all of them.
			if !hasDebt {
				debt, err = openAccount(ctx, tx, queries, op.kind, who.account(accountDebt))
				if err != nil {
					return Operation{}, err
				}
			}
			transfers = append(transfers, transfer{debit: debt, credit: house, amount: fromDebt})
		}
	}
	for _, t := range transfers {
		if err := apply(ctx, tx, queries, op.kind, result.ID, t); err != nil {
			return Operation{}, err
		}
	}
	result.BalanceMoved = movesBalance(transfers)
	return result, nil
}
