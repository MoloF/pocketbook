package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// A bet's first settlement is a loss or a win: it takes the stake out of the
// hold, and a win pays out. Every later result version is a resettlement,
// which moves only the difference between the new payout and what was paid.
// The caller keeps the bet and knows which to call; the database refuses a
// second first settlement (ErrHoldClosed) and a second settlement by one
// version (ErrKeyReused, or the first operation again).

// LoseParams are the arguments of Lose.
type LoseParams struct {
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	// Stake is the amount held for the bet, in its currency. It must be
	// positive.
	Stake money.Money
	BetID ids.BetID
	// ResultVersion is the result version the bet is settled by, 1 or more.
	// With the bet it is the settlement's idempotency key.
	ResultVersion int64
}

// Lose settles a lost bet: the stake moves from the player's hold to the
// brand's bets account. Stake, player and currency must be the hold's:
// ErrNotHeld otherwise, and ErrHoldClosed for a bet released or settled.
func Lose(ctx context.Context, tx pgx.Tx, p LoseParams) (Operation, error) {
	op := operation{kind: kindLoss, key: settlementKey(p.BetID, p.ResultVersion), betID: uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}}
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Stake.Currency()}
	stake := p.Stake.Amount()
	if err := errors.Join(checkPlayer(who), checkSettlement(p.BetID, p.ResultVersion)); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if stake.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the stake must be positive", op.kind)
	}
	return lose(ctx, tx, op, who, stake)
}

// lose is Lose's work under op's key, whoever made it.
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
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	// Stake is the amount held for the bet, in its currency. It must be
	// positive.
	Stake money.Money
	// Payout is what the player gets in the stake's currency, the stake
	// included. It must be positive: a bet that pays nothing is a loss.
	Payout money.Amount
	BetID  ids.BetID
	// ResultVersion is the result version the bet is settled by, 1 or more.
	// With the bet it is the settlement's idempotency key.
	ResultVersion int64
}

// Win settles a won bet in one operation of two transfers: the stake from
// the player's hold to the brand's bets account, then the payout from there
// to the player's cash. It refuses like Lose.
func Win(ctx context.Context, tx pgx.Tx, p WinParams) (Operation, error) {
	op := operation{kind: kindWin, key: settlementKey(p.BetID, p.ResultVersion), betID: uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}}
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Stake.Currency()}
	stake := p.Stake.Amount()
	if err := errors.Join(checkPlayer(who), checkSettlement(p.BetID, p.ResultVersion)); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if stake.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the stake must be positive", op.kind)
	}
	if p.Payout.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the payout must be positive", op.kind)
	}
	return win(ctx, tx, op, who, stake, p.Payout)
}

// win is Win's work under op's key, whoever made it.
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
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	// Payout is the bet's whole payout by the new result version, in the
	// bet's currency, not an addition to what was paid: zero when the bet
	// lost after all. It must not be negative.
	Payout money.Money
	BetID  ids.BetID
	// ResultVersion is the new result version, 1 or more. With the bet it
	// is the resettlement's idempotency key.
	ResultVersion int64
}

// Resettle corrects a bet's settlement by a new result version. It moves
// the difference between the new payout and what the bet's operations have
// paid: from the brand's bets account to the player's cash when the payout
// grew, back when it shrank. What the cash cannot give back goes to the
// player's debt, so a resettlement is never refused for want of money.
//
// It returns ErrNotSettled when the bet has no first settlement for this
// player and currency, and ErrKeyReused for the first settlement's version.
//
// The operation is stored even when the payout did not change and it has
// no entries: its row keeps the version from being applied twice.
//
// A repeat is known by bet and version alone and not compared with the
// first call, whose payout the moved difference cannot give back: another
// payout for the same version gets the first operation and moves nothing.
func Resettle(ctx context.Context, tx pgx.Tx, p ResettleParams) (_ Operation, err error) {
	op := operation{kind: kindResettlement, key: settlementKey(p.BetID, p.ResultVersion), betID: uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}}
	// correct does not go through post, so the span starts here.
	ctx, span := startSpan(ctx, op.kind)
	defer func() { endSpan(span, err) }()
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Payout.Currency()}
	payout := p.Payout.Amount()
	if err := errors.Join(checkPlayer(who), checkSettlement(p.BetID, p.ResultVersion)); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if payout.Sign() < 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the payout must not be negative", op.kind)
	}
	return correct(ctx, tx, op, who, &payout)
}

// ManualParams are the arguments of SettleManually.
type ManualParams struct {
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	// Stake is the amount held for the bet, in its currency. It must be
	// positive.
	Stake money.Money
	// Payout is the bet's whole payout by hand, in the stake's currency:
	// zero for a loss, the stake for a void, stake times odds for a win. It
	// must not be negative.
	Payout money.Amount
	// BetID is the bet, and the idempotency key of the settlement by hand:
	// a bet is settled by hand once.
	BetID ids.BetID
	// Settled tells whether the bet has its first settlement by a feed
	// result; the caller keeps the bet and knows.
	Settled bool
}

// SettleManually settles a bet by hand under the key "manual:<bet_id>". A
// bet without a settlement gets its first one, a loss for a zero payout and
// a win otherwise, made and refused as Lose and Win make them. A settled bet
// gets a resettlement to the payout, made and refused as Resettle makes it,
// the debt included.
//
// A repeat gets the first operation and moves nothing. As for Resettle,
// another payout is not compared with the first: the caller refuses a
// second outcome before it comes here.
func SettleManually(ctx context.Context, tx pgx.Tx, p ManualParams) (_ Operation, err error) {
	key := manualKeyPrefix + ":" + p.BetID.String()
	betID := uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Stake.Currency()}
	stake := p.Stake.Amount()
	if err := checkPlayer(who); err != nil {
		return Operation{}, fmt.Errorf("ledger: settlement by hand: %w", err)
	}
	switch {
	case p.BetID.UUID == uuid.Nil:
		return Operation{}, errors.New("ledger: settlement by hand: the bet is not set")
	case stake.Sign() <= 0:
		return Operation{}, errors.New("ledger: settlement by hand: the stake must be positive")
	case p.Payout.Sign() < 0:
		return Operation{}, errors.New("ledger: settlement by hand: the payout must not be negative")
	}
	if p.Settled {
		op := operation{kind: kindResettlement, key: key, betID: betID}
		// correct does not go through post, so the span starts here.
		ctx, span := startSpan(ctx, op.kind)
		defer func() { endSpan(span, err) }()
		payout := p.Payout
		return correct(ctx, tx, op, who, &payout)
	}
	if p.Payout.IsZero() {
		return lose(ctx, tx, operation{kind: kindLoss, key: key, betID: betID}, who, stake)
	}
	return win(ctx, tx, operation{kind: kindWin, key: key, betID: betID}, who, stake, p.Payout)
}

// VoidParams are the arguments of Void.
type VoidParams struct {
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	// Currency is the bet's: Void reads the stake from the ledger.
	Currency money.Currency
	// BetID is the bet voided after its settlement, and the void's
	// idempotency key: a bet is voided once.
	BetID ids.BetID
}

// Void returns the stake of a bet voided after its settlement. Like
// Resettle with the stake as the payout, it moves the difference between the
// stake and what the bet's operations have paid, the debt included; the
// stake is what left the bet's hold, read from the ledger.
//
// It returns ErrNotSettled for a bet without a settlement for this player
// and currency, which Release voids instead. The operation is stored even
// when the bet paid exactly its stake and nothing moves; a repeat gets the
// first operation and moves nothing.
func Void(ctx context.Context, tx pgx.Tx, p VoidParams) (_ Operation, err error) {
	op := operation{kind: kindVoid, key: string(kindVoid) + ":" + p.BetID.String(), betID: uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}}
	ctx, span := startSpan(ctx, op.kind)
	defer func() { endSpan(span, err) }()
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}
	if err := checkPlayer(who); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.BetID.UUID == uuid.Nil {
		return Operation{}, fmt.Errorf("ledger: %s: the bet is not set", op.kind)
	}
	return correct(ctx, tx, op, who, nil)
}

// correct is Resettle and Void: it brings what a settled bet has paid to
// target, a new version's payout, or the stake when target is nil. It
// stores the operation under its key first and works the transfers out
// after: their amounts depend on what the bet has paid, which a repeat must
// not move again.
func correct(ctx context.Context, tx pgx.Tx, op operation, who party, target *money.Amount) (Operation, error) {
	queries := ledgerdb.New()
	bet, err := lockSettledBet(ctx, tx, queries, op, who)
	if err != nil {
		return Operation{}, err
	}

	result, inserted, err := insertOperation(ctx, tx, queries, op)
	if err != nil {
		return Operation{}, err
	}
	if !inserted {
		return storedCorrection(ctx, tx, queries, op)
	}

	goal := bet.stake
	if target != nil {
		goal = *target
	}
	paid, err := bet.paid(ctx, tx, queries)
	if err != nil {
		return Operation{}, err
	}
	transfers, err := bet.transfersBy(ctx, tx, queries, goal.Sub(paid))
	if err != nil {
		return Operation{}, err
	}
	if err := applyAll(ctx, tx, queries, op.kind, result.ID, transfers); err != nil {
		return Operation{}, err
	}
	result.BalanceMoved = movesBalance(transfers)
	return result, nil
}

// settledBet is what a correction works from: the player's accounts, their
// balances under the lock, and the stake the first settlement took out of
// the hold.
type settledBet struct {
	op       operation
	who      party
	cash     accountRow
	debt     accountRow
	hasDebt  bool
	balances map[int64]money.Amount
	stake    money.Amount
}

// lockSettledBet locks the player's cash and hold and reads the bet's first
// settlement; ErrNotSettled when there is none.
func lockSettledBet(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation, who party) (*settledBet, error) {
	// A settled bet's stake left the player's hold, and came from the
	// player's cash: both accounts exist.
	hold, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountHold))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotSettled
	}
	cash, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountCash))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotSettled
	}

	// Besides keeping the balance whole, the lock on the cash fixes the
	// balance the debt is worked out from, and queues the bet's settlements:
	// a win and every correction take it before they read or change what
	// the bet has paid, so no two work from the same sum.
	balances, err := lockAccounts(ctx, tx, queries, op.kind, cash, hold)
	if err != nil {
		return nil, err
	}

	// Read under the lock: only a correction of this player creates the
	// debt account, and it holds the same lock while it does.
	debt, hasDebt, err := findAccount(ctx, tx, queries, op.kind, who.account(accountDebt))
	if err != nil {
		return nil, err
	}

	// The first settlement's entries on the hold, the stake negated. A loss
	// or win still in flight holds the accounts locked above, so the lock
	// waited for it and its entries are seen here.
	heldOut, err := queries.SumEntriesOfBet(ctx, tx, ledgerdb.SumEntriesOfBetParams{
		BetID:      op.betID,
		Kinds:      []string{string(kindLoss), string(kindWin)},
		AccountIds: []int64{hold.id},
	})
	if err != nil {
		return nil, fmt.Errorf("ledger: %s: look for the first settlement of the bet: %w", op.kind, err)
	}
	if heldOut.IsZero() {
		return nil, ErrNotSettled
	}
	return &settledBet{
		op: op, who: who, cash: cash, debt: debt, hasDebt: hasDebt,
		balances: balances, stake: heldOut.Neg(),
	}, nil
}

// storedCorrection answers a correction whose key is taken: the stored
// operation as a repeat, or ErrKeyReused for the first settlement's own
// version, which is never corrected by itself.
func storedCorrection(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, op operation) (Operation, error) {
	stored, err := queries.FindTxByKey(ctx, tx, op.key)
	if err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: read the operation stored under the key: %w", op.kind, err)
	}
	if stored.Kind != string(op.kind) {
		return Operation{}, ErrKeyReused
	}
	return Operation{ID: ids.OperationID{UUID: stored.ID}, CreatedAt: stored.CreatedAt, Repeated: true}, nil
}

// paid sums what the bet has paid: its win and corrections on the player's
// cash, less what they took back from the cash and the debt.
func (b *settledBet) paid(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries) (money.Amount, error) {
	paidTo := []int64{b.cash.id}
	if b.hasDebt {
		paidTo = append(paidTo, b.debt.id)
	}
	paid, err := queries.SumEntriesOfBet(ctx, tx, ledgerdb.SumEntriesOfBetParams{
		BetID:      b.op.betID,
		Kinds:      []string{string(kindWin), string(kindResettlement), string(kindVoid)},
		AccountIds: paidTo,
	})
	if err != nil {
		return money.Amount{}, fmt.Errorf("ledger: %s: sum what the bet has paid: %w", b.op.kind, err)
	}
	return paid, nil
}

// transfersBy returns the transfers that move difference to the player:
// none for zero, from the brand's bets account when positive, taken back
// when negative.
func (b *settledBet) transfersBy(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, difference money.Amount) ([]transfer, error) {
	if difference.IsZero() {
		return nil, nil
	}
	house, err := openAccount(ctx, tx, queries, b.op.kind, b.who.house(accountHouseBets))
	if err != nil {
		return nil, err
	}
	if difference.Sign() > 0 {
		return []transfer{{debit: house, credit: b.cash, amount: difference}}, nil
	}
	return b.takeBack(ctx, tx, queries, house, difference.Neg())
}

// takeBack takes amount back to the house: from the cash as far as its
// locked balance goes, the rest from the debt.
func (b *settledBet) takeBack(ctx context.Context, tx pgx.Tx, queries *ledgerdb.Queries, house accountRow, amount money.Amount) ([]transfer, error) {
	fromCash := amount
	if b.balances[b.cash.id].Cmp(amount) < 0 {
		fromCash = b.balances[b.cash.id]
	}
	fromDebt := amount.Sub(fromCash)

	var transfers []transfer
	if fromCash.Sign() > 0 {
		transfers = append(transfers, transfer{debit: b.cash, credit: house, amount: fromCash})
	}
	if fromDebt.Sign() <= 0 {
		return transfers, nil
	}
	// The debt account is not locked beforehand: only this player's
	// corrections change it, one at a time behind the cash's lock, and its
	// row is locked by the debit after the cash, in the same order for all.
	debt := b.debt
	if !b.hasDebt {
		var err error
		if debt, err = openAccount(ctx, tx, queries, b.op.kind, b.who.account(accountDebt)); err != nil {
			return nil, err
		}
	}
	return append(transfers, transfer{debit: debt, credit: house, amount: fromDebt}), nil
}
