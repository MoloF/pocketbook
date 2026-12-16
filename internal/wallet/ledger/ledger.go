// Package ledger moves money between the accounts of wallet-service. An
// operation is one row of wallet.ledger_tx and the entries of its transfers;
// a transfer is two entries with the same amount and opposite signs. Money
// is never created or lost, it passes from one account to another.
//
// The seven operations are the rows of the table in MEC-LEDGER:
//
//	Deposit   house:deposits -> player:cash
//	Reserve   player:cash    -> player:hold
//	Release   player:hold    -> player:cash
//	Lose      player:hold    -> house:bets
//	Win       player:hold    -> house:bets (the stake), house:bets -> player:cash (the payout)
//	Resettle  house:bets     -> player:cash or back: the difference to what was paid
//	Void      house:bets     -> player:cash or back: the difference to the stake
//
// # The contract with the caller
//
// Every function works inside the transaction it is given and neither
// commits it nor rolls it back: the operation exists once the caller
// commits.
//
// The transaction must run at READ COMMITTED, the default of PostgreSQL. An
// operation that waited for a row or for a key then reads what the one
// before it committed. At a stricter level that wait ends with a
// serialization failure instead. The level is not checked at run time: the
// check would be one more query on the hot path.
//
// A call that does not make its operation ends in one of three ways, and
// they differ in what is left of the transaction:
//
//   - A refusal, one of the five errors of this package: the transaction is
//     still usable. No SQL command failed, no money moved and no operation
//     was stored.
//   - A refused argument: an id that is not set, an amount below what the
//     operation takes, a currency or a deposit key that is empty, too long
//     or not text, a version of a result below 1. Every argument is checked
//     before the first query, so the transaction is untouched and still
//     usable, and nothing was written. Such an error is none of the five
//     and has no value to compare it with: it tells the caller, in words,
//     of a bug of its own.
//   - Any other error: a failed SQL command, a cancelled context, a state
//     of the ledger the code did not expect. The transaction can only be
//     rolled back.
//
// A caller that does not tell the last two apart rolls back after both,
// which is always safe. One thing that reads like an argument is not
// checked here: an amount, or a balance it leads to, that numeric(36,18)
// cannot hold is refused by the column, and that is a failed command.
//
// The order of the versions of a result is the caller's to keep. The ledger
// makes sure a bet is settled once by one version, and nothing more: it
// does not know which version is the latest, and Resettle moves the money
// for any version whose key is free, an older one than the last applied
// included. A caller that gets a late version must not pass it on.
//
// # Currencies
//
// A player has a balance in every currency it has had money in, and the
// balances have nothing to do with each other: there are no rates and no
// conversion. Every operation is given its currency by the caller and works
// in that one currency only: the accounts of the player and of the house it
// touches are all made from the same value (party). A currency is a string
// of 1 to 8 bytes to the ledger, any text PostgreSQL can store; which
// currencies exist is not its business.
//
// A bet lives in the currency it was held in. Release, Lose and Win check
// that the bet has a hold of the amount they name on the hold account of
// the player in the currency they name (ErrNotHeld otherwise), and Resettle
// that the stake left that account (ErrNotSettled otherwise).
//
// # What the database does not let in
//
// The rules that keep money from being moved twice are unique indexes of
// wallet.ledger_tx, not checks in this code: a row that breaks one cannot
// be inserted by anybody.
//
//   - The idempotency key is unique. It is stored with a prefix: "deposit:",
//     "hold:", "release:" and "void:" for four of the operations, and
//     "settle:" with the bet and the version of the result for Lose, Win
//     and Resettle alike. So a bet is held once, released once and voided
//     once, and it is settled once by one version of the result, whatever
//     the outcome. A settlement by hand, a loss, a win or a resettlement,
//     is stored under "manual:" and the bet: a bet is settled by hand once.
//   - A bet has at most one operation among release, loss and win: the
//     money held for it leaves the hold once.
//
// An operation is inserted with ON CONFLICT DO NOTHING, and the insert
// itself says whether it is new. A call that finds its key taken writes
// nothing: it gets the first operation back when it asks for the same
// thing, and ErrKeyReused when it does not.
//
// One rule the database does not keep: operations and entries are only
// added, a correction is a new operation. The role of the service owns the
// tables and could change a row. The rule holds because no query in
// queries.sql updates or deletes one, and a test reads the file to make
// sure.
//
// # Accounts
//
// Nobody opens an account beforehand: an operation creates the accounts it
// needs, in its currency. The exception is the account of a player that an
// operation debits: when it does not exist there is nothing to take, and
// the operation is refused. A refused operation can leave behind the empty
// account it was going to credit.
//
// The house accounts of all brands have one owner, a fixed id that no
// player has. They have entries and no balance: see account.isHouse.
//
// The cash and the hold of a player never go below zero. What a
// resettlement has to take back and the cash does not hold goes to the debt
// account of the player, the only balance that may be negative. Nothing
// pays a debt off by itself: later deposits and payouts go to the cash.
//
// # Locks
//
// Only rows of wallet.accounts are locked, and only those of the player the
// operation is about. Every operation locks both accounts of the balance of
// the player in its currency, the cash and the hold, before it moves
// anything, the smaller id first, whichever is debited: the balance is the
// two of them, and its version is the sum of their versions (MEC-LEDGER,
// «Версия баланса»). Two operations of one player in one currency
// therefore queue up one behind the other, never read the same version of
// the balance and never wait for each other in a circle. The debt account
// is locked by the debit that changes it, after the two. The order holds
// inside one operation only: a transaction that runs several operations
// takes the locks of each in turn, and the order of those operations is the
// caller's to keep.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// operationKind is the kind of an operation, the value of
// wallet.ledger_tx.kind. The column is plain text: the list of kinds lives
// here and not in the database. The values are data: a kind that has rows
// is never renamed.
type operationKind string

const (
	kindDeposit      operationKind = "deposit"
	kindHold         operationKind = "hold"
	kindRelease      operationKind = "release"
	kindLoss         operationKind = "loss"
	kindWin          operationKind = "win"
	kindResettlement operationKind = "resettlement"
	kindVoid         operationKind = "void"
)

// closesHold reports whether an operation of this kind takes the money of a
// bet out of the hold. The unique index ledger_tx_bet_closed_once_idx names
// the same three kinds: a bet has one such operation at most.
func (k operationKind) closesHold() bool {
	return k == kindRelease || k == kindLoss || k == kindWin
}

// settlementKeyPrefix starts the key of a loss, a win and a resettlement.
// The three share it, and not the name of their kind, so that the unique
// key allows one settlement of a bet by one version of the result.
const settlementKeyPrefix = "settle"

// manualKeyPrefix starts the key of a settlement by hand, whichever of the
// three kinds it is: a bet is settled by hand once (DEC-100168).
const manualKeyPrefix = "manual"

// accountKind is the kind of an account, the value of wallet.accounts.kind.
// Plain text in the database and data, like operationKind.
type accountKind string

const (
	accountCash          accountKind = "cash"
	accountHold          accountKind = "hold"
	accountDebt          accountKind = "debt"
	accountHouseBets     accountKind = "house_bets"
	accountHouseDeposits accountKind = "house_deposits"
)

// houseOwnerID is the owner_id of every house account; the brand and the
// currency tell the house accounts apart. It is not the zero UUID on
// purpose: a player id that was never set must not turn into the house.
var houseOwnerID = uuid.MustParse("00000000-0000-0000-0000-000000000001")

// maxCurrencyLength is the width of wallet.accounts.currency, varchar(8).
const maxCurrencyLength = 8

// maxDepositKeyLength is the longest idempotency key Deposit takes, in
// bytes. The key goes into the unique index of wallet.ledger_tx, and a row
// of a B-tree index holds about 2700 bytes: a longer key fails the insert,
// and with it the transaction of the caller. The limit is far below that
// and far above a key of the form "<brand_id>:<player_id>:<key of the
// client>". The keys of the other operations are made here, of a bet id and
// a version, and are short by themselves.
const maxDepositKeyLength = 512

// Operation is a row of wallet.ledger_tx as the ledger functions return it.
type Operation struct {
	ID        uuid.UUID
	CreatedAt time.Time
	// Repeated is true when an earlier call with the same key made the
	// operation and this call wrote nothing.
	Repeated bool
	// BalanceMoved is true when this call moved money on the cash or the
	// hold account of the player: the balance has a new state and a greater
	// version. False for a repeat, and for an operation whose transfers
	// touch neither, such as a resettlement that took everything back from
	// the debt.
	BalanceMoved bool
}

// DepositParams are the arguments of Deposit.
type DepositParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// Amount must be positive.
	Amount money.Amount
	// IdempotencyKey tells this deposit from every other deposit, of any
	// player. The ledger stores it after the prefix "deposit:" and adds
	// nothing else: a key chosen by a client comes here already joined with
	// the brand and the player, "<brand_id>:<player_id>:<key of the client>".
	// It is text of 1 to maxDepositKeyLength bytes.
	IdempotencyKey string
}

// Deposit moves the amount from the house account of deposits to the cash
// account of the player.
func Deposit(ctx context.Context, tx pgx.Tx, p DepositParams) (Operation, error) {
	op := operation{kind: kindDeposit, key: string(kindDeposit) + ":" + p.IdempotencyKey}
	if err := checkPlayer(p.BrandID, p.PlayerID, p.Currency); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Amount.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the amount must be positive", op.kind)
	}
	if p.IdempotencyKey == "" {
		return Operation{}, fmt.Errorf("ledger: %s: the idempotency key is empty", op.kind)
	}
	if len(p.IdempotencyKey) > maxDepositKeyLength {
		return Operation{}, fmt.Errorf("ledger: %s: the idempotency key is longer than %d bytes", op.kind, maxDepositKeyLength)
	}
	if !storable(p.IdempotencyKey) {
		return Operation{}, fmt.Errorf("ledger: %s: the idempotency key is not text the database can store", op.kind)
	}

	queries := ledgerdb.New()
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}
	house, err := openAccount(ctx, tx, queries, op.kind, who.house(accountHouseDeposits))
	if err != nil {
		return Operation{}, err
	}
	cash, err := openAccount(ctx, tx, queries, op.kind, who.account(accountCash))
	if err != nil {
		return Operation{}, err
	}

	// A deposit cannot be refused, and still locks the hold too: the two
	// accounts are the balance its BalanceChanged reports.
	hold, err := openAccount(ctx, tx, queries, op.kind, who.account(accountHold))
	if err != nil {
		return Operation{}, err
	}
	balances, err := lockAccounts(ctx, tx, queries, op.kind, cash, hold)
	if err != nil {
		return Operation{}, err
	}
	return post(ctx, tx, queries, op, []transfer{{debit: house, credit: cash, amount: p.Amount}}, balances)
}

// ReserveParams are the arguments of Reserve.
type ReserveParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// Amount must be positive.
	Amount money.Amount
	// BetID is the bet the money is held for, and the idempotency key of
	// the hold: one bet holds money once.
	BetID uuid.UUID
}

// Reserve holds the amount for a bet: it moves it from the cash account of
// the player to the hold account. It returns ErrInsufficientFunds when the
// cash account does not hold the amount.
func Reserve(ctx context.Context, tx pgx.Tx, p ReserveParams) (Operation, error) {
	op := operation{kind: kindHold, key: string(kindHold) + ":" + p.BetID.String(), betID: uuid.NullUUID{UUID: p.BetID, Valid: true}}
	if err := checkPlayer(p.BrandID, p.PlayerID, p.Currency); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Amount.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the amount must be positive", op.kind)
	}
	if p.BetID == uuid.Nil {
		return Operation{}, fmt.Errorf("ledger: %s: the bet is not set", op.kind)
	}

	queries := ledgerdb.New()
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}
	cash, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountCash))
	if err != nil {
		return Operation{}, err
	}
	if !found {
		return Operation{}, ErrInsufficientFunds
	}
	hold, err := openAccount(ctx, tx, queries, op.kind, who.account(accountHold))
	if err != nil {
		return Operation{}, err
	}

	balances, err := lockAccounts(ctx, tx, queries, op.kind, cash, hold)
	if err != nil {
		return Operation{}, err
	}
	return post(ctx, tx, queries, op, []transfer{{debit: cash, credit: hold, amount: p.Amount}}, balances)
}

// ReleaseParams are the arguments of Release.
type ReleaseParams struct {
	BrandID  uuid.UUID
	PlayerID uuid.UUID
	Currency string
	// Amount must be positive.
	Amount money.Amount
	// BetID is the bet whose hold is released, and the idempotency key of
	// the release: the hold of one bet is released once.
	BetID uuid.UUID
}

// Release returns the amount held for a bet that is voided before it is
// settled: it moves it from the hold account of the player back to the cash
// account. The amount, the player and the currency are those of the hold:
// it returns ErrNotHeld when the bet has no such hold, and ErrHoldClosed
// when the bet is settled already.
func Release(ctx context.Context, tx pgx.Tx, p ReleaseParams) (Operation, error) {
	op := operation{kind: kindRelease, key: string(kindRelease) + ":" + p.BetID.String(), betID: uuid.NullUUID{UUID: p.BetID, Valid: true}}
	if err := checkPlayer(p.BrandID, p.PlayerID, p.Currency); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Amount.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the amount must be positive", op.kind)
	}
	if p.BetID == uuid.Nil {
		return Operation{}, fmt.Errorf("ledger: %s: the bet is not set", op.kind)
	}

	queries := ledgerdb.New()
	who := party{brandID: p.BrandID, playerID: p.PlayerID, currency: p.Currency}
	hold, found, err := findAccount(ctx, tx, queries, op.kind, who.account(accountHold))
	if err != nil {
		return Operation{}, err
	}
	if !found {
		return Operation{}, ErrNotHeld
	}
	if err := checkHeld(ctx, tx, queries, op, hold, p.Amount); err != nil {
		return Operation{}, err
	}
	cash, err := openAccount(ctx, tx, queries, op.kind, who.account(accountCash))
	if err != nil {
		return Operation{}, err
	}

	balances, err := lockAccounts(ctx, tx, queries, op.kind, hold, cash)
	if err != nil {
		return Operation{}, err
	}
	return post(ctx, tx, queries, op, []transfer{{debit: hold, credit: cash, amount: p.Amount}}, balances)
}

// settlementKey is the key Lose, Win and Resettle store for a bet and a
// version of its result.
func settlementKey(betID uuid.UUID, resultVersion int64) string {
	return settlementKeyPrefix + ":" + betID.String() + ":" + strconv.FormatInt(resultVersion, 10)
}

// checkPlayer checks what every operation is given, before any query: a
// value the database would reject aborts the transaction of the caller, and
// a value it would accept (a player that was never set) puts money on an
// account nobody owns.
func checkPlayer(brandID, playerID uuid.UUID, currency string) error {
	switch {
	case brandID == uuid.Nil:
		return errors.New("the brand is not set")
	case playerID == uuid.Nil:
		return errors.New("the player is not set")
	case playerID == houseOwnerID:
		return errors.New("the player has the id of the house accounts")
	case currency == "" || len(currency) > maxCurrencyLength:
		return fmt.Errorf("the currency must be 1 to %d bytes long", maxCurrencyLength)
	case !storable(currency):
		return errors.New("the currency is not text the database can store")
	}
	return nil
}

// storable reports whether PostgreSQL takes the string as a value of a text
// column: it must be valid UTF-8 and have no zero byte. The database refuses
// any other string with an error, and that error would abort the
// transaction of the caller, where a refused argument must leave it usable.
func storable(s string) bool {
	return utf8.ValidString(s) && !strings.Contains(s, "\x00")
}

// checkSettlement checks what Lose, Win and Resettle are given beyond the
// player. Versions of a result start at 1.
func checkSettlement(betID uuid.UUID, resultVersion int64) error {
	switch {
	case betID == uuid.Nil:
		return errors.New("the bet is not set")
	case resultVersion < 1:
		return errors.New("the version of the result must be 1 or more")
	}
	return nil
}
