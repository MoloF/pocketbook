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
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// operationKind is wallet.ledger_tx.kind. The column is plain text and the
// list lives here; the values are data, so a kind that has rows is never
// renamed.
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

// closesHold reports whether the kind takes a bet's money out of the hold.
// The unique index ledger_tx_bet_closed_once_idx names the same three kinds:
// a bet has one such operation at most.
func (k operationKind) closesHold() bool {
	return k == kindRelease || k == kindLoss || k == kindWin
}

// settlementKeyPrefix starts the key of a loss, a win and a resettlement
// alike. So the unique key lets a bet be settled once per result version,
// whatever the outcome.
const settlementKeyPrefix = "settle"

// manualKeyPrefix starts the key of a settlement by hand, whichever kind it
// is: a bet is settled by hand once.
const manualKeyPrefix = "manual"

// accountKind is wallet.accounts.kind: plain text, data like operationKind.
type accountKind string

const (
	accountCash          accountKind = "cash"
	accountHold          accountKind = "hold"
	accountDebt          accountKind = "debt"
	accountHouseBets     accountKind = "house_bets"
	accountHouseDeposits accountKind = "house_deposits"
)

// houseOwnerID owns every house account; brand and currency tell them
// apart. It is not the zero UUID so that a player id never set does not
// turn into the house.
var houseOwnerID = uuid.MustParse("00000000-0000-0000-0000-000000000001")

// maxCurrencyLength is the width of wallet.accounts.currency, varchar(8).
const maxCurrencyLength = 8

// maxDepositKeyLength bounds Deposit's key, in bytes. The key goes into a
// B-tree index whose row holds about 2700 bytes, and a longer key would fail
// the insert and the caller's transaction with it. The bound is far above
// "<brand_id>:<player_id>:<client key>"; the other operations build short
// keys of a bet id and a version.
const maxDepositKeyLength = 512

// Operation is a wallet.ledger_tx row as the ledger functions return it.
type Operation struct {
	ID        ids.OperationID
	CreatedAt time.Time
	// Repeated is true when an earlier call with the same key made the
	// operation and this call wrote nothing.
	Repeated bool
	// BalanceMoved is true when this call moved money on the player's cash
	// or hold: the balance has a new state and a greater version. False for
	// a repeat, and for transfers that touch neither, such as a
	// resettlement taken back from the debt whole.
	BalanceMoved bool
}

// DepositParams are the arguments of Deposit.
type DepositParams struct {
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	Currency string
	// Amount must be positive.
	Amount money.Amount
	// IdempotencyKey tells this deposit from any other player's. The ledger
	// stores it after "deposit:" and adds nothing, so a client's key comes
	// already joined with brand and player:
	// "<brand_id>:<player_id>:<client key>". 1 to maxDepositKeyLength bytes
	// of text.
	IdempotencyKey string
}

// Deposit moves the amount from the brand's deposits account to the
// player's cash.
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

	// A deposit is never refused and still locks the hold: cash and hold
	// are the balance its BalanceChanged reports.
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
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	Currency string
	// Amount must be positive.
	Amount money.Amount
	// BetID is the bet the money is held for, and the hold's idempotency
	// key: a bet holds money once.
	BetID ids.BetID
}

// Reserve holds the amount for a bet, moving it from the player's cash to
// the hold. It returns ErrInsufficientFunds when the cash falls short.
func Reserve(ctx context.Context, tx pgx.Tx, p ReserveParams) (Operation, error) {
	op := operation{kind: kindHold, key: string(kindHold) + ":" + p.BetID.String(), betID: uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}}
	if err := checkPlayer(p.BrandID, p.PlayerID, p.Currency); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Amount.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the amount must be positive", op.kind)
	}
	if p.BetID.UUID == uuid.Nil {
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
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	Currency string
	// Amount must be positive.
	Amount money.Amount
	// BetID is the bet whose hold is released, and the release's
	// idempotency key: a bet's hold is released once.
	BetID ids.BetID
}

// Release returns a bet's held amount to the player's cash when the bet is
// voided before its settlement. Amount, player and currency must be the
// hold's: ErrNotHeld otherwise, and ErrHoldClosed for a settled bet.
func Release(ctx context.Context, tx pgx.Tx, p ReleaseParams) (Operation, error) {
	op := operation{kind: kindRelease, key: string(kindRelease) + ":" + p.BetID.String(), betID: uuid.NullUUID{UUID: p.BetID.UUID, Valid: true}}
	if err := checkPlayer(p.BrandID, p.PlayerID, p.Currency); err != nil {
		return Operation{}, fmt.Errorf("ledger: %s: %w", op.kind, err)
	}
	if p.Amount.Sign() <= 0 {
		return Operation{}, fmt.Errorf("ledger: %s: the amount must be positive", op.kind)
	}
	if p.BetID.UUID == uuid.Nil {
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
// result version.
func settlementKey(betID ids.BetID, resultVersion int64) string {
	return settlementKeyPrefix + ":" + betID.String() + ":" + strconv.FormatInt(resultVersion, 10)
}

// checkPlayer checks what every operation is given, before any query. A
// value the database rejects would abort the caller's transaction, and one
// it accepts, such as a player never set, would put money on an account
// nobody owns.
func checkPlayer(brandID ids.BrandID, playerID ids.PlayerID, currency string) error {
	switch {
	case brandID.UUID == uuid.Nil:
		return errors.New("the brand is not set")
	case playerID.UUID == uuid.Nil:
		return errors.New("the player is not set")
	case playerID.UUID == houseOwnerID:
		return errors.New("the player has the id of the house accounts")
	case currency == "" || len(currency) > maxCurrencyLength:
		return fmt.Errorf("the currency must be 1 to %d bytes long", maxCurrencyLength)
	case !storable(currency):
		return errors.New("the currency is not text the database can store")
	}
	return nil
}

// storable reports whether PostgreSQL takes s as text: valid UTF-8 without a
// zero byte. The database refuses anything else with an error that would
// abort the caller's transaction, where a refused argument must leave it
// usable.
func storable(s string) bool {
	return utf8.ValidString(s) && !strings.Contains(s, "\x00")
}

// checkSettlement checks what Lose, Win and Resettle take beyond the player.
// Result versions start at 1.
func checkSettlement(betID ids.BetID, resultVersion int64) error {
	switch {
	case betID.UUID == uuid.Nil:
		return errors.New("the bet is not set")
	case resultVersion < 1:
		return errors.New("the version of the result must be 1 or more")
	}
	return nil
}
