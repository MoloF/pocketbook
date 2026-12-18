package ledger

import (
	"context"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// amount is for the sums a test itself wrote down.
func amount(t *testing.T, s string) money.Amount {
	t.Helper()
	a, err := money.Parse(s)
	if err != nil {
		t.Fatalf("money.Parse(%q): %v", s, err)
	}
	return a
}

// call is one call of the ledger, waiting for a transaction to run in.
type call func(tx pgx.Tx) (Operation, error)

// commit runs the call in a transaction of its own: committed when the
// ledger accepts the call, rolled back when it returns an error.
func commit(ctx context.Context, pool *pgxpool.Pool, c call) (Operation, error) {
	var op Operation
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		op, err = c(tx)
		return err
	})
	return op, err
}

// player is one player of a test, in one brand and one currency, and the
// database the test works in. The currency is its code as the test wrote
// it, which may be no currency the ledger can be handed.
type player struct {
	t        *testing.T
	ctx      context.Context
	pool     *pgxpool.Pool
	brandID  ids.BrandID
	playerID ids.PlayerID
	currency string
}

// newPlayer gives the test a database of its own and a player in it.
func newPlayer(t *testing.T, conns int32) *player {
	t.Helper()
	ctx := testContext(t)
	return &player{
		t:        t,
		ctx:      ctx,
		pool:     newDatabase(ctx, t, conns),
		brandID:  ids.BrandID{UUID: uuid.Must(uuid.NewV7())},
		playerID: ids.PlayerID{UUID: uuid.Must(uuid.NewV7())},
		currency: "EUR",
	}
}

// another returns a second player of the same brand, in the same database.
func (p *player) another() *player {
	other := *p
	other.playerID = ids.PlayerID{UUID: uuid.Must(uuid.NewV7())}
	return &other
}

// with returns the same player for a subtest: what goes wrong is reported
// to t.
func (p *player) with(t *testing.T) *player {
	sub := *p
	sub.t = t
	return &sub
}

// in returns the same player with another currency.
func (p *player) in(currency string) *player {
	other := *p
	other.currency = currency
	return &other
}

// currencyOf is the player's currency as a call hands it to the ledger: the
// empty code is the zero Currency, which only the ledger refuses.
func (p *player) currencyOf() (money.Currency, error) {
	if p.currency == "" {
		return money.Currency{}, nil
	}
	return money.ParseCurrency(p.currency)
}

// moneyOf is the sum in the player's currency: the zero Money for no
// currency, which money.New does not make.
func (p *player) moneyOf(sum string) (money.Money, error) {
	currency, err := p.currencyOf()
	if err != nil || currency.IsZero() {
		return money.Money{}, err
	}
	return money.New(amount(p.t, sum), currency)
}

// The calls of the six operations for the player.

func (p *player) deposit(sum, key string) call {
	return func(tx pgx.Tx) (Operation, error) {
		deposit, err := p.moneyOf(sum)
		if err != nil {
			return Operation{}, err
		}
		return Deposit(p.ctx, tx, DepositParams{BrandID: p.brandID, PlayerID: p.playerID, Money: deposit, IdempotencyKey: key})
	}
}

func (p *player) hold(betID uuid.UUID, sum string) call {
	return func(tx pgx.Tx) (Operation, error) {
		stake, err := p.moneyOf(sum)
		if err != nil {
			return Operation{}, err
		}
		return Reserve(p.ctx, tx, ReserveParams{BrandID: p.brandID, PlayerID: p.playerID, Stake: stake, BetID: ids.BetID{UUID: betID}})
	}
}

func (p *player) release(betID uuid.UUID, sum string) call {
	return func(tx pgx.Tx) (Operation, error) {
		stake, err := p.moneyOf(sum)
		if err != nil {
			return Operation{}, err
		}
		return Release(p.ctx, tx, ReleaseParams{BrandID: p.brandID, PlayerID: p.playerID, Stake: stake, BetID: ids.BetID{UUID: betID}})
	}
}

func (p *player) lose(betID uuid.UUID, version int64, sum string) call {
	return func(tx pgx.Tx) (Operation, error) {
		stake, err := p.moneyOf(sum)
		if err != nil {
			return Operation{}, err
		}
		return Lose(p.ctx, tx, LoseParams{BrandID: p.brandID, PlayerID: p.playerID, Stake: stake, BetID: ids.BetID{UUID: betID}, ResultVersion: version})
	}
}

func (p *player) win(betID uuid.UUID, version int64, sum, payout string) call {
	return func(tx pgx.Tx) (Operation, error) {
		stake, err := p.moneyOf(sum)
		if err != nil {
			return Operation{}, err
		}
		return Win(p.ctx, tx, WinParams{BrandID: p.brandID, PlayerID: p.playerID, Stake: stake, Payout: amount(p.t, payout), BetID: ids.BetID{UUID: betID}, ResultVersion: version})
	}
}

func (p *player) resettle(betID uuid.UUID, version int64, sum string) call {
	return func(tx pgx.Tx) (Operation, error) {
		payout, err := p.moneyOf(sum)
		if err != nil {
			return Operation{}, err
		}
		return Resettle(p.ctx, tx, ResettleParams{BrandID: p.brandID, PlayerID: p.playerID, Payout: payout, BetID: ids.BetID{UUID: betID}, ResultVersion: version})
	}
}

func (p *player) void(betID uuid.UUID) call {
	return func(tx pgx.Tx) (Operation, error) {
		currency, err := p.currencyOf()
		if err != nil {
			return Operation{}, err
		}
		return Void(p.ctx, tx, VoidParams{BrandID: p.brandID, PlayerID: p.playerID, Currency: currency, BetID: ids.BetID{UUID: betID}})
	}
}

// do makes a call the ledger must accept as a new operation.
func (p *player) do(c call) Operation {
	p.t.Helper()
	op, err := commit(p.ctx, p.pool, c)
	if err != nil {
		p.t.Fatalf("the ledger did not accept the call: %v", err)
	}
	if op.Repeated || op.ID.UUID == uuid.Nil || op.CreatedAt.IsZero() {
		p.t.Fatalf("the ledger returned %+v, want a new operation with an id and a time", op)
	}
	return op
}

// refused makes a call the ledger must refuse with the error want, and
// checks that the refusal left no operation and no entry behind.
func (p *player) refused(c call, want error) {
	p.t.Helper()
	before := p.rows()
	_, err := commit(p.ctx, p.pool, c)
	if !errors.Is(err, want) {
		p.t.Errorf("error = %v, want %v", err, want)
	}
	if after := p.rows(); after != before {
		p.t.Errorf("the refused call left %+v, want %+v as before it", after, before)
	}
}

// repeated makes a call the ledger must answer with the operation first,
// and checks that it wrote nothing.
func (p *player) repeated(c call, first Operation) {
	p.t.Helper()
	before := p.rows()
	again, err := commit(p.ctx, p.pool, c)
	if err != nil {
		p.t.Fatalf("the repeat: %v", err)
	}
	if again.ID != first.ID || !again.CreatedAt.Equal(first.CreatedAt) {
		p.t.Errorf("the repeat returned operation %s of %s, want the first one: %s of %s", again.ID, again.CreatedAt, first.ID, first.CreatedAt)
	}
	if !again.Repeated {
		p.t.Error("the repeat is not reported as one")
	}
	if after := p.rows(); after != before {
		p.t.Errorf("the repeat left %+v, want %+v as before it", after, before)
	}
}

// The accounts of the player, and the house accounts of its brand, in a
// currency the ledger took.

func (p *player) account(kind accountKind) account {
	return account{brandID: p.brandID.UUID, ownerID: p.playerID.UUID, kind: kind, currency: p.takenCurrency()}
}

func (p *player) houseAccount(kind accountKind) account {
	return account{brandID: p.brandID.UUID, ownerID: houseOwnerID, kind: kind, currency: p.takenCurrency()}
}

func (p *player) takenCurrency() money.Currency {
	p.t.Helper()
	currency, err := money.ParseCurrency(p.currency)
	if err != nil {
		p.t.Fatalf("the accounts of the player in %q: %v", p.currency, err)
	}
	return currency
}

// balance reads the balance column of an account; an account that does not
// exist holds nothing.
func (p *player) balance(a account) money.Amount {
	p.t.Helper()
	var balance money.Amount
	err := p.pool.QueryRow(p.ctx,
		`SELECT balance FROM wallet.accounts WHERE brand_id = $1 AND owner_id = $2 AND kind = $3 AND currency = $4`,
		a.brandID, a.ownerID, string(a.kind), a.currency,
	).Scan(&balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return money.Amount{}
	}
	if err != nil {
		p.t.Fatalf("read the balance of the %s account: %v", a.kind, err)
	}
	return balance
}

// entries sums the entries of an account: for a house account, which keeps
// no balance, this is the only way to know what it holds.
func (p *player) entries(a account) money.Amount {
	p.t.Helper()
	var sum money.Amount
	err := p.pool.QueryRow(p.ctx,
		`SELECT coalesce(sum(e.amount), 0)
		 FROM wallet.accounts AS a
		 JOIN wallet.ledger_entries AS e ON e.account_id = a.id
		 WHERE a.brand_id = $1 AND a.owner_id = $2 AND a.kind = $3 AND a.currency = $4`,
		a.brandID, a.ownerID, string(a.kind), a.currency,
	).Scan(&sum)
	if err != nil {
		p.t.Fatalf("sum the entries of the %s account: %v", a.kind, err)
	}
	return sum
}

// wantBalances checks the three balances of the player.
func (p *player) wantBalances(cash, hold, debt string) {
	p.t.Helper()
	for _, want := range []struct {
		kind accountKind
		sum  string
	}{{accountCash, cash}, {accountHold, hold}, {accountDebt, debt}} {
		if got := p.balance(p.account(want.kind)); got.Cmp(amount(p.t, want.sum)) != 0 {
			p.t.Errorf("%s = %s, want %s", want.kind, got, want.sum)
		}
	}
}

// wantHouse checks what a house account of the brand holds by its entries,
// and that its balance column was left alone.
func (p *player) wantHouse(kind accountKind, want string) {
	p.t.Helper()
	a := p.houseAccount(kind)
	if got := p.entries(a); got.Cmp(amount(p.t, want)) != 0 {
		p.t.Errorf("the entries of %s sum to %s, want %s", kind, got, want)
	}
	if got := p.balance(a); !got.IsZero() {
		p.t.Errorf("the balance column of %s is %s, want 0: a house account keeps no balance", kind, got)
	}
}

// rowCounts is how many operations and entries the ledger holds.
type rowCounts struct {
	operations int
	entries    int
}

func (p *player) rows() rowCounts {
	p.t.Helper()
	var counts rowCounts
	err := p.pool.QueryRow(p.ctx,
		`SELECT (SELECT count(*) FROM wallet.ledger_tx), (SELECT count(*) FROM wallet.ledger_entries)`,
	).Scan(&counts.operations, &counts.entries)
	if err != nil {
		p.t.Fatalf("count the operations and the entries: %v", err)
	}
	return counts
}

func (p *player) wantRows(operations, entries int) {
	p.t.Helper()
	if got, want := p.rows(), (rowCounts{operations: operations, entries: entries}); got != want {
		p.t.Errorf("the ledger holds %+v, want %+v", got, want)
	}
}

// wantInvariants checks the ledger twice: by the invariants as the tests
// state them, and by the reconciliation of the service, which must find
// nothing where they hold.
func (p *player) wantInvariants() {
	p.t.Helper()
	if err := checkInvariants(p.ctx, p.pool); err != nil {
		p.t.Error(err)
	}
	reconcileFindsNothing(p.ctx, p.t, p.pool)
}

// The arguments are checked before the first query, so these calls need no
// transaction at all.
func TestOperation_badArguments(t *testing.T) {
	good := &player{t: t, ctx: context.Background(), brandID: ids.BrandID{UUID: uuid.Must(uuid.NewV7())}, playerID: ids.PlayerID{UUID: uuid.Must(uuid.NewV7())}, currency: "EUR"}
	betID := uuid.Must(uuid.NewV7())

	noBrand, noPlayer, house := *good, *good, *good
	noBrand.brandID = ids.BrandID{}
	noPlayer.playerID = ids.PlayerID{}
	house.playerID = ids.PlayerID{UUID: houseOwnerID}

	// What is wrong with the player is wrong for all six operations.
	players := []struct {
		name   string
		player *player
	}{
		{name: "no brand", player: &noBrand},
		{name: "no player", player: &noPlayer},
		{name: "the player is the house", player: &house},
		// The zero Currency, which money.ParseCurrency never gives.
		{name: "no currency", player: good.in("")},
	}
	for _, tt := range players {
		t.Run(tt.name, func(t *testing.T) {
			p := tt.player
			calls := map[string]call{
				"Deposit":  p.deposit("1", "key"),
				"Reserve":  p.hold(betID, "1"),
				"Release":  p.release(betID, "1"),
				"Lose":     p.lose(betID, 1, "1"),
				"Win":      p.win(betID, 1, "1", "2"),
				"Resettle": p.resettle(betID, 2, "2"),
			}
			for name, c := range calls {
				if _, err := c(nil); err == nil {
					t.Errorf("%s accepted the arguments", name)
				}
			}
		})
	}

	// What is wrong with the rest, operation by operation.
	calls := []struct {
		name string
		call call
	}{
		{name: "Deposit of nothing", call: good.deposit("0", "key")},
		{name: "Deposit of a negative amount", call: good.deposit("-1", "key")},
		{name: "Deposit without a key", call: good.deposit("1", "")},
		{name: "Deposit with a key that is not UTF-8", call: good.deposit("1", "key\xff")},
		{name: "Deposit with a zero byte in the key", call: good.deposit("1", "key\x00")},
		{name: "Deposit with a key a byte over the limit", call: good.deposit("1", strings.Repeat("k", maxDepositKeyLength+1))},
		{name: "Reserve of nothing", call: good.hold(betID, "0")},
		{name: "Reserve of a negative amount", call: good.hold(betID, "-1")},
		{name: "Reserve without a bet", call: good.hold(uuid.Nil, "1")},
		{name: "Release of nothing", call: good.release(betID, "0")},
		{name: "Release without a bet", call: good.release(uuid.Nil, "1")},
		{name: "Lose with no stake", call: good.lose(betID, 1, "0")},
		{name: "Lose without a bet", call: good.lose(uuid.Nil, 1, "1")},
		{name: "Lose by version zero", call: good.lose(betID, 0, "1")},
		{name: "Win with no stake", call: good.win(betID, 1, "0", "2")},
		{name: "Win that pays nothing", call: good.win(betID, 1, "1", "0")},
		{name: "Win without a bet", call: good.win(uuid.Nil, 1, "1", "2")},
		{name: "Win by a negative version", call: good.win(betID, -1, "1", "2")},
		{name: "Resettle to a negative payout", call: good.resettle(betID, 2, "-1")},
		{name: "Resettle without a bet", call: good.resettle(uuid.Nil, 2, "1")},
		{name: "Resettle by version zero", call: good.resettle(betID, 0, "1")},
	}
	for _, tt := range calls {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := tt.call(nil); err == nil {
				t.Error("the ledger accepted the arguments")
			}
		})
	}
}

// Deposit, Reserve and Release move money as the package doc's table
// says. The three operations of a settlement are in settlement_test.go.
func TestDeposit_holdAndRelease(t *testing.T) {
	p := newPlayer(t, 2)
	betID := uuid.Must(uuid.NewV7())

	deposit := p.do(p.deposit("100.5", "first"))
	p.wantBalances("100.5", "0", "0")
	p.wantHouse(accountHouseDeposits, "-100.5")

	p.do(p.hold(betID, "40.25"))
	p.wantBalances("60.25", "40.25", "0")

	p.do(p.release(betID, "40.25"))
	p.wantBalances("100.5", "0", "0")
	p.wantHouse(accountHouseDeposits, "-100.5")

	p.wantRows(3, 6)
	p.wantInvariants()

	// What an operation records about itself.
	var kind, key string
	var storedBet uuid.NullUUID
	err := p.pool.QueryRow(p.ctx, `SELECT kind, idempotency_key, bet_id FROM wallet.ledger_tx WHERE id = $1`, deposit.ID.UUID).Scan(&kind, &key, &storedBet)
	if err != nil {
		t.Fatal(err)
	}
	if kind != "deposit" || key != "deposit:first" || storedBet.Valid {
		t.Errorf("the deposit is stored as kind %q, key %q, bet %v; want deposit, deposit:first and no bet", kind, key, storedBet)
	}
}

func TestErrInsufficientFunds(t *testing.T) {
	p := newPlayer(t, 2)
	p.do(p.deposit("10", "ten"))
	stranger := p.another()

	tests := []struct {
		name string
		call call
	}{
		{name: "hold of more than the cash", call: p.hold(uuid.Must(uuid.NewV7()), "10.000000000000000001")},
		{name: "hold for a player without a cash account", call: stranger.hold(uuid.Must(uuid.NewV7()), "1")},
		{name: "hold in a currency the player has no money in", call: p.in("USDT").hold(uuid.Must(uuid.NewV7()), "1")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p.with(t).refused(tt.call, ErrInsufficientFunds)
		})
	}
	p.wantBalances("10", "0", "0")
	p.wantInvariants()
}

// A refusal is an answer, not a failure: the caller goes on in the same
// transaction and commits it. And the refusal is not stored: the same hold
// succeeds once the money is there.
func TestIsRefusal_leavesTxUsable(t *testing.T) {
	p := newPlayer(t, 2)
	betID, settledBet := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	p.do(p.deposit("3", "three"))
	p.do(p.hold(settledBet, "1"))
	p.do(p.lose(settledBet, 1, "1"))

	err := pgx.BeginFunc(p.ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := p.hold(betID, "5")(tx); !errors.Is(err, ErrInsufficientFunds) {
			t.Errorf("hold of 5 with 2 in cash: error = %v, want ErrInsufficientFunds", err)
		}
		if _, err := p.deposit("3", "three more")(tx); err != nil {
			t.Errorf("deposit after the refusal: %v", err)
		}
		// The key of the deposit above, with another amount.
		if _, err := p.deposit("7", "three more")(tx); !errors.Is(err, ErrKeyReused) {
			t.Errorf("deposit with a used key and another amount: error = %v, want ErrKeyReused", err)
		}
		if _, err := p.release(settledBet, "1")(tx); !errors.Is(err, ErrHoldClosed) {
			t.Errorf("release of a settled bet: error = %v, want ErrHoldClosed", err)
		}
		if _, err := p.resettle(betID, 2, "1")(tx); !errors.Is(err, ErrNotSettled) {
			t.Errorf("resettlement of a bet that is not settled: error = %v, want ErrNotSettled", err)
		}
		op, err := p.hold(betID, "5")(tx)
		if err != nil {
			t.Errorf("the same hold after the money arrived: %v", err)
		}
		if op.Repeated {
			t.Error("the hold is reported as a repeat: the refusal was stored")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("commit after the refusals: %v", err)
	}

	p.wantBalances("0", "5", "0")
	p.wantInvariants()
}

// A key that PostgreSQL cannot store is refused before the first query.
// Sent to the database it fails a command, and a failed command aborts the
// transaction of the caller. The test shows both halves: the database does
// refuse the text, and after the ledger refused it the transaction goes on
// and commits. A currency is money.ParseCurrency's to check.
func TestStorable_refusedFirst(t *testing.T) {
	p := newPlayer(t, 2)

	texts := []struct {
		name string
		text string
	}{
		{name: "not UTF-8", text: "US\xff"},
		{name: "a zero byte", text: "US\x00"},
	}
	for _, tt := range texts {
		t.Run(tt.name, func(t *testing.T) {
			_, err := p.pool.Exec(p.ctx, `SELECT $1::text`, tt.text)
			if sqlState(err) != invalidText {
				t.Errorf("the database answered %v to the text, want SQLSTATE %s: the check of the ledger guards against nothing", err, invalidText)
			}

			err = pgx.BeginFunc(p.ctx, p.pool, func(tx pgx.Tx) error {
				if _, err := p.deposit("1", "a key"+tt.text)(tx); err == nil {
					t.Error("the ledger accepted the idempotency key")
				}
				_, err := p.deposit("1", "after "+tt.name)(tx)
				return err
			})
			if err != nil {
				t.Errorf("the transaction after the refused text: %v", err)
			}
		})
	}
	p.wantBalances("2", "0", "0")
	p.wantInvariants()
}

// The idempotency key of a deposit may be maxDepositKeyLength bytes long and
// no longer. A key of exactly that length is an ordinary key: accepted,
// stored and found again by a repeat. A key one byte longer is refused
// before the first query: the transaction of the caller goes on, and nothing
// of the refused call is written. The length is counted in bytes, not in
// characters.
func TestDeposit_keyAtLimit(t *testing.T) {
	p := newPlayer(t, 2)

	// Text that does not compress, the worst a key can be for the index.
	random := rand.New(rand.NewPCG(3, 4))
	raw := make([]byte, maxDepositKeyLength)
	for i := range raw {
		raw[i] = byte(random.UintN(256))
	}
	digits := hex.EncodeToString(raw) // twice the limit
	// A letter of two bytes: half the limit of them is the limit.
	const twoBytes = "й"

	tests := []struct {
		name     string
		key      string
		accepted bool
	}{
		{name: "exactly the limit", key: digits[:maxDepositKeyLength], accepted: true},
		{name: "a byte under the limit", key: digits[1:maxDepositKeyLength], accepted: true},
		{name: "the limit in characters of two bytes", key: strings.Repeat(twoBytes, maxDepositKeyLength/2), accepted: true},
		{name: "a byte over the limit", key: digits[:maxDepositKeyLength+1]},
		{name: "a byte over the limit in characters of two bytes", key: strings.Repeat(twoBytes, maxDepositKeyLength/2) + "k"},
		{name: "twice the limit", key: digits},
	}
	deposited := 0
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := p.with(t)
			if tt.accepted {
				first := p.do(p.deposit("1", tt.key))
				p.repeated(p.deposit("1", tt.key), first)
				deposited++
				return
			}

			before := p.rows()
			err := pgx.BeginFunc(p.ctx, p.pool, func(tx pgx.Tx) error {
				_, err := p.deposit("1", tt.key)(tx)
				if err == nil || isRefusal(err) || sqlState(err) != "" {
					t.Errorf("error = %v, want the ledger to refuse the key as an argument, before the first query", err)
				}
				// The caller goes on in its transaction.
				_, err = tx.Exec(p.ctx, `SELECT 1`)
				return err
			})
			if err != nil {
				t.Errorf("the transaction after the refused key: %v", err)
			}
			if after := p.rows(); after != before {
				t.Errorf("the refused key left %+v, want %+v as before it", after, before)
			}
		})
	}
	p.wantRows(deposited, 2*deposited)
	p.wantInvariants()
}

// A repeat with the same idempotency key returns the first result and
// creates no entries, for each of the six operations. The concurrent half
// is TestInsertOperation_sameKeyAtOnce.
func TestEarlier_sameKey(t *testing.T) {
	p := newPlayer(t, 2)
	released, lost, won := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	// The steps run in this order, each on what the one before it left.
	steps := []struct {
		name string
		call call
		cash string
		hold string
	}{
		{name: "Deposit", call: p.deposit("100", "top-up"), cash: "100", hold: "0"},
		{name: "Reserve", call: p.hold(released, "30"), cash: "70", hold: "30"},
		{name: "Release", call: p.release(released, "30"), cash: "100", hold: "0"},
		{name: "Reserve for a bet that loses", call: p.hold(lost, "10"), cash: "90", hold: "10"},
		{name: "Lose", call: p.lose(lost, 1, "10"), cash: "90", hold: "0"},
		{name: "Reserve for a bet that wins", call: p.hold(won, "20"), cash: "70", hold: "20"},
		{name: "Win", call: p.win(won, 1, "20", "50"), cash: "120", hold: "0"},
		{name: "Resettle", call: p.resettle(won, 2, "35"), cash: "105", hold: "0"},
		{name: "Resettle that changes nothing", call: p.resettle(won, 3, "35"), cash: "105", hold: "0"},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			p := p.with(t)
			first := p.do(step.call)
			for range 2 {
				p.repeated(step.call, first)
			}
			p.wantBalances(step.cash, step.hold, "0")
		})
	}
	p.wantInvariants()
}

// The hold and the release of one bet both have the bet as their key, and
// they are two operations: the stored key starts with the kind. A key that
// comes back with another amount or another account is refused.
func TestErrKeyReused_holdAndRelease(t *testing.T) {
	p := newPlayer(t, 2)
	other := p.another()
	usdt := p.in("USDT")
	betID := uuid.Must(uuid.NewV7())

	p.do(p.deposit("100", "top-up"))
	other.do(other.deposit("100", "top-up of the other player"))
	usdt.do(usdt.deposit("100", "top-up in USDT"))

	hold := p.do(p.hold(betID, "30"))
	release := p.do(p.release(betID, "30"))
	if release.ID == hold.ID {
		t.Fatalf("Release returned the operation of the hold, %s: want an operation of its own", hold.ID)
	}
	p.wantBalances("100", "0", "0")

	rows, err := p.pool.Query(p.ctx, `SELECT idempotency_key FROM wallet.ledger_tx WHERE bet_id = $1 ORDER BY idempotency_key`, betID)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != "hold:"+betID.String() || keys[1] != "release:"+betID.String() {
		t.Errorf("the keys of the bet are %q, want hold:<bet> and release:<bet>", keys)
	}

	reused := []struct {
		name string
		call call
	}{
		{name: "hold with another amount", call: p.hold(betID, "30.000000000000000001")},
		{name: "hold for another player", call: other.hold(betID, "30")},
		{name: "hold in another currency", call: usdt.hold(betID, "30")},
		{name: "deposit with another amount", call: p.deposit("1", "top-up")},
		{name: "deposit to another player", call: other.deposit("100", "top-up")},
		{name: "deposit in another currency", call: usdt.deposit("100", "top-up")},
	}
	for _, tt := range reused {
		t.Run(tt.name, func(t *testing.T) {
			p.with(t).refused(tt.call, ErrKeyReused)
		})
	}
	p.wantBalances("100", "0", "0")
	other.wantBalances("100", "0", "0")
	p.wantInvariants()
}

// A bet is released and settled for what its hold put on hold, by the player
// and in the currency of the hold. The hold account is one for all the bets
// of a player in a currency: without this check a wrong call would take the
// money of the other bets, which the account does have here.
func TestCheckHeld(t *testing.T) {
	p := newPlayer(t, 2)
	other, usd := p.another(), p.in("USD")
	betID, neverHeld := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	// Three hold accounts with money on them, and one bet of 10 in EUR.
	for _, somebody := range []*player{p, other, usd} {
		somebody.do(somebody.deposit("100", "top-up of "+somebody.playerID.String()+" in "+somebody.currency))
		somebody.do(somebody.hold(uuid.Must(uuid.NewV7()), "50"))
	}
	p.do(p.hold(betID, "10"))

	tests := []struct {
		name string
		call call
	}{
		{name: "release of a bet that was never held", call: p.release(neverHeld, "10")},
		{name: "loss of a bet that was never held", call: p.lose(neverHeld, 1, "10")},
		{name: "win of a bet that was never held", call: p.win(neverHeld, 1, "10", "25")},
		{name: "release of more than was held", call: p.release(betID, "10.000000000000000001")},
		{name: "release of less than was held", call: p.release(betID, "9")},
		{name: "loss with another stake", call: p.lose(betID, 1, "11")},
		{name: "win with another stake", call: p.win(betID, 1, "9", "25")},
		{name: "release for another player", call: other.release(betID, "10")},
		{name: "loss for another player", call: other.lose(betID, 1, "10")},
		{name: "win for another player", call: other.win(betID, 1, "10", "25")},
		{name: "release in another currency", call: usd.release(betID, "10")},
		{name: "loss in another currency", call: usd.lose(betID, 1, "10")},
		{name: "win in another currency", call: usd.win(betID, 1, "10", "25")},
		{name: "release for a player without a hold account", call: p.another().release(betID, "10")},
		{name: "win in a currency the player has no hold account in", call: p.in("USDT").win(betID, 1, "10", "25")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p.with(t).refused(tt.call, ErrNotHeld)
		})
	}

	for _, somebody := range []*player{other, usd} {
		somebody.wantBalances("50", "50", "0")
	}
	p.wantBalances("40", "60", "0")

	// The right call still goes through.
	p.do(p.win(betID, 1, "10", "25"))
	p.wantBalances("65", "50", "0")
	p.wantInvariants()
}

// A player has a balance in every currency, and the balances do not touch
// each other: whatever happens in EUR, to the player and to the house, the
// accounts in USD and in USDT stay as they were. Nothing is converted.
func TestParty_currenciesApart(t *testing.T) {
	eur := newPlayer(t, 2)
	usd, usdt := eur.in("USD"), eur.in("USDT")
	usdBet := uuid.Must(uuid.NewV7())

	// 90 in cash and 10 on hold in USD, with a debt of 5 from a
	// resettlement; 100 in cash in USDT.
	settledUSD := uuid.Must(uuid.NewV7())
	usd.do(usd.deposit("115", "top-up in USD"))
	usd.do(usd.hold(settledUSD, "5"))
	usd.do(usd.win(settledUSD, 1, "5", "20"))
	usd.do(usd.hold(uuid.Must(uuid.NewV7()), "130"))
	usd.do(usd.resettle(settledUSD, 2, "15"))
	usd.do(usd.deposit("100", "second top-up in USD"))
	usd.do(usd.hold(usdBet, "10"))
	usdt.do(usdt.deposit("100", "top-up in USDT"))
	others := func(t *testing.T) {
		t.Helper()
		usd.with(t).wantBalances("90", "140", "-5")
		usd.with(t).wantHouse(accountHouseDeposits, "-215")
		usd.with(t).wantHouse(accountHouseBets, "-10")
		usdt.with(t).wantBalances("100", "0", "0")
		usdt.with(t).wantHouse(accountHouseDeposits, "-100")
		usdt.with(t).wantHouse(accountHouseBets, "0")
	}
	others(t)

	lost, won, released := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	// The steps run in this order, each on what the one before it left.
	steps := []struct {
		name             string
		call             call
		cash, hold, debt string
	}{
		{name: "deposit", call: eur.deposit("100", "top-up in EUR"), cash: "100", hold: "0", debt: "0"},
		{name: "hold", call: eur.hold(lost, "10"), cash: "90", hold: "10", debt: "0"},
		{name: "loss", call: eur.lose(lost, 1, "10"), cash: "90", hold: "0", debt: "0"},
		{name: "hold for a bet that is released", call: eur.hold(released, "20"), cash: "70", hold: "20", debt: "0"},
		{name: "release", call: eur.release(released, "20"), cash: "90", hold: "0", debt: "0"},
		{name: "hold for a bet that wins", call: eur.hold(won, "10"), cash: "80", hold: "10", debt: "0"},
		{name: "win", call: eur.win(won, 1, "10", "30"), cash: "110", hold: "0", debt: "0"},
		{name: "resettlement up", call: eur.resettle(won, 2, "50"), cash: "130", hold: "0", debt: "0"},
		{name: "hold of all the cash", call: eur.hold(uuid.Must(uuid.NewV7()), "130"), cash: "0", hold: "130", debt: "0"},
		// Nothing in cash in EUR, 90 in cash in USD: the debt is in EUR.
		{name: "resettlement down, into debt", call: eur.resettle(won, 3, "0"), cash: "0", hold: "130", debt: "-50"},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			eur.with(t).do(step.call)
			eur.with(t).wantBalances(step.cash, step.hold, step.debt)
			others(t)
		})
	}

	// And the other way: a step in USD leaves EUR alone.
	usd.do(usd.release(usdBet, "10"))
	usd.wantBalances("100", "130", "-5")
	eur.wantBalances("0", "130", "-50")
	usdt.wantBalances("100", "0", "0")
	eur.wantInvariants()
}

// The balance of a player in a currency is its accounts in that currency,
// and they appear with the first money in it. Until then every operation in
// the currency is refused and leaves no row behind, even when the caller
// commits after the refusal: a balance that was never touched reads as zero
// because it has no accounts, not because it has empty ones.
func TestBalances_newCurrency(t *testing.T) {
	eur := newPlayer(t, 2)
	usdt := eur.in("USDT")
	betID := uuid.Must(uuid.NewV7())
	eur.do(eur.deposit("100", "top-up in EUR"))
	eur.do(eur.hold(betID, "10"))

	accountsIn := func(currency string) []string {
		t.Helper()
		rows, err := eur.pool.Query(eur.ctx, `SELECT kind FROM wallet.accounts WHERE brand_id = $1 AND currency = $2 ORDER BY kind`, eur.brandID.UUID, currency)
		if err != nil {
			t.Fatal(err)
		}
		kinds, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		return kinds
	}

	refusals := []struct {
		name string
		call call
		want error
	}{
		{name: "hold", call: usdt.hold(uuid.Must(uuid.NewV7()), "1"), want: ErrInsufficientFunds},
		{name: "release", call: usdt.release(betID, "10"), want: ErrNotHeld},
		{name: "loss", call: usdt.lose(betID, 1, "10"), want: ErrNotHeld},
		{name: "win", call: usdt.win(betID, 1, "10", "25"), want: ErrNotHeld},
		{name: "resettlement", call: usdt.resettle(betID, 2, "25"), want: ErrNotSettled},
	}
	err := pgx.BeginFunc(eur.ctx, eur.pool, func(tx pgx.Tx) error {
		for _, tt := range refusals {
			if _, err := tt.call(tx); !errors.Is(err, tt.want) {
				t.Errorf("%s in a currency the player has no money in: error = %v, want %v", tt.name, err, tt.want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("commit after the refusals: %v", err)
	}
	if kinds := accountsIn("USDT"); len(kinds) != 0 {
		t.Errorf("the refused operations left the accounts %q in USDT, want none", kinds)
	}
	usdt.wantBalances("0", "0", "0")

	usdt.do(usdt.deposit("7", "first money in USDT"))
	// The deposit locks the hold with the cash, the two accounts of the
	// balance, and so opens it empty.
	if kinds := accountsIn("USDT"); len(kinds) != 3 || kinds[0] != "cash" || kinds[1] != "hold" || kinds[2] != "house_deposits" {
		t.Errorf("after the first deposit the accounts in USDT are %q, want cash, hold and house_deposits", kinds)
	}
	usdt.wantBalances("7", "0", "0")
	eur.wantBalances("90", "10", "0")
	eur.wantInvariants()
}
