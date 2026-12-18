package ledger

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// errRollBack ends a transaction a test opened only to look inside it.
var errRollBack = errors.New("the test rolls its transaction back")

// An operation's accounts come from one player, brand and currency, so a
// transfer between two currencies or two brands does not come up. The
// database would let one in: an entry does not know its account's currency.
// The last thing between such a transfer and the tables is apply's check,
// and this test hands apply the transfers no ledger operation can make.
//
// Each gets an operation already inserted and accounts that hold the money:
// without the check it would be written whole, its balances changed and its
// two entries in.
func TestApply_crossingTransfer(t *testing.T) {
	eur := newPlayer(t, 2)
	usd := eur.in("USD")
	otherBrand := eur.another()
	otherBrand.brandID = ids.BrandID{UUID: uuid.Must(uuid.NewV7())}
	for _, p := range []*player{eur, usd, otherBrand} {
		p.do(p.deposit("100", "top-up of "+p.playerID.String()+" in "+p.currency))
	}

	tests := []struct {
		name   string
		debit  account
		credit account
	}{
		{name: "cash in EUR to cash in USD", debit: eur.account(accountCash), credit: usd.account(accountCash)},
		{name: "cash of one brand to cash of another", debit: eur.account(accountCash), credit: otherBrand.account(accountCash)},
		// A house account has no balance to refuse the debit.
		{name: "the house in USD to cash in EUR", debit: usd.houseAccount(accountHouseDeposits), credit: eur.account(accountCash)},
		{name: "cash to the house of another brand", debit: eur.account(accountCash), credit: otherBrand.houseAccount(accountHouseDeposits)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := eur.rows()
			err := pgx.BeginFunc(eur.ctx, eur.pool, func(tx pgx.Tx) error {
				applyCrossing(t, eur, tx, tt.name, tt.debit, tt.credit)
				// The test's operation must not stay: one without entries
				// would be a violation of its own.
				return errRollBack
			})
			if !errors.Is(err, errRollBack) {
				t.Fatalf("the transaction of the test: %v", err)
			}
			if after := eur.rows(); after != before {
				t.Errorf("the ledger holds %+v after the test, want %+v as before it", after, before)
			}
		})
	}
	eur.wantInvariants()
}

// applyCrossing inserts an operation in tx and hands apply a transfer of 10
// from debit to credit, which cross a currency or a brand. apply must refuse
// it before any query, leaving no entry and both balances as they were.
func applyCrossing(t *testing.T, p *player, tx pgx.Tx, name string, debit, credit account) {
	t.Helper()
	queries := ledgerdb.New()
	row := func(a account) accountRow {
		found, ok, err := findAccount(p.ctx, tx, queries, kindDeposit, a)
		if err != nil || !ok {
			t.Fatalf("find the %s account: found %v, error %v", a.kind, ok, err)
		}
		return found
	}
	crossing := transfer{debit: row(debit), credit: row(credit), amount: amount(t, "10")}

	op, inserted, err := insertOperation(p.ctx, tx, queries, operation{kind: kindDeposit, key: "deposit:forged " + name})
	if err != nil || !inserted {
		t.Fatalf("insert the operation: inserted %v, error %v", inserted, err)
	}

	err = apply(p.ctx, tx, queries, kindDeposit, op.ID, crossing)
	if err == nil || sqlState(err) != "" || !strings.Contains(err.Error(), "crosses a currency or a brand") {
		t.Errorf("apply = %v, want it to refuse the transfer before any query", err)
	}
	wantUntouched(t, p, tx, op.ID.UUID, crossing)
}

// wantUntouched checks, inside tx where whatever apply wrote is visible,
// that the operation has no entries and the transfer's accounts kept their
// balances: 100 for a player's cash, 0 for a house account.
func wantUntouched(t *testing.T, p *player, tx pgx.Tx, operationID uuid.UUID, crossing transfer) {
	t.Helper()
	var entries int
	if err := tx.QueryRow(p.ctx, `SELECT count(*) FROM wallet.ledger_entries WHERE tx_id = $1`, operationID).Scan(&entries); err != nil {
		t.Fatalf("count the entries of the operation: %v", err)
	}
	if entries != 0 {
		t.Errorf("the transfer left %d entries, want none", entries)
	}
	for _, a := range []accountRow{crossing.debit, crossing.credit} {
		want := "100"
		if a.isHouse() {
			want = "0"
		}
		var balance money.Amount
		if err := tx.QueryRow(p.ctx, `SELECT balance FROM wallet.accounts WHERE id = $1`, a.id).Scan(&balance); err != nil {
			t.Fatalf("read the balance of the %s account: %v", a.kind, err)
		}
		if balance.Cmp(amount(t, want)) != 0 {
			t.Errorf("the balance of the %s account in %s is %s, want %s as before the transfer", a.kind, a.currency, balance, want)
		}
	}
}
