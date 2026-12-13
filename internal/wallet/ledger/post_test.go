package ledger

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// errRollBack ends a transaction a test opened only to look inside it.
var errRollBack = errors.New("the test rolls its transaction back")

// The accounts of an operation are made from one player, brand and
// currency, so a transfer between two currencies or two brands does not
// come up. The database would let one in: an entry does not know the
// currency of its account (DEC-100079). The last thing between such a
// transfer and the tables is the check in apply, and this test hands apply
// the transfers no operation of the ledger can make.
//
// Each of them is given an operation that is already inserted and accounts
// that hold the money: without the check it would be written whole, its
// balances changed and its two entries in.
func TestTransferAcrossCurrenciesOrBrandsIsNotApplied(t *testing.T) {
	eur := newPlayer(t, 2)
	usd := eur.in("USD")
	otherBrand := eur.another()
	otherBrand.brandID = uuid.Must(uuid.NewV7())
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
				queries := ledgerdb.New()
				row := func(a account) accountRow {
					found, ok, err := findAccount(eur.ctx, tx, queries, kindDeposit, a)
					if err != nil || !ok {
						t.Fatalf("find the %s account: found %v, error %v", a.kind, ok, err)
					}
					return found
				}
				crossing := transfer{debit: row(tt.debit), credit: row(tt.credit), amount: amount(t, "10")}

				op, inserted, err := insertOperation(eur.ctx, tx, queries, operation{kind: kindDeposit, key: "deposit:forged " + tt.name})
				if err != nil || !inserted {
					t.Fatalf("insert the operation: inserted %v, error %v", inserted, err)
				}

				err = apply(eur.ctx, tx, queries, kindDeposit, op.ID, crossing)
				if err == nil || sqlState(err) != "" || !strings.Contains(err.Error(), "crosses a currency or a brand") {
					t.Errorf("apply = %v, want it to refuse the transfer before any query", err)
				}

				// Read in the same transaction: what apply wrote, if it
				// wrote anything, is visible here.
				var entries int
				if err := tx.QueryRow(eur.ctx, `SELECT count(*) FROM wallet.ledger_entries WHERE tx_id = $1`, op.ID).Scan(&entries); err != nil {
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
					if err := tx.QueryRow(eur.ctx, `SELECT balance FROM wallet.accounts WHERE id = $1`, a.id).Scan(&balance); err != nil {
						t.Fatalf("read the balance of the %s account: %v", a.kind, err)
					}
					if balance.Cmp(amount(t, want)) != 0 {
						t.Errorf("the balance of the %s account in %s is %s, want %s as before the transfer", a.kind, a.currency, balance, want)
					}
				}
				// The operation of the test must not stay: one without
				// entries would be a violation of its own.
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
