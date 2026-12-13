package ledger

import (
	"encoding/hex"
	"math/rand/v2"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// The ends of what the ledger takes: the smallest and the largest amount of
// numeric(36,18), the amount that no longer fits, and the codes of
// currencies.

const (
	// smallestAmount is the smallest unit the column keeps.
	smallestAmount = "0.000000000000000001"
	// largestAmount is the largest amount the column holds.
	largestAmount = "999999999999999999.999999999999999999"
	// oneBelowLargest is the largest amount less the smallest unit.
	oneBelowLargest = "999999999999999999.999999999999999998"
)

// inFailedTransaction is the SQLSTATE of every command after a failed one,
// until the transaction is rolled back.
const inFailedTransaction = "25P02"

// Every operation moves the smallest unit and the largest amount exactly:
// no digit is lost at either end of the column.
func TestOperationsAtTheEndsOfTheColumn(t *testing.T) {
	p := newPlayer(t, 2)
	small, large, again := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	// The steps run in this order, each on what the one before it left.
	steps := []struct {
		name       string
		call       call
		cash, hold string
	}{
		{name: "deposit of the smallest unit", call: p.deposit(smallestAmount, "the smallest"), cash: smallestAmount, hold: "0"},
		{name: "hold of the smallest unit", call: p.hold(small, smallestAmount), cash: "0", hold: smallestAmount},
		{name: "loss of the smallest unit", call: p.lose(small, 1, smallestAmount), cash: "0", hold: "0"},
		{name: "resettlement that pays the smallest unit", call: p.resettle(small, 2, smallestAmount), cash: smallestAmount, hold: "0"},
		{name: "deposit up to the largest amount", call: p.deposit(oneBelowLargest, "the rest"), cash: largestAmount, hold: "0"},
		{name: "hold of the largest amount", call: p.hold(large, largestAmount), cash: "0", hold: largestAmount},
		{name: "release of the largest amount", call: p.release(large, largestAmount), cash: largestAmount, hold: "0"},
		{name: "hold of the largest amount again", call: p.hold(again, largestAmount), cash: "0", hold: largestAmount},
		{name: "win that pays the largest amount", call: p.win(again, 1, largestAmount, largestAmount), cash: largestAmount, hold: "0"},
		{name: "resettlement that takes all of it back", call: p.resettle(again, 2, "0"), cash: "0", hold: "0"},
		{name: "resettlement that pays the largest amount again", call: p.resettle(again, 3, largestAmount), cash: largestAmount, hold: "0"},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			p := p.with(t)
			first := p.do(step.call)
			p.repeated(step.call, first)
			p.wantBalances(step.cash, step.hold, "0")
		})
	}
	p.wantInvariants()
}

// A balance that would pass the largest amount of the column: the amounts
// are not checked against the range (DEC-100072), the column refuses the
// sum. That is a failed command, not a refusal of the ledger: the
// transaction is aborted, and when it is rolled back nothing of the call is
// left.
func TestBalanceBeyondTheColumnFailsTheCall(t *testing.T) {
	p := newPlayer(t, 2)
	bet := uuid.Must(uuid.NewV7())
	p.do(p.deposit(largestAmount, "the largest"))
	p.do(p.hold(bet, "1"))

	tests := []struct {
		name string
		call call
	}{
		// The cash is one below the largest amount.
		{name: "deposit of more than the cash still takes", call: p.deposit("1.000000000000000001", "too much")},
		{name: "win that pays more than the cash still takes", call: p.win(bet, 1, "1", "1.000000000000000001")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := p.with(t)
			before := takeSnapshot(t, p)

			tx, err := p.pool.Begin(p.ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			// Does nothing after the rollback below.
			defer func() { _ = tx.Rollback(p.ctx) }()

			_, err = tt.call(tx)
			if sqlState(err) != numericValueOutOfRange || isRefusal(err) {
				t.Errorf("error = %v, want SQLSTATE %s, numeric field overflow, and no refusal of the ledger", err, numericValueOutOfRange)
			}
			if _, err := tx.Exec(p.ctx, `SELECT 1`); sqlState(err) != inFailedTransaction {
				t.Errorf("the next command in the transaction: error = %v, want SQLSTATE %s: the transaction is aborted", err, inFailedTransaction)
			}
			if err := tx.Rollback(p.ctx); err != nil {
				t.Fatalf("roll back: %v", err)
			}

			if after := takeSnapshot(t, p); after != before {
				t.Errorf("the failed call left %+v, want %+v as before it", after, before)
			}
		})
	}

	// What still fits goes through after the failures.
	p.do(p.deposit("1", "exactly what fits"))
	p.wantBalances(largestAmount, "1", "0")
	p.wantInvariants()
}

// A currency is its code as the caller wrote it: 1 to 8 bytes, compared
// byte by byte. Two codes that differ, be it only in the case of a letter,
// are two currencies with balances of their own: the money of one does not
// cover a hold in the other. A code that is too long is refused before the
// first query, and the transaction of the caller goes on.
func TestCurrencyCodesAreTakenAsWritten(t *testing.T) {
	p := newPlayer(t, 2)
	p.do(p.deposit("100", "top-up in EUR"))

	accepted := []struct {
		name     string
		currency string
	}{
		{name: "one byte", currency: "E"},
		{name: "eight bytes, the width of the column", currency: "USDTTRON"},
		{name: "two characters of three bytes each", currency: "€€"},
		{name: "the code of the first deposit in lower case", currency: "eur"},
	}
	for _, tt := range accepted {
		t.Run(tt.name, func(t *testing.T) {
			in := p.in(tt.currency).with(t)
			// Nothing in this currency yet: the 100 in EUR do not count.
			in.refused(in.hold(uuid.Must(uuid.NewV7()), "50"), ErrInsufficientFunds)
			in.do(in.deposit("7", "top-up in "+tt.currency))
			in.do(in.hold(uuid.Must(uuid.NewV7()), "2"))
			in.wantBalances("5", "2", "0")
			in.wantHouse(accountHouseDeposits, "-7")
		})
	}

	refused := []struct {
		name     string
		currency string
	}{
		{name: "nine bytes", currency: "USDTTRON1"},
		// The column would take them: varchar(8) counts characters. The
		// ledger counts bytes, and refuses what it may.
		{name: "three characters that are nine bytes", currency: "€€€"},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			in := p.in(tt.currency).with(t)
			before := takeSnapshot(t, p)
			err := pgx.BeginFunc(p.ctx, p.pool, func(tx pgx.Tx) error {
				if _, err := in.deposit("7", "top-up in "+tt.currency)(tx); err == nil || isRefusal(err) {
					t.Errorf("deposit in %q: error = %v, want the currency refused as an argument", tt.currency, err)
				}
				// The refusal came before any query: the transaction goes on.
				_, err := tx.Exec(p.ctx, `SELECT 1`)
				return err
			})
			if err != nil {
				t.Errorf("the transaction after the refused currency: %v", err)
			}
			if after := takeSnapshot(t, p); after != before {
				t.Errorf("the refused call left %+v, want %+v as before it", after, before)
			}
		})
	}

	// The first currency is where it was, whatever the others did.
	p.wantBalances("100", "0", "0")
	p.wantInvariants()
}

// An idempotency key the unique index of wallet.ledger_tx cannot hold: a row
// of a B-tree index is limited to about 2700 bytes. The database refuses the
// operation with an error, and a failed command aborts the transaction of
// the caller. So the ledger has to refuse such a key itself, before the
// first query, the way it refuses a key that is not text: a refused argument
// leaves the transaction usable.
func TestKeyTheIndexCannotHoldIsRefusedFirst(t *testing.T) {
	p := newPlayer(t, 2)

	// 4000 hexadecimal digits that do not repeat: PostgreSQL compresses a
	// long value before it puts it into an index, and a key of one letter
	// repeated would fit.
	random := rand.New(rand.NewPCG(1, 2))
	raw := make([]byte, 2000)
	for i := range raw {
		raw[i] = byte(random.UintN(256))
	}
	longKey := hex.EncodeToString(raw)

	err := pgx.BeginFunc(p.ctx, p.pool, func(tx pgx.Tx) error {
		_, err := p.deposit("1", longKey)(tx)
		if err == nil {
			t.Error("the ledger accepted a key of 4000 bytes")
		}
		if state := sqlState(err); state != "" {
			t.Errorf("the key reached the database, which failed the command with SQLSTATE %s; want the ledger to refuse the key before the first query", state)
		}
		// After a refused argument the caller goes on in its transaction.
		_, err = p.deposit("1", "after the long key")(tx)
		return err
	})
	if err != nil {
		t.Errorf("the transaction after the refused key: %v", err)
	}
	p.wantBalances("1", "0", "0")
	p.wantInvariants()
}

// The order of the versions of a result is not the ledger's to keep
// (DEC-100089): a bet is settled once by one version, and that is all the
// ledger knows about versions. A resettlement by a version older than the
// last one applied, or older than the first settlement itself, is made like
// any other: it moves the difference to what the bet has paid. The module
// that calls the ledger drops a late version before it gets here; this test
// pins what happens when it does not, so that a change of it is seen.
func TestResettlementByAnOlderVersionIsMade(t *testing.T) {
	p := newPlayer(t, 2)
	bet := uuid.Must(uuid.NewV7())
	p.do(p.deposit("100", "hundred"))
	p.do(p.hold(bet, "10"))

	// The steps run in this order, each on what the one before it left.
	steps := []struct {
		name string
		call call
		cash string
	}{
		{name: "the first settlement, by version 5", call: p.win(bet, 5, "10", "25"), cash: "115"},
		{name: "a resettlement by version 7", call: p.resettle(bet, 7, "60"), cash: "150"},
		{name: "a late resettlement by version 6", call: p.resettle(bet, 6, "40"), cash: "130"},
		{name: "a resettlement by version 2, older than the first settlement", call: p.resettle(bet, 2, "0"), cash: "90"},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			p := p.with(t)
			first := p.do(step.call)
			p.repeated(step.call, first)
			p.wantBalances(step.cash, "0", "0")
		})
	}
	p.wantInvariants()
}
