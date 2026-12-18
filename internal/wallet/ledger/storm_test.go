package ledger

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// More calls at once than concurrency_test.go makes, and of more kinds: the
// outcomes of one bet by different versions together with its
// resettlements, resettlements that all end in debt, and the deposits and
// holds of one player in two currencies.

// Everything that can happen to one held bet, asked for at once: a release,
// a loss and a win by two versions each, and two resettlements. Whatever
// order the calls end up in, the money of the bet leaves the hold once, and
// the bet has paid what the calls that were made add up to.
//
// A loss and a win by different versions have different keys: between them
// stands only the index that lets a bet have one such operation.
func TestNotInserted_manyOutcomesAtOnce(t *testing.T) {
	const (
		rounds = 10
		each   = 3
	)
	p := newPlayer(t, parallelConns)
	p.do(p.deposit("1000", "thousand"))
	// The money of this bet stays on hold through every round: an empty
	// hold account is never what stops a second closing operation.
	p.do(p.hold(uuid.Must(uuid.NewV7()), "10"))

	for round := 1; round <= rounds; round++ {
		bet := uuid.Must(uuid.NewV7())
		p.do(p.hold(bet, "10"))
		cashBefore := p.balance(p.account(accountCash))

		var calls []call
		calls = append(calls, times(each, p.release(bet, "10"))...)
		calls = append(calls, times(each, p.lose(bet, 1, "10"))...)
		calls = append(calls, times(each, p.lose(bet, 2, "10"))...)
		calls = append(calls, times(each, p.win(bet, 1, "10", "25"))...)
		calls = append(calls, times(each, p.win(bet, 2, "10", "25"))...)
		calls = append(calls, times(each, p.resettle(bet, 3, "40"))...)
		calls = append(calls, times(each, p.resettle(bet, 4, "0"))...)
		answers := count(atOnce(p.ctx, p.pool, calls))
		answers.wantNoFailures(t)

		// What the calls left in the ledger for the bet, besides its hold.
		rows, err := p.pool.Query(p.ctx,
			`SELECT kind, idempotency_key FROM wallet.ledger_tx WHERE bet_id = $1 AND kind <> 'hold'`, bet)
		if err != nil {
			t.Fatal(err)
		}
		type stored struct{ kind, key string }
		operations, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (stored, error) {
			var op stored
			err := row.Scan(&op.kind, &op.key)
			return op, err
		})
		if err != nil {
			t.Fatal(err)
		}
		var closing []string
		resettled := make(map[string]bool)
		for _, op := range operations {
			if op.kind == string(kindResettlement) {
				resettled[op.key] = true
				continue
			}
			closing = append(closing, op.kind)
		}
		if len(closing) != 1 {
			t.Fatalf("round %d: the bet has the closing operations %v, want exactly one", round, closing)
		}
		if answers.made != len(operations) {
			t.Errorf("round %d: %d calls made an operation and the ledger holds %d for the bet", round, answers.made, len(operations))
		}

		// What the cash may have gained. A released bet gets its stake
		// back and cannot be resettled. A settled bet has paid the payout
		// of its first settlement, or of the resettlement that came last.
		byVersion3 := resettled[settlementKey(ids.BetID{UUID: bet}, 3)]
		byVersion4 := resettled[settlementKey(ids.BetID{UUID: bet}, 4)]
		var allowed []string
		switch {
		case closing[0] == string(kindRelease):
			if len(resettled) != 0 {
				t.Errorf("round %d: a released bet has %d resettlements, want none", round, len(resettled))
			}
			allowed = []string{"10"}
		case byVersion3 && byVersion4:
			allowed = []string{"40", "0"}
		case byVersion3:
			allowed = []string{"40"}
		case byVersion4:
			allowed = []string{"0"}
		case closing[0] == string(kindWin):
			allowed = []string{"25"}
		default:
			allowed = []string{"0"}
		}
		gained := p.balance(p.account(accountCash)).Sub(cashBefore)
		ok := false
		for _, sum := range allowed {
			ok = ok || gained.Cmp(amount(t, sum)) == 0
		}
		if !ok {
			t.Errorf("round %d: after %v and %d resettlements the cash gained %s, want one of %v", round, closing, len(resettled), gained, allowed)
		}
		// The stake left the hold once; the standing bet is still there.
		if got := p.balance(p.account(accountHold)); got.Cmp(amount(t, "10")) != 0 {
			t.Errorf("round %d: hold = %s, want 10", round, got)
		}
		if got := p.balance(p.account(accountDebt)); !got.IsZero() {
			t.Errorf("round %d: debt = %s, want 0: the cash covers what a resettlement takes back", round, got)
		}
	}
	p.wantInvariants()
}

// Resettlements of one bet by many versions at once, after the winnings were
// spent: each takes back from a cash that holds too little, so the debt
// account is created and debited by calls that race. The cash never goes
// below zero, and cash and debt together are short of exactly what the bet
// no longer pays.
func TestTakeBack_intoDebtAtOnce(t *testing.T) {
	const versions = 30
	p := newPlayer(t, parallelConns)
	bet := uuid.Must(uuid.NewV7())
	p.do(p.deposit("100", "hundred"))
	p.do(p.hold(bet, "10"))
	p.do(p.win(bet, 1, "10", "500"))
	// 590 in cash now, all of it held for another bet: nothing to take back.
	p.do(p.hold(uuid.Must(uuid.NewV7()), "590"))
	p.wantBalances("0", "590", "0")

	// Version v asks for the payout 10*v, from 20 to 310: all below the 500
	// the bet has paid, each different.
	calls := make([]call, versions)
	payouts := make(map[string]bool)
	for i := range versions {
		version := int64(i + 2)
		payout := fmt.Sprint(10 * version)
		calls[i] = p.resettle(bet, version, payout)
		payouts[payout] = true
	}
	answers := count(atOnce(p.ctx, p.pool, calls))

	answers.wantNoFailures(t)
	if answers.made != versions {
		t.Errorf("%d resettlements were made, want %d", answers.made, versions)
	}

	cash, debt := p.balance(p.account(accountCash)), p.balance(p.account(accountDebt))
	if cash.Sign() < 0 {
		t.Errorf("cash = %s, want it never below zero", cash)
	}
	if debt.Sign() >= 0 {
		t.Errorf("debt = %s, want a debt: the cash had nothing to give back", debt)
	}
	// Cash and debt were 0 with 500 paid; now they sum to what the bet has
	// paid less 500.
	paid := cash.Add(debt).Add(amount(t, "500"))
	if !payouts[paid.String()] {
		t.Errorf("cash %s and debt %s mean the bet has paid %s, want the payout of one of the versions", cash, debt, paid)
	}
	if got := p.balance(p.account(accountHold)); got.Cmp(amount(t, "590")) != 0 {
		t.Errorf("hold = %s, want 590: a resettlement does not touch the hold", got)
	}
	// The house got the stake and has paid out what the bet pays now.
	p.wantHouse(accountHouseBets, amount(t, "10").Sub(paid).String())
	p.wantInvariants()
}

// Deposits and holds of one player at once, in two currencies. Some holds
// find the money there and some do not, depending on which deposits got in
// before them; whatever the order, each currency keeps its own books: the
// cash is what came in less what was held, and the hold is what was held.
func TestReserve_depositsAtOnce(t *testing.T) {
	const (
		workers       = 40
		callsOfWorker = 25
		deposited     = 7
		heldByOne     = 5
		startWith     = 50
	)
	p := newPlayer(t, parallelConns)
	currencies := []string{"EUR", "USD"}
	for _, currency := range currencies {
		in := p.in(currency)
		in.do(in.deposit(fmt.Sprint(startWith), "to start with, in "+currency))
	}

	// What the workers did, by currency.
	type books struct {
		deposits, holds, refused int
	}
	var mu sync.Mutex
	done := make(map[string]*books)
	for _, currency := range currencies {
		done[currency] = &books{}
	}
	var failures []error

	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			<-start
			for i := range callsOfWorker {
				currency := currencies[(worker+i)%len(currencies)]
				in := p.in(currency)
				// One call in three is a deposit: the holds ask for more
				// than comes in, so some of them are refused.
				isDeposit := i%3 == 0
				c := in.hold(uuid.Must(uuid.NewV7()), fmt.Sprint(heldByOne))
				if isDeposit {
					c = in.deposit(fmt.Sprint(deposited), uuid.Must(uuid.NewV7()).String())
				}
				op, err := commit(p.ctx, p.pool, c)

				mu.Lock()
				switch {
				case err == nil && op.Repeated:
					failures = append(failures, fmt.Errorf("a call with a key of its own is reported as a repeat: %+v", op))
				case err == nil && isDeposit:
					done[currency].deposits++
				case err == nil:
					done[currency].holds++
				case !isDeposit && errors.Is(err, ErrInsufficientFunds):
					done[currency].refused++
				default:
					failures = append(failures, err)
				}
				mu.Unlock()
			}
		})
	}
	close(start)
	wg.Wait()

	if len(failures) != 0 {
		t.Fatalf("%d calls failed, the first with: %v", len(failures), failures[0])
	}
	operations := len(currencies)
	for _, currency := range currencies {
		did := done[currency]
		if did.refused == 0 || did.holds == 0 {
			t.Errorf("%s: %d holds were made and %d refused, want some of both: the test is about holds that race with deposits", currency, did.holds, did.refused)
		}
		cash := startWith + deposited*did.deposits - heldByOne*did.holds
		p.in(currency).wantBalances(fmt.Sprint(cash), fmt.Sprint(heldByOne*did.holds), "0")
		p.in(currency).wantHouse(accountHouseDeposits, fmt.Sprint(-(startWith + deposited*did.deposits)))
		operations += did.deposits + did.holds
	}
	p.wantRows(operations, 2*operations)
	p.wantInvariants()
}

// All the cash of a player held twenty times at once, in each of two
// currencies: one hold in each currency gets it, and the cash of one
// currency does not cover a hold in the other.
//
// The hold accounts exist before the calls start. Otherwise the first call
// would create them, the others would wait for that row to be committed, and
// the calls would run one after another instead of meeting at the cash.
func TestReserve_allTheCashAtOnce(t *testing.T) {
	const holds = 20
	eur := newPlayer(t, parallelConns)
	usd := eur.in("USD")
	eur.do(eur.deposit("101", "in EUR"))
	eur.do(eur.hold(uuid.Must(uuid.NewV7()), "1"))
	usd.do(usd.deposit("251.5", "in USD"))
	usd.do(usd.hold(uuid.Must(uuid.NewV7()), "1"))

	var calls []call
	for range holds {
		calls = append(calls, eur.hold(uuid.Must(uuid.NewV7()), "100"), usd.hold(uuid.Must(uuid.NewV7()), "250.5"))
	}
	answers := count(atOnce(eur.ctx, eur.pool, calls))

	answers.wantNoFailures(t)
	if answers.made != 2 || answers.refused[ErrInsufficientFunds] != 2*holds-2 {
		t.Errorf("%d holds were made and %d refused for want of money, want 2 and %d", answers.made, answers.refused[ErrInsufficientFunds], 2*holds-2)
	}
	eur.wantBalances("0", "101", "0")
	usd.wantBalances("0", "251.5", "0")
	eur.wantRows(6, 12)
	eur.wantInvariants()
}

// The house keeps no balance, so its accounts take what no balance column
// could hold: two players each deposit the largest amount of the column, and
// the entries of the house account sum to twice that. The ledger stays
// sound, and its checks still read it.
func TestIsHouse_entriesExceedColumn(t *testing.T) {
	const largest = "999999999999999999.999999999999999999"
	p := newPlayer(t, 2)
	other := p.another()
	p.do(p.deposit(largest, "the most a column holds"))
	other.do(other.deposit(largest, "and once more"))

	p.wantBalances(largest, "0", "0")
	other.wantBalances(largest, "0", "0")

	// Twice the largest amount has 19 digits before the point: it is read
	// as text, an Amount could not be scanned from it.
	var house string
	err := p.pool.QueryRow(p.ctx,
		`SELECT sum(e.amount)::text
		 FROM wallet.ledger_entries AS e
		 JOIN wallet.accounts AS a ON a.id = e.account_id
		 WHERE a.kind = $1`, string(accountHouseDeposits),
	).Scan(&house)
	if err != nil {
		t.Fatal(err)
	}
	if want := "-1999999999999999999.999999999999999998"; house != want {
		t.Errorf("the entries of the house account sum to %s, want %s", house, want)
	}
	if _, err := money.Parse(house[1:]); err == nil {
		t.Errorf("an Amount holds %s: the sum was meant to be beyond the column", house[1:])
	}
	p.wantInvariants()
}

// The first deposits of players nobody has seen, all at once: neither the
// accounts of a player nor the house account of the brand exist yet,
// and every call sets out to create them. Each account is created once,
// every deposit is made, and no call fails over an account another call was
// still creating.
func TestOpenAccount_firstDepositsAtOnce(t *testing.T) {
	tests := []struct {
		name       string
		players    int
		currencies []string
		// perPlayer is how many deposits a player gets in one currency.
		perPlayer int
		// sameKey: the deposits of a player in a currency are one deposit,
		// made again and again.
		sameKey bool
	}{
		{name: "one player in one currency", players: 1, currencies: []string{"EUR"}, perPlayer: 40},
		{name: "one player in two currencies", players: 1, currencies: []string{"EUR", "USD"}, perPlayer: 20},
		{name: "many players in two currencies", players: 8, currencies: []string{"EUR", "USD"}, perPlayer: 3},
		{name: "the same first deposit, forty times", players: 1, currencies: []string{"EUR"}, perPlayer: 40, sameKey: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first := newPlayer(t, parallelConns)
			if got := accountsIn(t, first); got != 0 {
				t.Fatalf("the ledger has %d accounts before the first deposit, want none", got)
			}

			wallets, calls := firstDeposits(first, tt.players, tt.currencies, tt.perPlayer, tt.sameKey)
			answers := count(atOnce(first.ctx, first.pool, calls))

			answers.wantNoFailures(t)
			// What one wallet got, and how many operations that took.
			wantMade, wantCash := len(calls), 3*tt.perPlayer
			if tt.sameKey {
				wantMade, wantCash = len(wallets), 3
			}
			if answers.made != wantMade || answers.repeated != len(calls)-wantMade {
				t.Errorf("%d deposits were made and %d returned as repeats, want %d and %d (refused: %v)",
					answers.made, answers.repeated, wantMade, len(calls)-wantMade, answers.refused)
			}
			for _, wallet := range wallets {
				wallet.wantBalances(fmt.Sprint(wantCash), "0", "0")
			}
			// A cash and a hold account for a wallet, one house account of
			// deposits for a currency of the brand, and nothing else: a
			// deposit locks the hold with the cash, and opens it empty.
			if got, want := accountsIn(t, first), 2*len(wallets)+len(tt.currencies); got != want {
				t.Errorf("the ledger has %d accounts, want %d: an account was created twice, or one is missing", got, want)
			}
			for _, currency := range tt.currencies {
				first.in(currency).wantHouse(accountHouseDeposits, fmt.Sprint(-wantCash*tt.players))
			}
			first.wantRows(wantMade, 2*wantMade)
			first.wantInvariants()
		})
	}
}

// firstDeposits makes the deposits of new players in first's brand: perPlayer
// deposits of 3 for each player in each currency, all under one key when
// sameKey. A wallet is a player in one currency.
func firstDeposits(first *player, players int, currencies []string, perPlayer int, sameKey bool) (wallets []*player, calls []call) {
	for range players {
		p := first.another()
		for _, currency := range currencies {
			wallet := p.in(currency)
			wallets = append(wallets, wallet)
			key := uuid.Must(uuid.NewV7()).String()
			for range perPlayer {
				if !sameKey {
					key = uuid.Must(uuid.NewV7()).String()
				}
				calls = append(calls, wallet.deposit("3", key))
			}
		}
	}
	return wallets, calls
}

// untilSettled makes the call again for as long as the ledger answers that
// the bet has no settlement, and counts those answers. It ends by the test
// context's deadline at the latest: commit fails then.
func untilSettled(p *player, c call) (op Operation, notSettled int, err error) {
	for {
		op, err = commit(p.ctx, p.pool, c)
		if !errors.Is(err, ErrNotSettled) {
			return op, notSettled, err
		}
		notSettled++
	}
}

// A loss and the resettlements that correct it, asked for at once. A
// resettlement that gets to the player's accounts before the loss answers
// that the bet has no settlement, and its caller comes back at once, so the
// resettlements get through the moment the loss commits, two versions of
// them close behind each other. None works from half a loss or from the sum
// the other one is changing: the bet ends up paying what one of the two
// versions asked for, and the next version pays exactly up to its own
// payout.
func TestResettle_behindLossAtOnce(t *testing.T) {
	const (
		rounds = 15
		each   = 3
	)
	p := newPlayer(t, parallelConns)
	p.do(p.deposit("1000", "thousand"))
	// The money of another bet stays on hold through every round.
	p.do(p.hold(uuid.Must(uuid.NewV7()), "10"))

	cameBack := 0
	for round := 1; round <= rounds; round++ {
		bet := uuid.Must(uuid.NewV7())
		p.do(p.hold(bet, "10"))
		cashBefore := p.balance(p.account(accountCash))

		var calls []call
		calls = append(calls, times(each, p.lose(bet, 1, "10"))...)
		calls = append(calls, times(each, p.resettle(bet, 2, "7"))...)
		calls = append(calls, times(each, p.resettle(bet, 3, "4"))...)

		operations := make([]Operation, len(calls))
		results := make([]error, len(calls))
		notSettled := make([]int, len(calls))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, c := range calls {
			wg.Go(func() {
				<-start
				operations[i], notSettled[i], results[i] = untilSettled(p, c)
			})
		}
		close(start)
		wg.Wait()

		answers := count(operations, results)
		answers.wantNoFailures(t)
		// Everybody was answered in the end: one call of each kind made
		// its operation, the others got it back as a repeat.
		if answers.made != 3 || answers.repeated != len(calls)-3 || len(answers.refused) != 0 {
			t.Errorf("round %d: %d calls made an operation, %d got one back and %v were refused; want 3, %d and none",
				round, answers.made, answers.repeated, answers.refused, len(calls)-3)
		}
		for i, refusals := range notSettled {
			cameBack += refusals
			if i < each && refusals != 0 {
				t.Errorf("round %d: a loss was told %d times that the bet has no settlement", round, refusals)
			}
		}

		var settlements int
		err := p.pool.QueryRow(p.ctx,
			`SELECT count(*) FROM wallet.ledger_tx WHERE bet_id = $1 AND kind <> 'hold'`, bet).Scan(&settlements)
		if err != nil {
			t.Fatal(err)
		}
		if settlements != 3 {
			t.Errorf("round %d: the bet has %d operations besides its hold, want the loss and the two resettlements", round, settlements)
		}

		// The bet lost and was resettled by both versions: it has paid
		// what the one that ran last asked for.
		gained := p.balance(p.account(accountCash)).Sub(cashBefore)
		if gained.Cmp(amount(t, "7")) != 0 && gained.Cmp(amount(t, "4")) != 0 {
			t.Errorf("round %d: the cash gained %s, want 7 or 4, the payout of one of the two versions", round, gained)
		}
		if got := p.balance(p.account(accountHold)); got.Cmp(amount(t, "10")) != 0 {
			t.Errorf("round %d: hold = %s, want 10: the stake left the hold once", round, got)
		}

		// One more version, after the race: it moves the difference to
		// whatever the bet has paid by now, and the bet has paid 9.
		p.do(p.resettle(bet, 4, "9"))
		if gained := p.balance(p.account(accountCash)).Sub(cashBefore); gained.Cmp(amount(t, "9")) != 0 {
			t.Errorf("round %d: after the resettlement to 9 the cash gained %s, want 9", round, gained)
		}
	}
	t.Logf("%d rounds: the resettlements came back %d times before they found the loss committed", rounds, cameBack)
	// Every round took a stake of 10 and paid 9 in the end.
	p.wantBalances("975", "10", "0")
	p.wantInvariants()
}

// Deposits come in while resettlements take the winnings back from a cash
// that does not hold them. A resettlement works its debt out under the lock
// of the cash: it takes from the cash what is there at that moment, deposits
// that got in before it included, and only the rest becomes debt.
//
// The entries tell whether that held. Every operation that changes a
// player's cash writes its entries while it holds the cash's lock, so the
// cash and debt entries, in the order they were written, are the order the
// operations ran in.
func TestTakeBack_depositsAtOnce(t *testing.T) {
	const (
		deposits = 20
		versions = 20
	)
	p := newPlayer(t, parallelConns)
	bet := uuid.Must(uuid.NewV7())
	p.do(p.deposit("100", "hundred"))
	p.do(p.hold(bet, "10"))
	p.do(p.win(bet, 1, "10", "500"))
	// 590 in cash, all of it held for another bet: the winnings are spent.
	p.do(p.hold(uuid.Must(uuid.NewV7()), "590"))
	p.wantBalances("0", "590", "0")

	// Version v asks for the payout 10*v, from 20 to 210: every one is
	// below the 500 the bet has paid, so the first of them to run takes
	// back more than all the deposits bring.
	var calls []call
	payouts := make(map[string]bool)
	for i := range versions {
		version := int64(i + 2)
		payout := fmt.Sprint(10 * version)
		calls = append(calls, p.resettle(bet, version, payout))
		payouts[payout] = true
	}
	for range deposits {
		calls = append(calls, p.deposit("7", uuid.Must(uuid.NewV7()).String()))
	}
	answers := count(atOnce(p.ctx, p.pool, calls))

	answers.wantNoFailures(t)
	if answers.made != len(calls) {
		t.Errorf("%d calls made an operation, want all %d (refused: %v)", answers.made, len(calls), answers.refused)
	}

	cash, debt := p.balance(p.account(accountCash)), p.balance(p.account(accountDebt))
	if cash.Sign() < 0 {
		t.Errorf("cash = %s, want it never below zero", cash)
	}
	if debt.Sign() >= 0 {
		t.Errorf("debt = %s, want a debt: the first resettlement takes back more than the deposits bring", debt)
	}
	// Cash and debt were 0 with 500 paid. Since then 140 came in, and the
	// bet pays what the resettlement that ran last asked for.
	paid := cash.Add(debt).Sub(amount(t, fmt.Sprint(7*deposits))).Add(amount(t, "500"))
	if !payouts[paid.String()] {
		t.Errorf("cash %s and debt %s mean the bet has paid %s, want the payout of one of the versions", cash, debt, paid)
	}

	// The entries of the cash and of the debt, in the order they were
	// written. An operation writes its entry on the cash before its entry
	// on the debt.
	rows, err := p.pool.Query(p.ctx,
		`SELECT a.kind, e.amount
		 FROM wallet.ledger_entries AS e
		 JOIN wallet.accounts AS a ON a.id = e.account_id
		 WHERE a.brand_id = $1 AND a.owner_id = $2 AND a.currency = $3 AND a.kind IN ('cash', 'debt')
		 ORDER BY e.id`, p.brandID.UUID, p.playerID.UUID, p.currency)
	if err != nil {
		t.Fatal(err)
	}
	type entry struct {
		kind   string
		amount money.Amount
	}
	entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (entry, error) {
		var e entry
		err := row.Scan(&e.kind, &e.amount)
		return e, err
	})
	if err != nil {
		t.Fatal(err)
	}
	var running money.Amount
	tookDebt := 0
	for i, e := range entries {
		if e.kind == string(accountDebt) {
			tookDebt++
			if !running.IsZero() {
				t.Errorf("entry %d takes %s from the debt while the cash holds %s: a debt is only what the cash does not hold", i+1, e.amount, running)
			}
			continue
		}
		running = running.Add(e.amount)
		if running.Sign() < 0 {
			t.Errorf("entry %d of %s brings the cash to %s", i+1, e.amount, running)
		}
	}
	if running.Cmp(cash) != 0 {
		t.Errorf("the entries of the cash sum to %s and its balance is %s", running, cash)
	}
	if tookDebt == 0 {
		t.Error("no entry on the debt account: the test did not reach what it is about")
	}
	if got := p.balance(p.account(accountHold)); got.Cmp(amount(t, "590")) != 0 {
		t.Errorf("hold = %s, want 590: neither a deposit nor a resettlement touches the hold", got)
	}
	p.wantInvariants()
}
