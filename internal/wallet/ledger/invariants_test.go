package ledger

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// checkInvariants reads the whole ledger and returns an error that names the
// first invariant the data breaks:
//
//  1. each operation's entries sum to zero and lie in one currency and one
//     brand, and only a resettlement or a void that changed nothing has
//     none;
//  2. each player account's balance is its entries' sum, and each house
//     account's balance is zero: a house account keeps no balance;
//  3. each currency's entries sum to zero. All entries together
//     prove nothing: ten too many in one currency and ten too few in
//     another would cancel out;
//  4. no account is below zero unless it is allowed to be.
func checkInvariants(ctx context.Context, pool *pgxpool.Pool) error {
	var brokenOperations int
	err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT t.id
			FROM wallet.ledger_tx AS t
			LEFT JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
			LEFT JOIN wallet.accounts AS a ON a.id = e.account_id
			GROUP BY t.id, t.kind
			HAVING coalesce(sum(e.amount), 0) <> 0
				OR count(e.id) = 1
				OR (count(e.id) = 0 AND NOT t.kind = ANY($1))
				OR count(DISTINCT a.currency) > 1
				OR count(DISTINCT a.brand_id) > 1
		) AS broken`, []string{string(kindResettlement), string(kindVoid)}).Scan(&brokenOperations)
	if err != nil {
		return fmt.Errorf("check the entries of the operations: %w", err)
	}
	if brokenOperations != 0 {
		return fmt.Errorf("%d operations have entries that do not sum to zero, that lie in more than one currency or brand, a single entry or none at all", brokenOperations)
	}

	var brokenBalances int
	err = pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT a.id
			FROM wallet.accounts AS a
			LEFT JOIN wallet.ledger_entries AS e ON e.account_id = a.id
			GROUP BY a.id, a.owner_id, a.balance
			HAVING (a.owner_id <> $1 AND a.balance <> coalesce(sum(e.amount), 0))
				OR (a.owner_id = $1 AND a.balance <> 0)
		) AS broken`, houseOwnerID).Scan(&brokenBalances)
	if err != nil {
		return fmt.Errorf("check the balances: %w", err)
	}
	if brokenBalances != 0 {
		return fmt.Errorf("%d accounts have a balance that is not the sum of their entries, or a house account has a balance", brokenBalances)
	}

	rows, err := pool.Query(ctx, `
		SELECT a.currency || ' ' || sum(e.amount)::text
		FROM wallet.ledger_entries AS e
		JOIN wallet.accounts AS a ON a.id = e.account_id
		GROUP BY a.currency
		HAVING sum(e.amount) <> 0
		ORDER BY a.currency`)
	if err != nil {
		return fmt.Errorf("sum the entries of every currency: %w", err)
	}
	unbalanced, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("sum the entries of every currency: %w", err)
	}
	if len(unbalanced) != 0 {
		return fmt.Errorf("the entries of a currency must sum to 0, and they sum to %q", unbalanced)
	}

	var overdrawn int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM wallet.accounts WHERE NOT allow_negative AND balance < 0`).Scan(&overdrawn)
	if err != nil {
		return fmt.Errorf("look for accounts below zero: %w", err)
	}
	if overdrawn != 0 {
		return fmt.Errorf("%d accounts are below zero and must not be", overdrawn)
	}
	return nil
}

// seedVariable names a seed for TestOperation_invariants to run instead of
// its own, to repeat a failure:
//
//	LEDGER_SEED=42 go test -race -run TestOperation_invariants ./internal/wallet/ledger
const seedVariable = "LEDGER_SEED"

// stepsPerSeed is the length of one random sequence.
const stepsPerSeed = 500

// After each call of a random sequence, every operation's entries sum to
// zero and every account's balance is its entries' sum. The sequence draws
// from all six operations.
//
// The test also keeps its own books, the model below, and tells before each
// call what the ledger must answer. The invariants alone would hold in a
// ledger that moves the right amount to the wrong account, or that refuses
// what it should accept.
func TestOperation_invariants(t *testing.T) {
	// Three sequences that are the same on every run, and one more that is
	// new each time.
	seeds := []uint64{1, 2, 3, uint64(time.Now().UnixNano())}
	if value := os.Getenv(seedVariable); value != "" {
		seed, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			t.Fatalf("%s=%q is not a seed: %v", seedVariable, value, err)
		}
		seeds = []uint64{seed}
	}

	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			ctx := testContext(t)
			pool := newDatabase(ctx, t, 2)
			sequence := newRandomSequence(seed)

			for step := 1; step <= stepsPerSeed; step++ {
				c := sequence.next()
				err := sequence.check(ctx, pool, c)
				if err == nil {
					err = checkInvariants(ctx, pool)
				}
				if err == nil {
					err = sequence.model.compare(ctx, pool)
				}
				// The reconciliation of the service states the same
				// invariants in its own queries: it must agree, step by step.
				if err == nil {
					var found Violations
					if found, err = Reconcile(ctx, pool); err == nil && found != (Violations{}) {
						err = fmt.Errorf("Reconcile found %+v where the invariants hold", found)
					}
				}
				if err != nil {
					t.Fatalf("seed %d, step %d, %s: %v\nrun the sequence again with: %s=%d go test -race -run TestOperation_invariants ./internal/wallet/ledger",
						seed, step, c, err, seedVariable, seed)
				}
			}
			t.Logf("seed %d: %d steps, %d players in debt at the end; the answers of the ledger: %v",
				seed, stepsPerSeed, sequence.model.debtors(), sequence.answers)
		})
	}
}

// The values a random sequence draws from. They are few, so that the calls
// collide: holds exceed the cash, versions repeat, a bet gets every kind of
// settlement. The amounts include the smallest unit numeric(36,18) keeps.
var (
	sequenceBrands     = []uuid.UUID{uuid.MustParse("0b000000-0000-4000-8000-00000000000a"), uuid.MustParse("0b000000-0000-4000-8000-00000000000b")}
	sequencePlayers    = []uuid.UUID{uuid.MustParse("0a000000-0000-4000-8000-000000000001"), uuid.MustParse("0a000000-0000-4000-8000-000000000002")}
	sequenceCurrencies = []string{"USD", "EUR", "USDT"}
	sequenceAmounts    = []string{"0.000000000000000001", "0.5", "1", "2.25", "10", "99.999999999999999999", "100"}
	sequenceVersions   = []int64{1, 2, 3, 4, 5}
)

// ledgerCall is one call of one of the six operations.
type ledgerCall struct {
	kind     operationKind
	brandID  uuid.UUID
	playerID uuid.UUID
	currency money.Currency
	// amount is the amount of a deposit, a hold and a release, and the
	// stake of a loss and a win.
	amount money.Amount
	// payout is the payout of a win and of a resettlement.
	payout  money.Amount
	key     string // of a deposit
	betID   uuid.UUID
	version int64 // of a loss, a win and a resettlement
}

func (c ledgerCall) String() string {
	switch c.kind {
	case kindDeposit:
		return fmt.Sprintf("deposit of %s %s with the key %s", c.amount, c.currency, c.key)
	case kindHold, kindRelease:
		return fmt.Sprintf("%s of %s %s for the bet %s", c.kind, c.amount, c.currency, c.betID)
	case kindLoss:
		return fmt.Sprintf("loss of the bet %s by version %d, stake %s %s", c.betID, c.version, c.amount, c.currency)
	case kindWin:
		return fmt.Sprintf("win of the bet %s by version %d, stake %s, payout %s %s", c.betID, c.version, c.amount, c.payout, c.currency)
	default:
		return fmt.Sprintf("resettlement of the bet %s by version %d to the payout %s %s", c.betID, c.version, c.payout, c.currency)
	}
}

// make calls the function of the ledger the call stands for.
func (c ledgerCall) make(ctx context.Context, tx pgx.Tx) (Operation, error) {
	brandID, playerID, betID := ids.BrandID{UUID: c.brandID}, ids.PlayerID{UUID: c.playerID}, ids.BetID{UUID: c.betID}
	sum, err := money.New(c.amount, c.currency)
	if err != nil {
		return Operation{}, err
	}
	switch c.kind {
	case kindDeposit:
		return Deposit(ctx, tx, DepositParams{BrandID: brandID, PlayerID: playerID, Money: sum, IdempotencyKey: c.key})
	case kindHold:
		return Reserve(ctx, tx, ReserveParams{BrandID: brandID, PlayerID: playerID, Stake: sum, BetID: betID})
	case kindRelease:
		return Release(ctx, tx, ReleaseParams{BrandID: brandID, PlayerID: playerID, Stake: sum, BetID: betID})
	case kindLoss:
		return Lose(ctx, tx, LoseParams{BrandID: brandID, PlayerID: playerID, Stake: sum, BetID: betID, ResultVersion: c.version})
	case kindWin:
		return Win(ctx, tx, WinParams{BrandID: brandID, PlayerID: playerID, Stake: sum, Payout: c.payout, BetID: betID, ResultVersion: c.version})
	default:
		payout, err := money.New(c.payout, c.currency)
		if err != nil {
			return Operation{}, err
		}
		return Resettle(ctx, tx, ResettleParams{BrandID: brandID, PlayerID: playerID, Payout: payout, BetID: betID, ResultVersion: c.version})
	}
}

// The accounts of the call.

func (c ledgerCall) player(kind accountKind) account {
	return account{brandID: c.brandID, ownerID: c.playerID, kind: kind, currency: c.currency}
}

func (c ledgerCall) house(kind accountKind) account {
	return account{brandID: c.brandID, ownerID: houseOwnerID, kind: kind, currency: c.currency}
}

// modelTransfer is a movement of money as the model knows it.
type modelTransfer struct {
	debit  account
	credit account
	amount money.Amount
}

// modelOperation is an operation the model has accepted.
type modelOperation struct {
	kind      operationKind
	transfers []modelTransfer
	// result is what the ledger returned for it, to compare a repeat with.
	result Operation
}

// model is the books the test keeps beside the ledger: the ledger's rules
// written down a second time, in memory and apart from the code under
// test.
type model struct {
	// balances is what every account holds: for an account of a player
	// its balance column, for a house account the sum of its entries.
	balances map[account]money.Amount
	// operations has every accepted operation under its key.
	operations map[string]modelOperation
	// held has what the hold of every bet put on hold, and on which
	// account: the account says whose bet it is and in which currency.
	held map[uuid.UUID]modelTransfer
	// closed has the bets whose money left the hold: by a release, a
	// loss or a win.
	closed map[uuid.UUID]bool
	// settled has the bets that have a loss or a win, and paid what each
	// of them has paid to its player so far.
	settled map[uuid.UUID]bool
	paid    map[uuid.UUID]money.Amount
}

func newModel() *model {
	return &model{
		balances:   make(map[account]money.Amount),
		operations: make(map[string]modelOperation),
		held:       make(map[uuid.UUID]modelTransfer),
		closed:     make(map[uuid.UUID]bool),
		settled:    make(map[uuid.UUID]bool),
		paid:       make(map[uuid.UUID]money.Amount),
	}
}

// key is the idempotency key of the call. A loss, a win and a resettlement
// of one bet by one version have the same key.
func (c ledgerCall) storedKey() string {
	switch c.kind {
	case kindDeposit:
		return "deposit:" + c.key
	case kindHold:
		return "hold:" + c.betID.String()
	case kindRelease:
		return "release:" + c.betID.String()
	default:
		return fmt.Sprintf("settle:%s:%d", c.betID, c.version)
	}
}

// transfers is the package doc's operations table: what the call moves
// when it is accepted as a new operation. For a resettlement it depends on what the
// bet has paid and on the cash of the player.
func (m *model) transfers(c ledgerCall) []modelTransfer {
	cash, hold, debt := c.player(accountCash), c.player(accountHold), c.player(accountDebt)
	switch c.kind {
	case kindDeposit:
		return []modelTransfer{{c.house(accountHouseDeposits), cash, c.amount}}
	case kindHold:
		return []modelTransfer{{cash, hold, c.amount}}
	case kindRelease:
		return []modelTransfer{{hold, cash, c.amount}}
	case kindLoss:
		return []modelTransfer{{hold, c.house(accountHouseBets), c.amount}}
	case kindWin:
		return []modelTransfer{
			{hold, c.house(accountHouseBets), c.amount},
			{c.house(accountHouseBets), cash, c.payout},
		}
	}

	difference := c.payout.Sub(m.paid[c.betID])
	switch {
	case difference.Sign() > 0:
		return []modelTransfer{{c.house(accountHouseBets), cash, difference}}
	case difference.Sign() < 0:
		takeBack := difference.Neg()
		fromCash := takeBack
		if m.balances[cash].Cmp(takeBack) < 0 {
			fromCash = m.balances[cash]
		}
		var transfers []modelTransfer
		if fromCash.Sign() > 0 {
			transfers = append(transfers, modelTransfer{cash, c.house(accountHouseBets), fromCash})
		}
		if fromDebt := takeBack.Sub(fromCash); fromDebt.Sign() > 0 {
			transfers = append(transfers, modelTransfer{debt, c.house(accountHouseBets), fromDebt})
		}
		return transfers
	}
	return nil
}

// answer is what the model expects of the ledger for a call: a new
// operation (all three zero), a repeat of an operation, or a refusal.
type answer struct {
	repeat  *modelOperation
	refusal error
}

// expect tells what the ledger must answer to the call. The checks are in
// the order the ledger makes them: what was held for the bet, then the key,
// then the hold of the bet, then the money.
func (m *model) expect(c ledgerCall) answer {
	first, used := m.operations[c.storedKey()]

	// A release, a loss and a win take what the hold of the bet put on the
	// hold account of this player in this currency, and exactly that.
	if c.kind.closesHold() {
		hold, held := m.held[c.betID]
		if !held || hold.credit != c.player(accountHold) || hold.amount.Cmp(c.amount) != 0 {
			return answer{refusal: ErrNotHeld}
		}
	}

	if c.kind == kindResettlement {
		switch {
		case !m.settled[c.betID]:
			return answer{refusal: ErrNotSettled}
		case used && first.kind != kindResettlement:
			return answer{refusal: ErrKeyReused}
		case used:
			// Whatever payout the repeat names.
			return answer{repeat: &first}
		}
		return answer{}
	}

	if used {
		if first.kind != c.kind || !sameTransfers(first.transfers, m.transfers(c)) {
			return answer{refusal: ErrKeyReused}
		}
		return answer{repeat: &first}
	}
	if c.kind.closesHold() && m.closed[c.betID] {
		return answer{refusal: ErrHoldClosed}
	}
	// Only the first debit of an operation can be refused, and never the
	// debit of a house account.
	if c.kind != kindDeposit {
		debit := m.transfers(c)[0]
		if m.balances[debit.debit].Cmp(debit.amount) < 0 {
			return answer{refusal: ErrInsufficientFunds}
		}
	}
	return answer{}
}

func sameTransfers(a, b []modelTransfer) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].debit != b[i].debit || a[i].credit != b[i].credit || a[i].amount.Cmp(b[i].amount) != 0 {
			return false
		}
	}
	return true
}

// accept records a call the ledger accepted as a new operation.
func (m *model) accept(c ledgerCall, result Operation) {
	transfers := m.transfers(c)
	for _, t := range transfers {
		m.balances[t.debit] = m.balances[t.debit].Sub(t.amount)
		m.balances[t.credit] = m.balances[t.credit].Add(t.amount)
	}
	m.operations[c.storedKey()] = modelOperation{kind: c.kind, transfers: transfers, result: result}

	if c.kind.closesHold() {
		m.closed[c.betID] = true
	}
	switch c.kind {
	case kindHold:
		m.held[c.betID] = transfers[0]
	case kindLoss:
		m.settled[c.betID] = true
	case kindWin, kindResettlement:
		m.settled[c.betID] = true
		m.paid[c.betID] = c.payout
	}
}

// debtors counts the debt accounts that are below zero.
func (m *model) debtors() int {
	n := 0
	for a, balance := range m.balances {
		if a.kind == accountDebt && balance.Sign() < 0 {
			n++
		}
	}
	return n
}

// compare checks every account in the database against the model: a player
// account's balance column, a house account's entries summed.
func (m *model) compare(ctx context.Context, pool *pgxpool.Pool) error {
	rows, err := pool.Query(ctx, `
		SELECT a.brand_id, a.owner_id, a.kind, a.currency, a.balance, coalesce(sum(e.amount), 0)
		FROM wallet.accounts AS a
		LEFT JOIN wallet.ledger_entries AS e ON e.account_id = a.id
		GROUP BY a.id`)
	if err != nil {
		return fmt.Errorf("read the accounts: %w", err)
	}
	defer rows.Close()

	seen := make(map[account]bool)
	for rows.Next() {
		var a account
		var kind string
		var balance, entries money.Amount
		if err := rows.Scan(&a.brandID, &a.ownerID, &kind, &a.currency, &balance, &entries); err != nil {
			return fmt.Errorf("read an account: %w", err)
		}
		a.kind = accountKind(kind)

		holds := balance
		if a.isHouse() {
			holds = entries
		}
		if want := m.balances[a]; holds.Cmp(want) != 0 {
			return fmt.Errorf("the %s account of owner %s, brand %s, %s holds %s, want %s", a.kind, a.ownerID, a.brandID, a.currency, holds, want)
		}
		seen[a] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the accounts: %w", err)
	}
	for a, want := range m.balances {
		if !seen[a] && !want.IsZero() {
			return fmt.Errorf("the %s account of owner %s, brand %s, %s does not exist, want it to hold %s", a.kind, a.ownerID, a.brandID, a.currency, want)
		}
	}
	return nil
}

// randomSequence draws the calls of one seed and checks the answers of the
// ledger against the model.
type randomSequence struct {
	random *rand.Rand
	model  *model
	// bets has every bet a hold was asked for, accepted or not; held
	// those of them whose hold was accepted, and settled those that have
	// a loss or a win.
	bets    []ledgerCall
	held    []ledgerCall
	settled []ledgerCall
	// made has every call the ledger accepted, to be made again.
	made    []ledgerCall
	nextKey int
	// answers counts what the ledger answered, for the log of the test.
	answers map[string]int
}

func newRandomSequence(seed uint64) *randomSequence {
	return &randomSequence{
		random:  rand.New(rand.NewPCG(seed, 0)),
		model:   newModel(),
		answers: make(map[string]int),
	}
}

// next draws a call: a deposit, a hold for a new bet, an operation on a bet
// drawn before, or a call the ledger accepted once, word for word.
func (s *randomSequence) next() ledgerCall {
	choice := s.random.IntN(100)
	switch {
	case len(s.bets) == 0 && choice < 50, choice < 15:
		s.nextKey++
		c := s.somebody()
		c.kind, c.key = kindDeposit, fmt.Sprintf("deposit-%d", s.nextKey)
		c.amount = s.amount()
		return c
	case len(s.bets) == 0, choice < 35:
		c := s.somebody()
		c.kind, c.betID = kindHold, s.uuid()
		c.amount = s.amount()
		// One hold in three takes all the cash of the player: a
		// resettlement that comes to take a payout back then finds the
		// cash empty, and the rest becomes a debt.
		if all := s.model.balances[c.player(accountCash)]; all.Sign() > 0 && s.random.IntN(3) == 0 {
			c.amount = all
		}
		s.bets = append(s.bets, c)
		return c
	case choice < 85 || len(s.made) == 0:
		return s.operationOnBet()
	default:
		return s.made[s.random.IntN(len(s.made))]
	}
}

// operationOnBet draws one of the operations that follow a hold, for a bet
// drawn before. The amount is the one asked to be held, most of the time; a
// wrong one is drawn too, and the ledger must refuse it.
func (s *randomSequence) operationOnBet() ledgerCall {
	// Most operations go to a bet that is held: drawn from all the bets,
	// most would be refused for a hold that was never made.
	c := s.bets[s.random.IntN(len(s.bets))]
	if len(s.held) > 0 && s.random.IntN(4) != 0 {
		c = s.held[s.random.IntN(len(s.held))]
	}
	if s.random.IntN(5) == 0 {
		c.amount = s.amount()
	}
	c.version = sequenceVersions[s.random.IntN(len(sequenceVersions))]

	switch s.random.IntN(8) {
	case 0:
		c.kind = kindRelease
	case 1, 2:
		c.kind = kindLoss
	case 3, 4:
		c.kind = kindWin
		c.payout = s.amount()
	default:
		c.kind = kindResettlement
		// Most resettlements go to a bet that can take one: drawn from
		// all the bets, nearly every one of them would be refused.
		if len(s.settled) > 0 && s.random.IntN(4) != 0 {
			c = s.settled[s.random.IntN(len(s.settled))]
			c.kind = kindResettlement
			c.version = sequenceVersions[s.random.IntN(len(sequenceVersions))]
		}
		// A bet that pays nothing after all, one time in four.
		c.payout = money.Amount{}
		if s.random.IntN(4) != 0 {
			c.payout = s.amount()
		}
	}
	return c
}

func (s *randomSequence) somebody() ledgerCall {
	currency, err := money.ParseCurrency(sequenceCurrencies[s.random.IntN(len(sequenceCurrencies))])
	if err != nil {
		panic(err) // the table above holds a value that is not a currency
	}
	return ledgerCall{
		brandID:  sequenceBrands[s.random.IntN(len(sequenceBrands))],
		playerID: sequencePlayers[s.random.IntN(len(sequencePlayers))],
		currency: currency,
	}
}

func (s *randomSequence) amount() money.Amount {
	a, err := money.Parse(sequenceAmounts[s.random.IntN(len(sequenceAmounts))])
	if err != nil {
		panic(err) // the table above holds a value that is not an amount
	}
	return a
}

// uuid draws a bet id from the sequence. It is seeded and not uuid.NewV7,
// which reads the clock and crypto/rand: a failing seed has to replay its
// calls to the last byte. The version and variant bits are those of a UUID v7
// (RFC 9562), so every id is a v7 by its bits; the time in it is random.
func (s *randomSequence) uuid() uuid.UUID {
	var id uuid.UUID
	for i := range id {
		id[i] = byte(s.random.UintN(256))
	}
	id[6] = id[6]&0x0f | 0x70 // version 7
	id[8] = id[8]&0x3f | 0x80 // variant 10, RFC 9562
	return id
}

// check makes the call and compares the answer of the ledger with what the
// model expects.
func (s *randomSequence) check(ctx context.Context, pool *pgxpool.Pool, c ledgerCall) error {
	want := s.model.expect(c)
	got, err := makeAndCommit(ctx, pool, c)

	switch {
	case want.refusal != nil:
		if err == nil {
			return fmt.Errorf("the ledger accepted the call, want the refusal %q", want.refusal.Error())
		}
		if !errors.Is(err, want.refusal) {
			return fmt.Errorf("want the refusal %q: %w", want.refusal.Error(), err)
		}
		s.answers[want.refusal.Error()]++
	case err != nil:
		return err
	case want.repeat != nil:
		first := want.repeat.result
		if got.ID != first.ID || !got.CreatedAt.Equal(first.CreatedAt) || !got.Repeated {
			return fmt.Errorf("the ledger returned %+v, want the first operation %+v marked as repeated", got, first)
		}
		s.answers["repeat"]++
	default:
		if got.Repeated {
			return errors.New("a new operation is reported as a repeat")
		}
		s.model.accept(c, got)
		s.made = append(s.made, c)
		switch c.kind {
		case kindHold:
			s.held = append(s.held, c)
		case kindLoss, kindWin:
			s.settled = append(s.settled, c)
		}
		s.answers[string(c.kind)]++
	}
	return nil
}

// makeAndCommit makes the call in a transaction of its own and commits it
// whatever the ledger answered: a refusal must leave the transaction usable,
// so the commit after it must succeed.
func makeAndCommit(ctx context.Context, pool *pgxpool.Pool, c ledgerCall) (Operation, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return Operation{}, fmt.Errorf("begin: %w", err)
	}
	// Does nothing after a commit.
	defer func() { _ = tx.Rollback(ctx) }()

	result, callErr := c.make(ctx, tx)
	refusal := errors.Is(callErr, ErrInsufficientFunds) || errors.Is(callErr, ErrKeyReused) ||
		errors.Is(callErr, ErrNotHeld) || errors.Is(callErr, ErrHoldClosed) || errors.Is(callErr, ErrNotSettled)
	if callErr != nil && !refusal {
		return Operation{}, callErr
	}
	if err := tx.Commit(ctx); err != nil {
		if callErr != nil {
			return Operation{}, fmt.Errorf("commit after the refusal %q: %w", callErr.Error(), err)
		}
		return Operation{}, fmt.Errorf("commit: %w", err)
	}
	return result, callErr
}
