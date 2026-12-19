package app_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/grpcapi"
	"github.com/MoloF/pocketbook/internal/wallet/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The back-office in wallet-service beyond its own tests' cases: a
// settlement by hand's money for every state a bet can be in, the void
// after it, the hand's races with the feed and with the void, the latch's
// second line, a bet that does not wait for a change of the settings, one
// connection a call, and the stand's seed.

// totalOf is the player's cash, hold and debt in USD, summed.
func (f *fixture) totalOf(player uuid.UUID) money.Amount {
	f.t.Helper()
	cash, hold, debt := f.balances(player)
	return mustAmount(cash).Add(mustAmount(hold)).Add(mustAmount(debt))
}

// unbalancedOperations counts the ledger's operations whose entries, on
// every account, the house's among them, do not sum to zero.
func (f *fixture) unbalancedOperations() int {
	f.t.Helper()
	return f.count(`SELECT count(*) FROM (SELECT tx_id FROM wallet.ledger_entries GROUP BY tx_id HAVING sum(amount) <> 0) AS unbalanced`)
}

// handCase is a bet's state before the hand, the hand's outcome and what it
// leaves.
type handCase struct {
	name     string
	feed     commonv1.Outcome // UNSPECIFIED: the bet has no result
	feedPays string
	// short places a second bet of 1000 after the result, so that the cash
	// holds less than the hand takes back.
	short    bool
	hand     commonv1.Outcome
	payout   string
	debt     string
	moves    bool // the hand moves the cash or the hold
	handKind string
}

// The hand moves a bet's money to its outcome's payout from whatever the
// bet had: nothing, a feed's loss or win, and a cash too short for what it
// takes back, whose rest goes to the debt. The stake of 10 at 2.5 pays 25
// for a win, 0 for a loss and 10 for a void, so the player has 990 + the
// payout across cash, hold and debt; every operation sums to zero;
// BalanceChanged comes only when the cash or the hold moved. A void after
// the hand brings the bet back to its stake: the player has its 1000 again.
func TestSettleBetManually_fromAnyState(t *testing.T) {
	for _, tt := range []handCase{
		{name: "no result, won by hand", hand: commonv1.Outcome_OUTCOME_WIN, payout: "25", debt: "0", moves: true, handKind: "win"},
		{name: "no result, lost by hand", hand: commonv1.Outcome_OUTCOME_LOSE, payout: "0", debt: "0", moves: true, handKind: "loss"},
		{name: "no result, void by hand", hand: commonv1.Outcome_OUTCOME_VOID, payout: "10", debt: "0", moves: true, handKind: "win"},
		{name: "won by the feed, lost by hand", feed: commonv1.Outcome_OUTCOME_WIN, feedPays: "25", hand: commonv1.Outcome_OUTCOME_LOSE, payout: "0", debt: "0", moves: true, handKind: "resettlement"},
		{name: "lost by the feed, won by hand", feed: commonv1.Outcome_OUTCOME_LOSE, feedPays: "0", hand: commonv1.Outcome_OUTCOME_WIN, payout: "25", debt: "0", moves: true, handKind: "resettlement"},
		{name: "won by the feed, void by hand", feed: commonv1.Outcome_OUTCOME_WIN, feedPays: "25", hand: commonv1.Outcome_OUTCOME_VOID, payout: "10", debt: "0", moves: true, handKind: "resettlement"},
		{name: "lost by the feed, void by hand", feed: commonv1.Outcome_OUTCOME_LOSE, feedPays: "0", hand: commonv1.Outcome_OUTCOME_VOID, payout: "10", debt: "0", moves: true, handKind: "resettlement"},
		{name: "won by the feed, won by hand", feed: commonv1.Outcome_OUTCOME_WIN, feedPays: "25", hand: commonv1.Outcome_OUTCOME_WIN, payout: "25", debt: "0", moves: false, handKind: "resettlement"},
		{name: "won by the feed, lost by hand on a short cash", feed: commonv1.Outcome_OUTCOME_WIN, feedPays: "25", short: true, hand: commonv1.Outcome_OUTCOME_LOSE, payout: "0", debt: "-10", moves: true, handKind: "resettlement"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			bet := f.betBeforeHand(t, tt)
			f.checkHand(t, bet, tt)
			f.checkVoidAfterHand(t, bet, tt.debt)
		})
	}
}

// betBeforeHand places a bet of 10 at 2.5 and brings it to the case's state
// before the hand.
func (f *fixture) betBeforeHand(t *testing.T, tt handCase) uuid.UUID {
	t.Helper()
	settler := f.newSettler()
	bet := f.placeAt(f.player, "10", "2.5")
	if tt.feed != commonv1.Outcome_OUTCOME_UNSPECIFIED {
		if err := settler.Apply(f.ctx, f.settledEvent(bet, f.player, 1, tt.feed, tt.feedPays)); err != nil {
			t.Fatal(err)
		}
	}
	if tt.short {
		f.placeAt(f.player, "1000", "2.5")
		if cash, _, _ := f.balances(f.player); cash != "15" {
			t.Fatalf("cash %s before the hand, want 15", cash)
		}
	}
	return bet
}

// checkHand settles the bet by hand and checks the bet, the money, the
// operations and the events it leaves.
func (f *fixture) checkHand(t *testing.T, bet uuid.UUID, tt handCase) {
	t.Helper()
	balanceEvents := func() int {
		return f.count(`SELECT count(*) FROM outbox_events WHERE event_type = 'pocketbook.wallet.v1.BalanceChanged'`)
	}
	eventsBefore := balanceEvents()
	settled, err := f.settleByHand(bet, tt.hand)
	if err != nil {
		t.Fatal(err)
	}
	if settled.GetOutcome() != tt.hand || settled.GetPayout() != tt.payout || settled.GetManualSettlementAt() == nil {
		t.Errorf("the bet is %v, want %s by hand paying %s", settled, tt.hand, tt.payout)
	}
	if total, want := f.totalOf(f.player), mustAmount("990").Add(mustAmount(tt.payout)); total.Cmp(want) != 0 {
		t.Errorf("cash, hold and debt sum to %s after the hand, want %s", total, want)
	}
	if _, _, debt := f.balances(f.player); debt != tt.debt {
		t.Errorf("debt %s after the hand, want %s", debt, tt.debt)
	}
	ops := f.operationsOf(bet)
	if last, _, _ := strings.Cut(ops[len(ops)-1], " "); last != tt.handKind {
		t.Errorf("the operations of the bet are %v, want the hand last as %s", ops, tt.handKind)
	}
	if n := f.count(`SELECT count(*) FROM wallet.ledger_tx WHERE idempotency_key = $1`, "manual:"+bet.String()); n != 1 {
		t.Errorf("%d operations under manual:<bet_id>, want 1", n)
	}
	if got, want := balanceEvents()-eventsBefore, map[bool]int{true: 1, false: 0}[tt.moves]; got != want {
		t.Errorf("the hand wrote %d BalanceChanged, want %d", got, want)
	}
	if n := f.unbalancedOperations(); n != 0 {
		t.Errorf("%d operations whose entries do not sum to zero", n)
	}
}

// checkVoidAfterHand voids the bet settled by hand: the player has its 1000
// again, and the debt stays as it was.
func (f *fixture) checkVoidAfterHand(t *testing.T, bet uuid.UUID, debtBefore string) {
	t.Helper()
	if _, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: bet.String()}); err != nil {
		t.Fatal(err)
	}
	want := mustAmount("1000")
	if total := f.totalOf(f.player); total.Cmp(want) != 0 {
		t.Errorf("cash, hold and debt sum to %s after the void, want %s: the void brings the bet back to its stake", total, want)
	}
	if _, _, debt := f.balances(f.player); debt != debtBefore {
		t.Errorf("debt %s after the void, want %s: a debt is not paid back by itself", debt, debtBefore)
	}
	if n := f.unbalancedOperations(); n != 0 {
		t.Errorf("%d operations whose entries do not sum to zero after the void", n)
	}
}

// holdTheBet takes the bet's row in a transaction of its own, as a
// settlement, a void or a hand in flight does, and returns its pid; the
// transaction ends with the test unless the test commits it first.
func (f *fixture) holdTheBet(bet uuid.UUID) (pgx.Tx, int) {
	f.t.Helper()
	holder, err := f.pool.Begin(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
	var pid int
	if err := holder.QueryRow(f.ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		f.t.Fatal(err)
	}
	if _, err := holder.Exec(f.ctx, `SELECT 1 FROM bet.bets WHERE id = $1 FOR NO KEY UPDATE`, bet); err != nil {
		f.t.Fatal(err)
	}
	return holder, pid
}

// waitForLockWaiters waits until n sessions of the test's database wait for
// a lock, as pg_stat_activity shows; it fails the test after 10 s.
func (f *fixture) waitForLockWaiters(n int, done ...<-chan error) {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if f.count(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) >= n {
			return
		}
		for _, d := range done {
			select {
			case err := <-d:
				f.t.Fatalf("a call ended while the row of the bet was held: %v", err)
			default:
			}
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("fewer than %d sessions wait for a lock: the calls do not wait for the row of the bet", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// raceCall is one of the two calls that race on a bet's row.
type raceCall func(f *fixture, s *app.Settler, bet uuid.UUID) error

// raceCase is two calls in their order and the end they leave.
type raceCase struct {
	name          string
	first, second raceCall
	// secondRefused is the reason the second call is refused with, empty
	// when it passes.
	secondRefused string
	status        string
	outcome       string
	resultVersion int64
	total         string // the player's cash, hold and debt
	operations    []string
	skippedManual float64
}

// The hand races the feed and the void, each in both orders. The bet's row
// is held while the first call, then the second, comes to wait for it, as
// pg_stat_activity shows; then it is let go, and PostgreSQL hands the row to
// the waiters in the order they came (the tuple's lock). The end is the one
// of the two calls one after the other: the hand over the feed resettles
// to its payout; the feed after the hand is skipped as manual; the void
// after the hand brings the bet to its stake; the hand after the void is
// FAILED_PRECONDITION BET_VOIDED. No money moves twice.
func TestSettleBetManually_races(t *testing.T) {
	feedWins := func(f *fixture, s *app.Settler, bet uuid.UUID) error {
		return s.Apply(f.ctx, f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25"))
	}
	handLoses := func(f *fixture, _ *app.Settler, bet uuid.UUID) error {
		_, err := f.settleByHand(bet, commonv1.Outcome_OUTCOME_LOSE)
		return err
	}
	handWins := func(f *fixture, _ *app.Settler, bet uuid.UUID) error {
		_, err := f.settleByHand(bet, commonv1.Outcome_OUTCOME_WIN)
		return err
	}
	void := func(f *fixture, _ *app.Settler, bet uuid.UUID) error {
		_, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: bet.String()})
		return err
	}
	for _, tt := range []raceCase{
		{name: "the feed, then the hand", first: feedWins, second: handLoses, status: "settled", outcome: "lose", resultVersion: 1, total: "990", operations: []string{"hold", "win", "resettlement"}},
		{name: "the hand, then the feed", first: handLoses, second: feedWins, status: "settled", outcome: "lose", resultVersion: 0, total: "990", operations: []string{"hold", "loss"}, skippedManual: 1},
		{name: "the hand, then the void", first: handWins, second: void, status: "voided", outcome: "win", resultVersion: 0, total: "1000", operations: []string{"hold", "win", "void"}},
		{name: "the void, then the hand", first: void, second: handWins, secondRefused: grpcapi.ReasonBetVoided, status: "voided", outcome: "", resultVersion: 0, total: "1000", operations: []string{"hold", "release"}},
	} {
		t.Run(tt.name, func(t *testing.T) { race(t, tt) })
	}
}

// race runs the case's two calls on a held bet, in their order, and checks
// the end they leave.
func race(t *testing.T, tt raceCase) {
	f := newFixture(t)
	settler := f.newSettler()
	bet := f.placeAt(f.player, "10", "2.5")
	skippedBefore := testutil.ToFloat64(settler.Skipped(app.SkippedManual))

	holder, _ := f.holdTheBet(bet)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- tt.first(f, settler, bet) }()
	f.waitForLockWaiters(1, first)
	go func() { second <- tt.second(f, settler, bet) }()
	f.waitForLockWaiters(2, first, second)
	if err := holder.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}

	if err := <-first; err != nil {
		t.Fatalf("the first call: %v", err)
	}
	err := <-second
	switch {
	case tt.secondRefused == "" && err != nil:
		t.Fatalf("the second call: %v", err)
	case tt.secondRefused != "" && (status.Code(err) != codes.FailedPrecondition || reasonOf(err) != tt.secondRefused):
		t.Fatalf("the second call got %v, want FAILED_PRECONDITION %s", err, tt.secondRefused)
	}

	got := f.betState(bet)
	if got.status != tt.status || got.outcome != tt.outcome || got.resultVersion != tt.resultVersion {
		t.Errorf("the bet is %+v, want %s, outcome %q, result version %d", got, tt.status, tt.outcome, tt.resultVersion)
	}
	if total := f.totalOf(f.player); total.Cmp(mustAmount(tt.total)) != 0 {
		t.Errorf("cash, hold and debt sum to %s, want %s", total, tt.total)
	}
	var kinds []string
	for _, op := range f.operationsOf(bet) {
		kind, _, _ := strings.Cut(op, " ")
		kinds = append(kinds, kind)
	}
	if !equalStrings(kinds, tt.operations) {
		t.Errorf("the operations of the bet are %v, want %v", kinds, tt.operations)
	}
	if got := testutil.ToFloat64(settler.Skipped(app.SkippedManual)) - skippedBefore; got != tt.skippedManual {
		t.Errorf("settlement_skipped_total{reason=manual} grew by %v, want %v", got, tt.skippedManual)
	}
	if n := f.unbalancedOperations(); n != 0 {
		t.Errorf("%d operations whose entries do not sum to zero", n)
	}
}

// The hand's statement is its latch's second line: the code refuses a
// second hand and a voided bet before it, and the statement itself sets the
// latch once. On a bet settled by hand or voided it changes no row, and the
// row stays as it was.
func TestSettleBetManually_statementOnce(t *testing.T) {
	f := newFixture(t)
	byHand := f.placeAt(f.player, "10", "2.5")
	if _, err := f.settleByHand(byHand, commonv1.Outcome_OUTCOME_WIN); err != nil {
		t.Fatal(err)
	}
	voided := f.placeAt(f.player, "10", "2.5")
	if _, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: voided.String()}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		bet  uuid.UUID
	}{{"settled by hand", byHand}, {"voided", voided}} {
		t.Run(tt.name, func(t *testing.T) {
			before := f.betState(tt.bet)
			var latchBefore *time.Time
			if err := f.pool.QueryRow(f.ctx, `SELECT manual_settlement_at FROM bet.bets WHERE id = $1`, tt.bet).Scan(&latchBefore); err != nil {
				t.Fatal(err)
			}
			_, err := store.SettleBetManually(f.ctx, f.pool, ids.BetID{UUID: tt.bet}, betting.OutcomeLose, mustAmount("0"))
			if !errors.Is(err, pgx.ErrNoRows) {
				t.Errorf("the statement on a bet %s got %v, want no row", tt.name, err)
			}
			var latchAfter *time.Time
			if err := f.pool.QueryRow(f.ctx, `SELECT manual_settlement_at FROM bet.bets WHERE id = $1`, tt.bet).Scan(&latchAfter); err != nil {
				t.Fatal(err)
			}
			if after := f.betState(tt.bet); after != before || (latchBefore == nil) != (latchAfter == nil) || (latchBefore != nil && !latchBefore.Equal(*latchAfter)) {
				t.Errorf("the row changed from %+v (latch %v) to %+v (latch %v)", before, latchBefore, after, latchAfter)
			}
		})
	}
}

// A bet reads its brand's currency without a lock: an admin who changes the
// settings and has not committed yet does not hold the bet up. The bet is
// checked against the settings committed before, and no session of the
// test waits for a lock while it runs.
func TestStakeBounds_noLock(t *testing.T) {
	f := newFixture(t)
	f.deposit(f.player, "EUR", "500")
	f.setBrand(brandSettings())

	admin, err := f.pool.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Rollback(context.Background()) }()
	for _, statement := range []string{
		`UPDATE wallet.brands SET name = 'Brand A changing', version = version + 1 WHERE id = $1`,
		`DELETE FROM wallet.brand_currencies WHERE brand_id = $1`,
	} {
		if _, err := admin.Exec(f.ctx, statement, f.brand); err != nil {
			t.Fatal(err)
		}
	}

	done := make(chan *walletv1.PlaceBetResponse, 1)
	failed := make(chan error, 1)
	req := f.request()
	req.Currency, req.Stake = "EUR", "10"
	go func() {
		response, err := f.place(req)
		if err != nil {
			failed <- err
			return
		}
		done <- response
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case response := <-done:
			if response.GetAccepted() == nil {
				t.Errorf("the bet got %v, want it accepted by the settings committed before", response.GetRejected())
			}
			return
		case err := <-failed:
			t.Fatalf("the bet failed: %v", err)
		default:
		}
		if n := f.count(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`); n > 0 {
			t.Fatalf("%d sessions wait for a lock while the settings change: the bet waits for the admin", n)
		}
		if time.Now().After(deadline) {
			t.Fatal("the bet did not end in 10 s")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Every back-office and bet method works on a pool of one connection: a
// call holds one connection at a time, and so one that asked for a second
// while it holds its transaction, to read the brand's settings outside it,
// say, would wait for itself until its deadline.
func TestWallet_oneConnection(t *testing.T) {
	f := newFixture(t)
	// The bet in USD comes before the settings, which do not enable USD.
	settled := f.placeAt(f.player, "10", "2.5")
	f.deposit(f.player, "EUR", "500")
	f.setBrand(brandSettings())

	config := f.pool.Config().Copy()
	config.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(f.ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	_, _, client := serve(t, testConfig(), pool, f.line, app.NewLedgerMetrics())

	brand, player := f.brand.String(), f.player.String()
	for _, tt := range []struct {
		name string
		call func(ctx context.Context) error
	}{
		{name: "PlaceBet", call: func(ctx context.Context) error {
			req := f.request()
			req.Currency, req.Stake = "EUR", "10"
			response, err := client.PlaceBet(ctx, req)
			if err == nil && response.GetAccepted() == nil {
				return errors.New("the bet was refused")
			}
			return err
		}},
		{name: "Deposit", call: func(ctx context.Context) error {
			_, err := client.Deposit(ctx, &walletv1.DepositRequest{BrandId: brand, PlayerId: player, IdempotencyKey: uuid.Must(uuid.NewV7()).String(), Amount: "5", Currency: "EUR"})
			return err
		}},
		{name: "GetBrand by its id", call: func(ctx context.Context) error {
			_, err := client.GetBrand(ctx, &walletv1.GetBrandRequest{BrandId: brand})
			return err
		}},
		{name: "GetPublicBrand by its domain", call: func(ctx context.Context) error {
			_, err := client.GetPublicBrand(ctx, &walletv1.GetPublicBrandRequest{Domain: "brand-a.localhost"})
			return err
		}},
		{name: "UpdateBrand", call: func(ctx context.Context) error {
			_, err := client.UpdateBrand(ctx, &walletv1.UpdateBrandRequest{BrandId: brand, Brand: brandSettings(), Version: 1})
			return err
		}},
		{name: "SettleBetManually", call: func(ctx context.Context) error {
			_, err := client.SettleBetManually(ctx, &walletv1.SettleBetManuallyRequest{BrandId: brand, BetId: settled.String(), Outcome: commonv1.Outcome_OUTCOME_WIN})
			return err
		}},
		{name: "ListEntries of a bet", call: func(ctx context.Context) error {
			_, err := client.ListEntries(ctx, &walletv1.ListEntriesRequest{BrandId: brand, BetId: settled.String()})
			return err
		}},
		{name: "ListEntries of a player", call: func(ctx context.Context) error {
			_, err := client.ListEntries(ctx, &walletv1.ListEntriesRequest{BrandId: brand, PlayerId: player})
			return err
		}},
		{name: "ListBets of a status", call: func(ctx context.Context) error {
			_, err := client.ListBets(ctx, &walletv1.ListBetsRequest{BrandId: brand, Status: betv1.BetStatus_BET_STATUS_SETTLED})
			return err
		}},
		{name: "VoidBet", call: func(ctx context.Context) error {
			_, err := client.VoidBet(ctx, &walletv1.VoidBetRequest{BrandId: brand, BetId: settled.String()})
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
			defer cancel()
			if err := tt.call(ctx); err != nil {
				t.Fatalf("on a pool of one connection: %v", err)
			}
			if held := pool.Stat().AcquiredConns(); held != 0 {
				t.Errorf("the call left %d connections taken", held)
			}
		})
	}
}

// ListBets with a period's end pages through it: the end is where the first
// page starts, and the next pages go on after the last bet listed, never
// from the end again.
func TestListBets_period(t *testing.T) {
	f := newFixture(t)
	var placed []string
	for range 3 {
		placed = append([]string{f.placeAt(f.player, "10", "2.5").String()}, placed...)
	}
	end := time.Now().Add(time.Hour)
	for _, player := range []string{"", f.player.String()} {
		var listed []string
		token := ""
		for page := 0; ; page++ {
			if page > 5 {
				t.Fatalf("more than 5 pages of one bet for 3 bets: %v", listed)
			}
			response, err := f.client.ListBets(f.ctx, &walletv1.ListBetsRequest{
				BrandId: f.brand.String(), PlayerId: player, PageSize: 1, PageToken: token, AcceptedTo: timestamppb.New(end),
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, bet := range response.GetBets() {
				listed = append(listed, bet.GetBetId())
			}
			if token = response.GetNextPageToken(); token == "" {
				break
			}
		}
		if !equalStrings(listed, placed) {
			t.Errorf("the pages of the player %q list %v, want %v", player, listed, placed)
		}
	}
}

// The stand's seed (deploy/compose/wallet/brands.sql) creates Brand A's and
// Brand B's settings once: applied again, as the next `make up` does, it
// keeps the change an admin made in between, the currencies too, and the
// version.
func TestUpdateBrand_seedKeepsChange(t *testing.T) {
	f := newFixture(t)
	seed, err := os.ReadFile(filepath.Join(repoRoot, "deploy", "compose", "wallet", "brands.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(f.ctx, string(seed)); err != nil {
		t.Fatalf("the seed on an empty table: %v", err)
	}
	const brandA, brandB = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	seeded, err := f.client.GetBrand(f.ctx, &walletv1.GetBrandRequest{BrandId: brandA})
	if err != nil {
		t.Fatal(err)
	}
	if seeded.GetBrand().GetVersion() != 1 || len(seeded.GetBrand().GetCurrencies()) != 2 {
		t.Fatalf("the seed made %v, want version 1 with two currencies", seeded.GetBrand())
	}
	seededB, err := f.client.GetBrand(f.ctx, &walletv1.GetBrandRequest{BrandId: brandB})
	if err != nil {
		t.Fatal(err)
	}

	changed := brandSettings()
	changed.Name, changed.Domain = "Brand A changed", "brand-a.localhost"
	changed.Currencies = []*walletv1.BrandCurrency{{Currency: "EUR", Decimals: 2, StakeMin: "2", StakeMax: "20", Enabled: true, IsDefault: true}}
	edited, err := f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: brandA, Brand: changed, Version: 1})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := f.pool.Exec(f.ctx, string(seed)); err != nil {
		t.Fatalf("the seed applied again: %v", err)
	}
	for _, tt := range []struct {
		id   string
		want *walletv1.Brand
	}{{brandA, edited.GetBrand()}, {brandB, seededB.GetBrand()}} {
		read, err := f.client.GetBrand(f.ctx, &walletv1.GetBrandRequest{BrandId: tt.id})
		if err != nil {
			t.Fatal(err)
		}
		if got := read.GetBrand(); !proto.Equal(got, tt.want) {
			t.Errorf("after the seed again the brand %s reads %v, want %v", tt.id, got, tt.want)
		}
	}
}
