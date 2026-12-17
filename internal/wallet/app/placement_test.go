package app_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
)

// placedAtOnce is what 50 PlaceBet calls with one key, sent at once, got.
type placedAtOnce struct {
	betIDs  map[string]int
	aborted int
	other   []error
}

const calls = 50

func placeAtOnce(f *fixture, req *walletv1.PlaceBetRequest) placedAtOnce {
	var (
		group  sync.WaitGroup
		mu     sync.Mutex
		result = placedAtOnce{betIDs: map[string]int{}}
	)
	start := make(chan struct{})
	for range calls {
		group.Go(func() {
			<-start
			response, err := f.place(req)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case status.Code(err) == codes.Aborted:
				result.aborted++
			case err != nil:
				result.other = append(result.other, err)
			case response.GetAccepted() == nil:
				result.other = append(result.other, fmt.Errorf("refused: %v", response.GetRejected()))
			default:
				result.betIDs[response.GetAccepted().GetBet().GetBetId()]++
			}
		})
	}
	close(start)
	group.Wait()
	return result
}

// oneBet says what is wrong with the state after the calls, nil when there
// is one bet with one hold, one key with its answer and one event of each.
func oneBet(f *fixture, placed placedAtOnce, before written, cashBefore string) error {
	var problems []error
	if len(placed.other) > 0 {
		problems = append(problems, fmt.Errorf("%d calls failed otherwise than ABORTED, the first: %w", len(placed.other), placed.other[0]))
	}
	if len(placed.betIDs) != 1 {
		problems = append(problems, fmt.Errorf("the calls got the bets %v, want one bet for all that were answered", placed.betIDs))
	}
	got := f.written()
	want := written{
		keys: before.keys + 1, answers: before.answers + 1, bets: before.bets + 1, selections: before.selections + 1,
		holds: before.holds + 1, events: before.events + 2, staked: "10.000000000000000000",
	}
	if got != want {
		problems = append(problems, fmt.Errorf("written %+v, want %+v", got, want))
	}
	if accepted := f.count(`SELECT count(*) FROM outbox_events WHERE event_type = 'pocketbook.bet.v1.BetAccepted'`); accepted != 1 {
		problems = append(problems, fmt.Errorf("%d events BetAccepted, want 1", accepted))
	}
	if cash := f.cash(); mustAmount(cash).Cmp(mustAmount(cashBefore).Sub(mustAmount("10"))) != 0 {
		problems = append(problems, fmt.Errorf("cash %s, want %s less the stake once", cash, cashBefore))
	}
	return errors.Join(problems...)
}

// 50 PlaceBet calls with one key at once give one bet and one hold. Every
// call gets the same bet or ABORTED, and at least one gets the bet.
func TestPlaceBet_oneKeyOneBet(t *testing.T) {
	f := newFixture(t)
	before, cash := f.written(), f.cash()
	placed := placeAtOnce(f, f.request())
	t.Logf("%d calls got the bet, %d ABORTED", calls-placed.aborted-len(placed.other), placed.aborted)
	if err := oneBet(f, placed, before, cash); err != nil {
		t.Fatal(err)
	}

	// What this proves: the calls stand on the unique keys, and the test
	// sees them gone. Without the API keys' primary key the key's insert,
	// an INSERT ... ON CONFLICT (scope, key), has no unique index to meet a
	// conflict on and fails, so every call is an error and no bet is made.
	// It is not a second bet: no constraint can be taken away to make one,
	// since while the primary key is there the calls of a key wait for
	// each other on its row and the one after a bet finds it, and without
	// it no call runs.
	t.Run("without the unique keys the calls fail and the test turns red", func(t *testing.T) {
		f := newFixture(t)
		for _, statement := range []string{
			`ALTER TABLE idempotency_keys DROP CONSTRAINT idempotency_keys_pkey`,
			`ALTER TABLE bet.bets DROP CONSTRAINT bets_one_per_key`,
		} {
			if _, err := f.pool.Exec(f.ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		before, cash := f.written(), f.cash()
		if err := oneBet(f, placeAtOnce(f, f.request()), before, cash); err == nil {
			t.Fatal("one bet without the unique keys: the test would not see them gone")
		} else {
			t.Logf("red, as it must be: %v", err)
		}
	})
}

// The rows a refusal must leave alone: the bet, its selection, its hold and
// its events. The key gets the answer.
func refusalWroteOnlyTheKey(t *testing.T, before, after written) {
	t.Helper()
	before.keys, before.answers = before.keys+1, before.answers+1
	// A refusal at the limit of the day or at the hold has locked the day
	// first, and may leave its row, empty; the sum stays.
	if before.staked == "none" && after.staked == "0.000000000000000000" {
		after.staked = "none"
	}
	if after != before {
		t.Errorf("after the refusal %+v, want %+v: the key with its answer and nothing else", after, before)
	}
}

// Every refusal code has a case that gets it. The refusal is stored under
// the key: the same request after the cause is gone gets the same code. No
// bet, no hold and no event is written.
func TestPlaceBet_refusalsStored(t *testing.T) {
	const (
		oddsChanged     = walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED
		marketSuspended = walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_MARKET_SUSPENDED
		lineStale       = walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LINE_STALE
		noFunds         = walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS
		limit           = walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED
		blocked         = walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED
	)
	tests := []struct {
		name string
		// arrange makes the cause and changes the request; fix takes the
		// cause away again.
		arrange  func(f *fixture, req *walletv1.PlaceBetRequest)
		fix      func(f *fixture)
		want     walletv1.PlaceBetRejectionCode
		wantOdds string
	}{
		{
			name:     "the odds went below the requested ones",
			arrange:  func(f *fixture, _ *walletv1.PlaceBetRequest) { f.setLine(f.selection, "1.80", open, 2) },
			fix:      func(f *fixture) { f.setLine(f.selection, "1.85", open, 3) },
			want:     oddsChanged,
			wantOdds: "1.8",
		},
		{name: "the market is suspended", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.setLine(f.selection, "1.85", linev1.MarketStatus_MARKET_STATUS_SUSPENDED, 2)
		}, fix: func(f *fixture) { f.setLine(f.selection, "1.85", open, 3) }, want: marketSuspended},
		{name: "the market is closed", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.setLine(f.selection, "1.85", linev1.MarketStatus_MARKET_STATUS_CLOSED, 2)
		}, fix: func(f *fixture) { f.setLine(f.selection, "1.85", open, 3) }, want: marketSuspended},
		{name: "the selection is not in the line", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) {
			req.Selections[0].SelectionId = unknownSelection.String()
		}, fix: func(f *fixture) { f.setLine(unknownSelection, "1.85", open, 1) }, want: marketSuspended},
		{name: "the partition is behind longer than the threshold", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.fallBehind(staleAfter + time.Second)
		}, fix: func(f *fixture) { f.catchUp() }, want: lineStale},
		{name: "the cash is less than the stake", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) {
			f.mustAccept(f.withStake(f.request(), "600"))
			req.Stake = "500"
		}, fix: func(f *fixture) { f.deposit(f.player, "USD", "200") }, want: noFunds},
		{name: "the player has no account in the currency", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) {
			req.Currency = "USDT"
		}, fix: func(f *fixture) { f.deposit(f.player, "USDT", "100") }, want: noFunds},
		{name: "a stake below the least", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) { req.Stake = "0.99" },
			fix: func(f *fixture) { f.reconfigure(func(c *app.Config) { c.StakeMin = mustAmount("0.5") }) }, want: limit},
		{name: "a stake above the most", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) { req.Stake = "1000.01" },
			fix: func(f *fixture) {
				f.reconfigure(func(c *app.Config) { c.StakeMax = mustAmount("2000") })
				f.deposit(f.player, "USD", "1")
			}, want: limit},
		{name: "a stake over what the day leaves", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) {
			f.setPlayer(f.player, 2, active, "100", false)
			f.mustAccept(f.withStake(f.request(), "60"))
			req.Stake = "50"
		}, fix: func(f *fixture) { f.setPlayer(f.player, 3, active, "", false) }, want: limit},
		{name: "the player is blocked", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.setPlayer(f.player, 2, playerv1.PlayerStatus_PLAYER_STATUS_BLOCKED, "", false)
		}, fix: func(f *fixture) { f.setPlayer(f.player, 3, active, "", false) }, want: blocked},
		{name: "the player is deleted", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.setPlayer(f.player, 2, active, "", true)
		}, fix: func(f *fixture) { f.setPlayer(f.player, 3, active, "", false) }, want: blocked},
		{name: "the player has no projection", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) {
			req.PlayerId = unknownPlayer.String()
		}, fix: func(f *fixture) {
			f.setPlayer(unknownPlayer, 1, active, "", false)
			f.deposit(unknownPlayer, "USD", "100")
		}, want: blocked},
		{name: "the player is of another brand", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.setPlayerOfBrand(uuid.Must(uuid.NewV7()), f.player, 2, active, "", false)
		}, fix: func(f *fixture) { f.setPlayer(f.player, 3, active, "", false) }, want: blocked},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			req := f.request()
			tt.arrange(f, req)
			before := f.written()

			response, err := f.place(req)
			if err != nil {
				t.Fatalf("PlaceBet: %v", err)
			}
			refusal := response.GetRejected()
			if refusal.GetCode() != tt.want || refusal.GetCurrentOdds() != tt.wantOdds {
				t.Fatalf("PlaceBet = %v, want the refusal %s with current_odds %q", response, tt.want, tt.wantOdds)
			}
			refusalWroteOnlyTheKey(t, before, f.written())

			// The cause is gone, and the request again gets the stored
			// answer, not a new check.
			tt.fix(f)
			again, err := f.place(req)
			if err != nil {
				t.Fatalf("the repeat: %v", err)
			}
			if !proto.Equal(again, response) {
				t.Errorf("the repeat = %v, want the stored answer %v", again, response)
			}
			// While the same request under a new key is taken now.
			req.IdempotencyKey = uuid.Must(uuid.NewV7()).String()
			if fresh, err := f.place(req); err != nil || fresh.GetAccepted() == nil {
				t.Errorf("the request under a new key once the cause is gone = %v, %v; want it accepted", fresh, err)
			}
		})
	}
}

// The rules' edges that let a bet in.
func TestPlaceBet_edges(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(f *fixture, req *walletv1.PlaceBetRequest)
		// wantOdds are the odds the bet is fixed at.
		wantOdds string
	}{
		{name: "the odds now equal to the requested ones", arrange: func(*fixture, *walletv1.PlaceBetRequest) {}, wantOdds: "1.85"},
		{name: "the odds now above the requested ones", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.setLine(f.selection, "1.95", open, 2)
		}, wantOdds: "1.85"},
		{name: "a stake of the least", arrange: func(_ *fixture, req *walletv1.PlaceBetRequest) { req.Stake = "1" }, wantOdds: "1.85"},
		{name: "a stake of the most", arrange: func(_ *fixture, req *walletv1.PlaceBetRequest) { req.Stake = "1000" }, wantOdds: "1.85"},
		{name: "a partition behind for less than the threshold", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.fallBehind(staleAfter - time.Second)
		}, wantOdds: "1.85"},
		{name: "a quiet partition at its end", arrange: func(f *fixture, _ *walletv1.PlaceBetRequest) {
			f.clock.advance(time.Hour)
		}, wantOdds: "1.85"},
		{name: "a stake up to what the day leaves", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) {
			f.setPlayer(f.player, 2, active, "100", false)
			f.mustAccept(f.withStake(f.request(), "60"))
			req.Stake = "40"
		}, wantOdds: "1.85"},
		{name: "the day of another currency counts apart", arrange: func(f *fixture, req *walletv1.PlaceBetRequest) {
			f.setPlayer(f.player, 2, active, "100", false)
			f.mustAccept(f.withStake(f.request(), "60"))
			f.deposit(f.player, "EUR", "100")
			req.Stake, req.Currency = "50", "EUR"
		}, wantOdds: "1.85"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			req := f.request()
			tt.arrange(f, req)
			response, err := f.place(req)
			if err != nil {
				t.Fatalf("PlaceBet: %v", err)
			}
			bet := response.GetAccepted().GetBet()
			if bet == nil || bet.GetSelections()[0].GetOdds() != tt.wantOdds || bet.GetStatus() != betv1.BetStatus_BET_STATUS_ACCEPTED {
				t.Errorf("PlaceBet = %v, want the bet accepted at %s", response, tt.wantOdds)
			}
		})
	}
}

// The errors that are not stored under the key.
func TestPlaceBet_errorsNotStored(t *testing.T) {
	t.Run("the same key with another request", placeKeyReused)
	t.Run("the key ran out and its bet lives", placeKeyRanOut)
	t.Run("a request while the first one with the key runs", placeKeyBusy)

	invalid := []struct {
		name   string
		change func(req *walletv1.PlaceBetRequest)
	}{
		{"a currency the service does not take", func(req *walletv1.PlaceBetRequest) { req.Currency = "GBP" }},
		{"no currency", func(req *walletv1.PlaceBetRequest) { req.Currency = "" }},
		{"two selections", func(req *walletv1.PlaceBetRequest) {
			req.Selections = append(req.Selections, &betv1.BetSelection{SelectionId: uuid.Must(uuid.NewV7()).String(), Odds: "2", OddsVersion: 1})
		}},
		{"no selection", func(req *walletv1.PlaceBetRequest) { req.Selections = nil }},
		{"a stake that is no number", func(req *walletv1.PlaceBetRequest) { req.Stake = "ten" }},
		{"a stake with an exponent", func(req *walletv1.PlaceBetRequest) { req.Stake = "1e2" }},
		{"odds that are no number", func(req *walletv1.PlaceBetRequest) { req.Selections[0].Odds = "evens" }},
		{"odds of one", func(req *walletv1.PlaceBetRequest) { req.Selections[0].Odds = "1" }},
		{"odds version zero", func(req *walletv1.PlaceBetRequest) { req.Selections[0].OddsVersion = 0 }},
		{"a selection that is no UUID", func(req *walletv1.PlaceBetRequest) { req.Selections[0].SelectionId = "home" }},
		{"a player that is no UUID", func(req *walletv1.PlaceBetRequest) { req.PlayerId = "42" }},
		{"no brand", func(req *walletv1.PlaceBetRequest) { req.BrandId = "" }},
		{"no key", func(req *walletv1.PlaceBetRequest) { req.IdempotencyKey = "" }},
		{"a key longer than 255 bytes", func(req *walletv1.PlaceBetRequest) { req.IdempotencyKey = strings.Repeat("k", 256) }},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			req := f.request()
			tt.change(req)
			before := f.written()
			if _, err := f.place(req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("PlaceBet = %v, want INVALID_ARGUMENT", err)
			}
			if after := f.written(); after != before {
				t.Errorf("written %+v, want %+v: nothing, not even the key", after, before)
			}
		})
	}

	t.Run("an invalid request leaves its key free", func(t *testing.T) {
		f := newFixture(t)
		req := f.request()
		req.Currency = "GBP"
		if _, err := f.place(req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("PlaceBet = %v, want INVALID_ARGUMENT", err)
		}
		req.Currency = "USD"
		if response, err := f.place(req); err != nil || response.GetAccepted() == nil {
			t.Errorf("the request with the same key, mended = %v, %v; want it accepted", response, err)
		}
	})
}

func placeKeyReused(t *testing.T) {
	f := newFixture(t)
	req := f.mustAccept(f.request())
	req.Stake = "11"
	_, err := f.place(req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "IDEMPOTENCY_KEY_REUSED") {
		t.Fatalf("PlaceBet = %v, want FAILED_PRECONDITION IDEMPOTENCY_KEY_REUSED", err)
	}
	if got := f.count(`SELECT count(*) FROM bet.bets`); got != 1 {
		t.Errorf("%d bets, want the first one only", got)
	}
}

func placeKeyRanOut(t *testing.T) {
	f := newFixture(t)
	req := f.mustAccept(f.request())
	if _, err := f.pool.Exec(f.ctx, `DELETE FROM idempotency_keys`); err != nil {
		t.Fatal(err)
	}
	before := f.written()
	_, err := f.place(req)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("PlaceBet = %v, want FAILED_PRECONDITION IDEMPOTENCY_KEY_REUSED", err)
	}
	if after := f.written(); after != before {
		t.Errorf("written %+v after the refusal, want %+v: nothing, not even the key", after, before)
	}
}

func placeKeyBusy(t *testing.T) {
	f := newFixture(t)
	req := f.request()
	held, release := make(chan struct{}), make(chan struct{})
	f.wallet.SetAfterWrite(func(ctx context.Context, step string) error {
		if step == app.StepKey {
			close(held)
			<-release
		}
		return nil
	})
	// The first request is let go whatever becomes of the test, so that no
	// call is left waiting in the hook.
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(letGo)
	first := make(chan error, 1)
	go func() {
		_, err := f.place(req)
		first <- err
	}()
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		t.Fatal("the first request did not take its key within 30 s")
	}
	f.wallet.SetAfterWrite(nil)

	started := time.Now()
	_, err := f.place(req)
	took := time.Since(started)
	letGo()
	if status.Code(err) != codes.Aborted {
		t.Fatalf("PlaceBet while the first one runs = %v, want ABORTED", err)
	}
	if took > 2*time.Second {
		t.Errorf("ABORTED came after %s, want it after the wait of 100ms", took)
	}
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("the first request: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the first request has not ended 30 s after it was let go")
	}
	if response, err := f.place(req); err != nil || response.GetAccepted() == nil {
		t.Errorf("the request after the first one = %v, %v; want the bet of the first one", response, err)
	}
}

// The bet, the hold and the events appear together or not at all. PlaceBet's
// transaction is cut after every step that writes, by an error and by its
// context's end: after the rollback none of the rows is there, and the day
// has its old sum. The same request then runs to its end and leaves all of
// them.
//
// The test calls the API in the process, not over gRPC: the context the test
// cancels is then the transaction's, and the cut falls exactly after the
// step. Over gRPC the cancellation reaches the server a moment later, and a
// cut after the last step may come after the commit: the client loses the
// answer of a bet that exists, and gets it with the key.
func TestPlaceBet_oneTransaction(t *testing.T) {
	steps := []string{app.StepKey, app.StepDay, app.StepHold, app.StepDayTotal, app.StepBet, app.StepSelection, app.StepBetAccepted, app.StepBalanceChanged, app.StepAnswer}
	for _, step := range steps {
		for _, cut := range []string{"error", "cancel"} {
			t.Run(step+" "+cut, func(t *testing.T) { cutAfter(t, step, cut) })
		}
	}
}

// cutAfter cuts a bet's transaction after the step, by an error or by
// cancelling its context, and checks that nothing of it stays; the same
// request after it writes everything at once.
func cutAfter(t *testing.T, step, cut string) {
	f := newFixture(t)
	// A bet before: the day has a row and a sum to keep.
	f.mustAccept(f.request())
	before := f.written()
	cash := f.cash()

	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	reached := false
	f.wallet.SetAfterWrite(func(_ context.Context, name string) error {
		if name != step {
			return nil
		}
		reached = true
		if cut == "cancel" {
			cancel()
			return nil
		}
		return errors.New("cut by the test")
	})
	req := f.request()
	if _, err := f.server.PlaceBet(ctx, req); err == nil {
		t.Fatal("PlaceBet = nil, want the error of the cut")
	}
	f.wallet.SetAfterWrite(nil)
	if !reached {
		t.Fatalf("the transaction did not reach the step %s", step)
	}
	if after := f.written(); after != before {
		t.Errorf("after the cut %+v, want %+v as before it", after, before)
	}
	if got := f.cash(); got != cash {
		t.Errorf("cash %s after the cut, want %s", got, cash)
	}

	// The same request, not cut, writes everything at once.
	response, err := f.place(req)
	if err != nil || response.GetAccepted() == nil {
		t.Fatalf("the request after the cut = %v, %v; want it accepted", response, err)
	}
	want := written{
		keys: before.keys + 1, answers: before.answers + 1, bets: before.bets + 1, selections: before.selections + 1,
		holds: before.holds + 1, events: before.events + 2, staked: "20.000000000000000000",
	}
	if after := f.written(); after != want {
		t.Errorf("after the bet %+v, want %+v", after, want)
	}
}

var (
	open             = linev1.MarketStatus_MARKET_STATUS_OPEN
	active           = playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE
	unknownSelection = uuid.MustParse("0b8e7c1e-0000-4000-8000-000000000001")
	unknownPlayer    = uuid.MustParse("0b8e7c1e-0000-4000-8000-000000000002")
)

// mustAccept places the bet and fails the test unless it is accepted; it
// returns the request.
func (f *fixture) mustAccept(req *walletv1.PlaceBetRequest) *walletv1.PlaceBetRequest {
	f.t.Helper()
	response, err := f.place(req)
	if err != nil || response.GetAccepted() == nil {
		f.t.Fatalf("PlaceBet = %v, %v; want it accepted", response, err)
	}
	return req
}

func (f *fixture) withStake(req *walletv1.PlaceBetRequest, stake string) *walletv1.PlaceBetRequest {
	req.Stake = stake
	return req
}

// fallBehind puts partition 0's reader behind the partition's end, the last
// message it read written this long ago.
func (f *fixture) fallBehind(by time.Duration) {
	f.t.Helper()
	at := betting.Position{Partition: 0, Offset: f.offset, Written: f.clock.Now(), End: f.offset + 10}
	f.offset++
	if err := f.line.Apply(lineUpdated(uuid.Must(uuid.NewV7()), "2", open, 1), at); err != nil {
		f.t.Fatal(err)
	}
	f.clock.advance(by)
}

// catchUp brings partition 0's reader to its end.
func (f *fixture) catchUp() {
	f.line.Skip(betting.Position{Partition: 0, Offset: f.offset + 9, Written: f.clock.Now(), End: f.offset + 10})
	f.offset += 10
}

// barrierAt holds n calls' transactions after the step until all n have
// reached it, then lets them all go on at once; with after, every one then
// waits that long after its hold, while it keeps the day and the accounts
// locked. A call that waits 10 s goes on alone, so a broken barrier cannot
// hang the test.
func barrierAt(f *fixture, step string, n int, after time.Duration) {
	var (
		mu      sync.Mutex
		reached int
		all     = make(chan struct{})
	)
	f.wallet.SetAfterWrite(func(_ context.Context, name string) error {
		if name == step {
			mu.Lock()
			reached++
			if reached == n {
				close(all)
			}
			mu.Unlock()
			select {
			case <-all:
			case <-time.After(10 * time.Second):
			}
		}
		if name == app.StepHold && after > 0 {
			time.Sleep(after)
		}
		return nil
	})
}

// placedTogether is what PlaceBet calls of different keys got.
type placedTogether struct {
	accepted int
	refused  map[string]int
	failed   []error
}

func placeTogether(f *fixture, reqs []*walletv1.PlaceBetRequest) placedTogether {
	result := placedTogether{refused: map[string]int{}}
	var (
		mu    sync.Mutex
		group sync.WaitGroup
	)
	for _, req := range reqs {
		group.Go(func() {
			response, err := f.place(req)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				result.failed = append(result.failed, err)
			case response.GetAccepted() != nil:
				result.accepted++
			default:
				result.refused[response.GetRejected().GetCode().String()]++
			}
		})
	}
	group.Wait()
	return result
}

// The day's lock keeps the daily limit: one player's bets under different
// keys, all inside their transactions at once, with a limit that lets one
// of them in. One is accepted, every other one is refused with
// LIMIT_EXCEEDED after it waited for the day, and none fails: without the
// lock they would all pass the check and fail on the day's update.
func TestLockDay_dailyLimitAtOnce(t *testing.T) {
	f := newFixture(t)
	f.setPlayer(f.player, 2, active, "100", false)
	// A bet before: the day's row exists, so the bets below meet on its
	// lock, not on its insert.
	f.mustAccept(f.withStake(f.request(), "10"))
	const n = 16
	var reqs []*walletv1.PlaceBetRequest
	for range n {
		reqs = append(reqs, f.withStake(f.request(), "50"))
	}
	barrierAt(f, app.StepKey, n, 0)
	got := placeTogether(f, reqs)
	f.wallet.SetAfterWrite(nil)

	if len(got.failed) > 0 {
		t.Errorf("%d calls failed, the first: %v", len(got.failed), got.failed[0])
	}
	if got.accepted != 1 || got.refused["PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED"] != n-1 {
		t.Errorf("%d accepted and %v refused, want 1 and %d LIMIT_EXCEEDED", got.accepted, got.refused, n-1)
	}
	if w := f.written(); w.staked != "60.000000000000000000" || w.bets != 2 || w.holds != 2 {
		t.Errorf("written %+v, want two bets, two holds and 60 staked", w)
	}
}

// The wait for a key bounds the key alone: one player's bets under
// different keys queue on the day and on the accounts, each holding them
// 20 ms, far longer in all than the 100 ms a request waits for a key, and
// every one is accepted.
func TestLockDay_allPassAtOnce(t *testing.T) {
	f := newFixture(t)
	const n = 16
	var reqs []*walletv1.PlaceBetRequest
	for range n {
		reqs = append(reqs, f.withStake(f.request(), "5"))
	}
	barrierAt(f, app.StepKey, n, 20*time.Millisecond)
	got := placeTogether(f, reqs)
	f.wallet.SetAfterWrite(nil)

	if len(got.failed) > 0 {
		t.Errorf("%d calls failed, the first: %v", len(got.failed), got.failed[0])
	}
	if got.accepted != n {
		t.Errorf("%d accepted, want %d (refused %v)", got.accepted, n, got.refused)
	}
}
