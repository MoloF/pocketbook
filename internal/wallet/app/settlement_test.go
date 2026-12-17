package app_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
)

// settlement-service's settlements applied to the bets, and a bet's void.
// The bets are placed through the API; the events are given to the Settler
// as the consumer of settlement.events gives them.

// placeAt places the player's bet: stake at odds, on a selection of its
// own, and returns the bet's id.
func (f *fixture) placeAt(player uuid.UUID, stake, odds string) uuid.UUID {
	f.t.Helper()
	selection := uuid.Must(uuid.NewV7())
	f.setLine(selection, odds, linev1.MarketStatus_MARKET_STATUS_OPEN, 1)
	response, err := f.place(&walletv1.PlaceBetRequest{
		BrandId:        f.brand.String(),
		PlayerId:       player.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(),
		Selections:     []*betv1.BetSelection{{SelectionId: selection.String(), Odds: odds, OddsVersion: 1}},
		Stake:          stake,
		Currency:       "USD",
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if response.GetAccepted() == nil {
		f.t.Fatalf("the bet was refused: %v", response.GetRejected())
	}
	return uuid.MustParse(response.GetAccepted().GetBet().GetBetId())
}

// settledEvent is a BetSettled of the player's bet by a result version,
// under an event id of its own.
func (f *fixture) settledEvent(bet, player uuid.UUID, version int64, outcome commonv1.Outcome, payout string) *settlementv1.BetSettled {
	return &settlementv1.BetSettled{
		Envelope:      &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, BrandId: f.brand.String(), OccurredAt: timestamppb.Now()},
		BetId:         bet.String(),
		PlayerId:      player.String(),
		Outcome:       outcome,
		TargetPayout:  payout,
		ResultVersion: version,
	}
}

// betState is what bet.bets keeps of a bet's result.
type betState struct {
	status, outcome string
	resultVersion   int64
	payout          string
	version         int64
}

func (f *fixture) betState(bet uuid.UUID) betState {
	f.t.Helper()
	var s betState
	err := f.pool.QueryRow(f.ctx, `
		SELECT status, coalesce(outcome, ''), coalesce(result_version, 0), coalesce(payout, 0)::text, version
		FROM bet.bets WHERE id = $1`, bet).Scan(&s.status, &s.outcome, &s.resultVersion, &s.payout, &s.version)
	if err != nil {
		f.t.Fatal(err)
	}
	s.payout = mustAmount(s.payout).String()
	return s
}

// balances returns the player's cash, hold and debt in USD.
func (f *fixture) balances(player uuid.UUID) (cash, hold, debt string) {
	f.t.Helper()
	read := func(kind string) string {
		var balance string
		err := f.pool.QueryRow(f.ctx, `
			SELECT coalesce((SELECT balance::text FROM wallet.accounts
			WHERE brand_id = $1 AND owner_id = $2 AND kind = $3 AND currency = 'USD'), '0')`, f.brand, player, kind).Scan(&balance)
		if err != nil {
			f.t.Fatal(err)
		}
		return mustAmount(balance).String()
	}
	return read("cash"), read("hold"), read("debt")
}

// operationsOf returns the bet's ledger operations in their order, with
// what each moved on the player's cash and debt.
func (f *fixture) operationsOf(bet uuid.UUID) []string {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `
		SELECT t.kind, coalesce(sum(e.amount) FILTER (WHERE a.kind IN ('cash', 'debt')), 0)::text
		FROM wallet.ledger_tx AS t
		LEFT JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
		LEFT JOIN wallet.accounts AS a ON a.id = e.account_id
		WHERE t.bet_id = $1
		GROUP BY t.id, t.kind, t.created_at
		ORDER BY t.created_at, t.id`, bet)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var ops []string
	for rows.Next() {
		var kind, moved string
		if err := rows.Scan(&kind, &moved); err != nil {
			f.t.Fatal(err)
		}
		ops = append(ops, kind+" "+mustAmount(moved).String())
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return ops
}

// outboxOf decodes the outbox events of a type keyed by the player, in
// their order.
func outboxOf[E proto.Message](f *fixture, player uuid.UUID) []E {
	f.t.Helper()
	var zero E
	eventType := string(zero.ProtoReflect().Descriptor().FullName())
	rows, err := f.pool.Query(f.ctx, `SELECT payload FROM outbox_events WHERE event_type = $1 AND partition_key = $2 ORDER BY seq`, eventType, player.String())
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var events []E
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			f.t.Fatal(err)
		}
		event := zero.ProtoReflect().New().Interface().(E)
		if err := proto.Unmarshal(payload, event); err != nil {
			f.t.Fatal(err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return events
}

// A bet of 10 at 2.5 with no other money of its player: version 1 wins and
// pays 25, version 2 loses and takes the 25 back while the cash holds
// nothing, so all of it goes to the debt, version 3 wins again. Every
// version moves only the difference to what the bet has paid, and the bet
// ends with its last version's target.
func TestResettle_difference(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	player := uuid.Must(uuid.NewV7())
	f.setPlayer(player, 1, playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE, "", false)
	f.deposit(player, "USD", "10")
	bet := f.placeAt(player, "10", "2.5")

	steps := []struct {
		name             string
		before           func()
		version          int64
		outcome          commonv1.Outcome
		payout           string
		cash, hold, debt string
		// balanceChanged is whether the step writes a BalanceChanged.
		balanceChanged bool
	}{
		{name: "version 1 wins", version: 1, outcome: commonv1.Outcome_OUTCOME_WIN, payout: "25", cash: "25", hold: "0", debt: "0", balanceChanged: true},
		{
			name:    "version 2 loses while the winnings are held for another bet",
			before:  func() { f.placeAt(player, "25", "1.5") },
			version: 2, outcome: commonv1.Outcome_OUTCOME_LOSE, payout: "0", cash: "0", hold: "25", debt: "-25",
			balanceChanged: false,
		},
		{name: "version 3 wins again", version: 3, outcome: commonv1.Outcome_OUTCOME_WIN, payout: "25", cash: "25", hold: "25", debt: "-25", balanceChanged: true},
	}
	for _, step := range steps {
		if step.before != nil {
			step.before()
		}
		changedBefore := len(outboxOf[*walletv1.BalanceChanged](f, player))
		if err := settler.Apply(f.ctx, f.settledEvent(bet, player, step.version, step.outcome, step.payout)); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if cash, hold, debt := f.balances(player); cash != step.cash || hold != step.hold || debt != step.debt {
			t.Errorf("%s: cash %s, hold %s, debt %s; want %s, %s, %s", step.name, cash, hold, debt, step.cash, step.hold, step.debt)
		}
		changed := outboxOf[*walletv1.BalanceChanged](f, player)
		if wrote := len(changed) > changedBefore; wrote != step.balanceChanged {
			t.Errorf("%s: BalanceChanged written: %v, want %v", step.name, wrote, step.balanceChanged)
		}
	}

	want := []string{"hold -10", "win 25", "resettlement -25", "resettlement 25"}
	if got := f.operationsOf(bet); !slices.Equal(got, want) {
		t.Errorf("the operations of the bet and what each moved on the cash and the debt: %v, want %v", got, want)
	}
	if got := f.betState(bet); got != (betState{status: "settled", outcome: "win", resultVersion: 3, payout: "25", version: 4}) {
		t.Errorf("the bet is %+v, want settled by version 3 with payout 25, at version 4", got)
	}

	// The bet's events: one BetSettlementApplied a version, their versions
	// growing with the bet's. The balance's versions grow too, and a version
	// is never written twice.
	applied := outboxOf[*betv1.BetSettlementApplied](f, player)
	if len(applied) != 3 {
		t.Fatalf("%d BetSettlementApplied, want 3", len(applied))
	}
	for i, event := range applied {
		if event.GetEnvelope().GetEntityVersion() != int64(i+2) || event.GetResultVersion() != int64(i+1) || event.GetBetId() != bet.String() {
			t.Errorf("BetSettlementApplied %d: version %d, result version %d, bet %s; want %d, %d, %s",
				i, event.GetEnvelope().GetEntityVersion(), event.GetResultVersion(), event.GetBetId(), i+2, i+1, bet)
		}
	}
	var last int64
	for _, event := range outboxOf[*walletv1.BalanceChanged](f, player) {
		if v := event.GetEnvelope().GetEntityVersion(); v <= last {
			t.Errorf("BalanceChanged of version %d after version %d", v, last)
		} else {
			last = v
		}
	}
}

// A bet's result versions arrive in every order, some more than once, as
// the same event again or as another event with the same version: the bet
// ends with the last version, its money with that version's target,
// whatever the order.
func TestSettler_anyOrder(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	orders := [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	for _, order := range orders {
		for repeats := 1; repeats <= 3; repeats++ {
			t.Run(fmt.Sprintf("order %v, each %d times", order, repeats), func(t *testing.T) {
				player, bet := f.settleInOrder(t, settler, order, repeats)
				f.checkLastVersion(t, player, bet)
			})
		}
	}
}

// resultVersion is a version of a bet's result.
type resultVersion struct {
	number  int64
	outcome commonv1.Outcome
	payout  string
}

// threeVersions win, lose and void a bet of 10 at 2.5.
var threeVersions = []resultVersion{
	{1, commonv1.Outcome_OUTCOME_WIN, "25"},
	{2, commonv1.Outcome_OUTCOME_LOSE, "0"},
	{3, commonv1.Outcome_OUTCOME_VOID, "10"},
}

// settleInOrder places a new player's bet and applies threeVersions to it in
// the order, each repeats times, and returns the player and the bet.
func (f *fixture) settleInOrder(t *testing.T, settler *app.Settler, order []int, repeats int) (player, bet uuid.UUID) {
	t.Helper()
	player = uuid.Must(uuid.NewV7())
	f.setPlayer(player, 1, playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE, "", false)
	f.deposit(player, "USD", "100")
	bet = f.placeAt(player, "10", "2.5")

	events := make([]*settlementv1.BetSettled, len(threeVersions))
	for i, v := range threeVersions {
		events[i] = f.settledEvent(bet, player, v.number, v.outcome, v.payout)
	}
	for _, i := range order {
		for r := range repeats {
			event := events[i]
			if r == 1 {
				// Another event of the same version: not a repeat to the
				// inbox.
				v := threeVersions[i]
				event = f.settledEvent(bet, player, v.number, v.outcome, v.payout)
			}
			if err := settler.Apply(f.ctx, event); err != nil {
				t.Fatalf("apply version %d: %v", threeVersions[i].number, err)
			}
		}
	}
	return player, bet
}

// checkLastVersion checks that the bet ended with version 3, a void, and
// that its money came back to the player.
func (f *fixture) checkLastVersion(t *testing.T, player, bet uuid.UUID) {
	t.Helper()
	got := f.betState(bet)
	if got.status != "settled" || got.outcome != "void" || got.resultVersion != 3 || got.payout != "10" {
		t.Errorf("the bet is %+v, want settled by version 3, void, payout 10", got)
	}
	if cash, hold, debt := f.balances(player); cash != "100" || hold != "0" || debt != "0" {
		t.Errorf("cash %s, hold %s, debt %s; want 100, 0, 0: the stake back", cash, hold, debt)
	}
	var paid string
	if err := f.pool.QueryRow(f.ctx, `
		SELECT coalesce(sum(e.amount), 0)::text FROM wallet.ledger_tx AS t
		JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
		JOIN wallet.accounts AS a ON a.id = e.account_id
		WHERE t.bet_id = $1 AND a.kind IN ('cash', 'debt') AND t.kind <> 'hold'`, bet).Scan(&paid); err != nil {
		t.Fatal(err)
	}
	if mustAmount(paid).String() != "10" {
		t.Errorf("the bet has paid %s, want 10", paid)
	}
}

// While another transaction holds the bet's row, a settlement of the bet
// waits on that row before it touches the ledger, and then applies its
// version over what the other one left.
func TestLockSettledBet_waits(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	player := uuid.Must(uuid.NewV7())
	f.setPlayer(player, 1, playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE, "", false)
	f.deposit(player, "USD", "100")
	bet := f.placeAt(player, "10", "2.5")
	if err := settler.Apply(f.ctx, f.settledEvent(bet, player, 1, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
		t.Fatal(err)
	}

	holder, err := f.pool.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(f.ctx) }()
	var holderPID int
	if err := holder.QueryRow(f.ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(f.ctx, `SELECT 1 FROM bet.bets WHERE id = $1 FOR NO KEY UPDATE`, bet); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- settler.Apply(f.ctx, f.settledEvent(bet, player, 2, commonv1.Outcome_OUTCOME_LOSE, "0"))
	}()

	// The settlement waits for the holder, and has not touched the ledger
	// while it waits.
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiter int
		err := f.pool.QueryRow(f.ctx, `
			SELECT coalesce(min(pid), 0) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))`, holderPID).Scan(&waiter)
		if err != nil {
			t.Fatal(err)
		}
		if waiter != 0 {
			var ledgerLocks int
			err := f.pool.QueryRow(f.ctx, `
				SELECT count(*) FROM pg_locks
				WHERE pid = $1 AND relation IN ('wallet.ledger_tx'::regclass, 'wallet.accounts'::regclass)`, waiter).Scan(&ledgerLocks)
			if err != nil {
				t.Fatal(err)
			}
			if ledgerLocks != 0 {
				t.Errorf("the waiting settlement holds %d locks on the tables of the ledger: it reached the ledger before the lock on the bet", ledgerLocks)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the settlement does not wait for the row of the bet")
		}
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case err := <-done:
		t.Fatalf("the settlement ended while the row of the bet was held: %v", err)
	default:
	}

	if err := holder.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := f.betState(bet); got.resultVersion != 2 || got.payout != "0" {
		t.Errorf("the bet is %+v, want version 2 with payout 0", got)
	}
	if cash, _, _ := f.balances(player); cash != "90" {
		t.Errorf("cash %s, want 90", cash)
	}
}

// What can never be applied is ErrInvalidSettlement, which the consumer
// sends to the dead-letter topic, and it leaves nothing behind.
func TestErrInvalidSettlement(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	bet := f.placeAt(f.player, "10", "2.5")
	other := uuid.Must(uuid.NewV7())

	tests := []struct {
		name  string
		event func() *settlementv1.BetSettled
	}{
		{name: "no such bet", event: func() *settlementv1.BetSettled {
			return f.settledEvent(uuid.Must(uuid.NewV7()), f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")
		}},
		{name: "the bet of another player", event: func() *settlementv1.BetSettled {
			return f.settledEvent(bet, other, 1, commonv1.Outcome_OUTCOME_WIN, "25")
		}},
		{name: "the bet of another brand", event: func() *settlementv1.BetSettled {
			e := f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")
			e.Envelope.BrandId = uuid.Must(uuid.NewV7()).String()
			return e
		}},
		{name: "no outcome", event: func() *settlementv1.BetSettled {
			return f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_UNSPECIFIED, "25")
		}},
		{name: "a payout that is no amount", event: func() *settlementv1.BetSettled {
			return f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25.0000000000000000001")
		}},
		{name: "a negative payout", event: func() *settlementv1.BetSettled {
			return f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "-1")
		}},
		{name: "version 0", event: func() *settlementv1.BetSettled {
			return f.settledEvent(bet, f.player, 0, commonv1.Outcome_OUTCOME_WIN, "25")
		}},
		{name: "no event id", event: func() *settlementv1.BetSettled {
			e := f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")
			e.Envelope.EventId = ""
			return e
		}},
	}
	before := f.written()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := settler.Apply(f.ctx, tt.event()); !errors.Is(err, app.ErrInvalidSettlement) {
				t.Errorf("Apply = %v, want ErrInvalidSettlement", err)
			}
		})
	}
	if after := f.written(); after != before {
		t.Errorf("the refused settlements wrote %+v, want %+v", after, before)
	}
	if got := f.count(`SELECT count(*) FROM inbox`); got != 0 {
		t.Errorf("%d rows in the inbox, want none", got)
	}
	// A temporary failure is not invalid: a cancelled context.
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	if err := settler.Apply(ctx, f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")); err == nil || errors.Is(err, app.ErrInvalidSettlement) {
		t.Errorf("Apply with a cancelled context = %v, want an error that is not ErrInvalidSettlement", err)
	}
}

// The settlements that move nothing, and why: a repeat of an event, a
// version the bet has already, a voided bet, a bet settled by hand.
func TestSkipReason(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	bet := f.placeAt(f.player, "10", "2.5")
	first := f.settledEvent(bet, f.player, 2, commonv1.Outcome_OUTCOME_WIN, "25")
	if err := settler.Apply(f.ctx, first); err != nil {
		t.Fatal(err)
	}
	settled := f.written()

	for _, tt := range []struct {
		name   string
		before func()
		event  *settlementv1.BetSettled
		reason string
	}{
		{name: "the same event again", event: first},
		{name: "an older version", event: f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_LOSE, "0"), reason: app.SkippedStale},
		{name: "the same version in another event", event: f.settledEvent(bet, f.player, 2, commonv1.Outcome_OUTCOME_LOSE, "0"), reason: app.SkippedStale},
		{
			name: "a newer version of a bet settled by hand",
			before: func() {
				if _, err := f.pool.Exec(f.ctx, `UPDATE bet.bets SET manual_settlement_at = now() WHERE id = $1`, bet); err != nil {
					t.Fatal(err)
				}
			},
			event: f.settledEvent(bet, f.player, 3, commonv1.Outcome_OUTCOME_LOSE, "0"), reason: app.SkippedManual,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.before != nil {
				tt.before()
			}
			skippedBefore := skippedCounts(settler)
			if err := settler.Apply(f.ctx, tt.event); err != nil {
				t.Fatal(err)
			}
			if after := f.written(); after != settled {
				t.Errorf("wrote %+v, want %+v", after, settled)
			}
			checkSkipped(t, settler, skippedBefore, tt.reason)
			if got := f.betState(bet); got.resultVersion != 2 || got.payout != "25" {
				t.Errorf("the bet is %+v, want version 2 with payout 25", got)
			}
		})
	}
}

// skippedReasons are settlement_skipped_total's reasons.
var skippedReasons = []string{app.SkippedVoided, app.SkippedManual, app.SkippedStale}

// skippedCounts reads settlement_skipped_total by reason.
func skippedCounts(settler *app.Settler) map[string]float64 {
	counts := map[string]float64{}
	for _, reason := range skippedReasons {
		counts[reason] = testutil.ToFloat64(settler.Skipped(reason))
	}
	return counts
}

// checkSkipped checks that settlement_skipped_total grew by one for the
// reason and stayed for the others. A repeat of an event is dropped by the
// inbox and counted by it, not as a skipped settlement.
func checkSkipped(t *testing.T, settler *app.Settler, before map[string]float64, reason string) {
	t.Helper()
	for _, r := range skippedReasons {
		want := before[r]
		if r == reason {
			want++
		}
		if got := testutil.ToFloat64(settler.Skipped(r)); got != want {
			t.Errorf("settlement_skipped_total{reason=%q} = %v, want %v", r, got, want)
		}
	}
}

// voidCase is a bet's state before the void and what the void moves.
type voidCase struct {
	name string
	// settle settles the bet before the void.
	settle    func(f *fixture, s *app.Settler, bet uuid.UUID)
	operation string
	// moved is what the void puts on the player's cash.
	moved string
}

// VoidBet returns a bet: the hold of a bet that is not settled; the
// difference to the stake for a settled one, through the ledger's void; a
// repeat moves nothing; a settlement that comes after the void moves
// nothing.
func TestVoidBet(t *testing.T) {
	tests := []voidCase{
		{name: "an accepted bet: its hold is released", settle: func(*fixture, *app.Settler, uuid.UUID) {}, operation: "release", moved: "10"},
		{
			name: "a bet that won 25 on 10: 15 go back",
			settle: func(f *fixture, s *app.Settler, bet uuid.UUID) {
				if err := s.Apply(f.ctx, f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
					f.t.Fatal(err)
				}
			},
			operation: "void", moved: "-15",
		},
		{
			name: "a bet that lost: the stake comes back",
			settle: func(f *fixture, s *app.Settler, bet uuid.UUID) {
				if err := s.Apply(f.ctx, f.settledEvent(bet, f.player, 1, commonv1.Outcome_OUTCOME_LOSE, "0")); err != nil {
					f.t.Fatal(err)
				}
			},
			operation: "void", moved: "10",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			settler := f.newSettler()
			bet := f.placeAt(f.player, "10", "2.5")
			tt.settle(f, settler, bet)
			cashBefore, _, _ := f.balances(f.player)
			stateBefore := f.betState(bet)

			// A member of the brand's staff: no player in the request.
			response, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: bet.String()})
			if err != nil {
				t.Fatal(err)
			}
			cash := f.checkVoided(t, bet, response.GetBet(), tt, cashBefore, stateBefore)
			f.checkVoidAgain(t, settler, bet, response.GetBet(), cash)
		})
	}
}

// checkVoided checks what the void answered and left: the bet, its last
// operation, the money and the events. It returns the cash after it.
func (f *fixture) checkVoided(t *testing.T, bet uuid.UUID, got *betv1.Bet, tt voidCase, cashBefore string, stateBefore betState) string {
	t.Helper()
	if got.GetStatus() != betv1.BetStatus_BET_STATUS_VOIDED || got.GetVoidedAt() == nil || got.GetBetId() != bet.String() {
		t.Errorf("VoidBet answered %v, want the bet voided", got)
	}
	ops := f.operationsOf(bet)
	if last := ops[len(ops)-1]; last != tt.operation+" "+tt.moved {
		t.Errorf("the last operation of the bet is %q, want %q (all: %v)", last, tt.operation+" "+tt.moved, ops)
	}
	cash, hold, _ := f.balances(f.player)
	if want := mustAmount(cashBefore).Add(mustAmount(tt.moved)).String(); cash != want || hold != "0" {
		t.Errorf("cash %s, hold %s; want %s, 0", cash, hold, want)
	}
	if got := f.betState(bet); got.status != "voided" || got.version != stateBefore.version+1 {
		t.Errorf("the bet is %+v, want voided at version %d", got, stateBefore.version+1)
	}
	voided := outboxOf[*betv1.BetVoided](f, f.player)
	if len(voided) != 1 || voided[0].GetPayout() != "10" || voided[0].GetEnvelope().GetEntityVersion() != stateBefore.version+1 || voided[0].GetResultVersion() != stateBefore.resultVersion {
		t.Errorf("BetVoided: %v, want one, payout 10, version %d, result version %d", voided, stateBefore.version+1, stateBefore.resultVersion)
	}
	changed := outboxOf[*walletv1.BalanceChanged](f, f.player)
	if last := changed[len(changed)-1]; last.GetReason() != walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_VOIDED || last.GetAvailable() != cash {
		t.Errorf("the last BalanceChanged is %v, want one of the void with available %s", last, cash)
	}
	return cash
}

// checkVoidAgain voids the bet again and settles it late: the repeat
// answers the same and moves nothing, and so does the late settlement.
func (f *fixture) checkVoidAgain(t *testing.T, settler *app.Settler, bet uuid.UUID, voided *betv1.Bet, cash string) {
	t.Helper()
	written := f.written()
	again, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), BetId: bet.String()})
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(again.GetBet(), voided) {
		t.Errorf("the repeat answered %v, want %v", again.GetBet(), voided)
	}
	if err := settler.Apply(f.ctx, f.settledEvent(bet, f.player, 5, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
		t.Fatal(err)
	}
	if after := f.written(); after != written {
		t.Errorf("the repeat and the late settlement wrote %+v, want %+v", after, written)
	}
	if got := testutil.ToFloat64(settler.Skipped(app.SkippedVoided)); got != 1 {
		t.Errorf("settlement_skipped_total{reason=\"voided\"} = %v, want 1", got)
	}
	if c, _, _ := f.balances(f.player); c != cash {
		t.Errorf("cash %s after the repeat and the late settlement, want %s", c, cash)
	}
}

// A void is refused, and changes nothing, for a bet the request's brand or
// player does not have, and for a request that cannot be read.
func TestVoidBet_notFound(t *testing.T) {
	f := newFixture(t)
	bet := f.placeAt(f.player, "10", "2.5")
	before := f.written()
	for _, tt := range []struct {
		name string
		req  *walletv1.VoidBetRequest
		code codes.Code
	}{
		{name: "no such bet", req: &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: uuid.Must(uuid.NewV7()).String()}, code: codes.NotFound},
		{name: "another brand", req: &walletv1.VoidBetRequest{BrandId: uuid.Must(uuid.NewV7()).String(), BetId: bet.String()}, code: codes.NotFound},
		{name: "another player", req: &walletv1.VoidBetRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), BetId: bet.String()}, code: codes.NotFound},
		{name: "a bet id that is no UUID", req: &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: "bet"}, code: codes.InvalidArgument},
		{name: "no brand", req: &walletv1.VoidBetRequest{BetId: bet.String()}, code: codes.InvalidArgument},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.client.VoidBet(f.ctx, tt.req)
			if status.Code(err) != tt.code {
				t.Errorf("VoidBet = %v, want %s", err, tt.code)
			}
		})
	}
	if after := f.written(); after != before {
		t.Errorf("the refused voids wrote %+v, want %+v", after, before)
	}
}

// A settlement's latch and the result it carries are one: the table lets
// in neither a settled bet without its result nor a result without the
// latch.
func TestSettle_resultWithLatch(t *testing.T) {
	f := newFixture(t)
	bet := f.placeAt(f.player, "10", "2.5")
	for _, tt := range []struct{ name, statement string }{
		{name: "a latch without a result", statement: `UPDATE bet.bets SET settled_at = now(), status = 'settled' WHERE id = $1`},
		{name: "a result without the latch", statement: `UPDATE bet.bets SET outcome = 'win', result_version = 1, payout = 25 WHERE id = $1`},
		{name: "version 0 of a result", statement: `UPDATE bet.bets SET settled_at = now(), status = 'settled', outcome = 'win', result_version = 0, payout = 25 WHERE id = $1`},
		{name: "a negative payout", statement: `UPDATE bet.bets SET settled_at = now(), status = 'settled', outcome = 'win', result_version = 1, payout = -1 WHERE id = $1`},
		{name: "an empty outcome", statement: `UPDATE bet.bets SET settled_at = now(), status = 'settled', outcome = '', result_version = 1, payout = 1 WHERE id = $1`},
		{name: "version 0 of the bet", statement: `UPDATE bet.bets SET version = 0 WHERE id = $1`},
		{name: "settled by hand before it was accepted", statement: `UPDATE bet.bets SET manual_settlement_at = accepted_at - interval '1 second' WHERE id = $1`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.pool.Exec(f.ctx, tt.statement, bet)
			if err == nil {
				t.Error("the table let the row in")
			}
		})
	}
}

// The payout and the ledger agree on a settlement's money: a win's payout
// below the stake is still a win to the ledger, and a payout of zero is a
// loss.
func TestSettle_operationByPayout(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	for _, tt := range []struct {
		name      string
		outcome   commonv1.Outcome
		payout    string
		operation string
	}{
		{name: "a loss pays nothing", outcome: commonv1.Outcome_OUTCOME_LOSE, payout: "0", operation: "loss 0"},
		{name: "a void result pays the stake", outcome: commonv1.Outcome_OUTCOME_VOID, payout: "10", operation: "win 10"},
		{name: "a win pays stake times odds", outcome: commonv1.Outcome_OUTCOME_WIN, payout: "25", operation: "win 25"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bet := f.placeAt(f.player, "10", "2.5")
			if err := settler.Apply(f.ctx, f.settledEvent(bet, f.player, 1, tt.outcome, tt.payout)); err != nil {
				t.Fatal(err)
			}
			ops := f.operationsOf(bet)
			if len(ops) != 2 || ops[1] != tt.operation {
				t.Errorf("the operations of the bet are %v, want the hold and %q", ops, tt.operation)
			}
		})
	}
}
