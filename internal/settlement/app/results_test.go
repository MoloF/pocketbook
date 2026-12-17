package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// A result settles every accepted bet of its market, a page at a time: two
// and a half pages on the winner, one bet on the loser and one on the void
// selection; a bet voided before the result is not settled. Each other bet
// gets one BetSettled with its payout: the stake times the odds for a win,
// nothing for a loss, the stake for a void.
//
// The bets on the loser and the void selection are accepted first. Their
// ids are older than every bet on the winner and their selections come
// after the winner's, so a job whose cursor compared the bet without its
// selection would leave them out after its first page.
func TestApply_settlesEveryBet(t *testing.T) {
	f := newFixture(t)
	m := newMarket(3)
	loser := f.accept(m.selections[1], "10", "1.85")
	voidOne := f.accept(m.selections[2], "12.34", "3.1")
	var winners []*betv1.BetAccepted
	for range pageSize*2 + pageSize/2 {
		winners = append(winners, f.accept(m.selections[0], "10", "2.5"))
	}
	voided := f.accept(m.selections[0], "10", "2.5")
	// The ids are UUID v7 and grow in the order they are made; without
	// that the bets above would not lie where the cursor can miss them.
	for _, bet := range []*betv1.BetAccepted{loser, voidOne} {
		if bet.GetSelections()[0].GetSelectionId() <= m.selections[0].String() || bet.GetBetId() >= winners[0].GetBetId() {
			t.Fatalf("the bet %s does not come after the winner by its selection and before it by its id", bet.GetBetId())
		}
	}
	if err := f.bets.Voided(f.ctx, f.voided(voided)); err != nil {
		t.Fatal(err)
	}

	if err := f.results.Apply(f.ctx, m.result(1, win, lose, void)); err != nil {
		t.Fatal(err)
	}

	want := map[string][]string{
		loser.GetBetId():   {formatSettled(1, lose, "0")},
		voidOne.GetBetId(): {formatSettled(1, void, "12.34")},
	}
	for _, bet := range winners {
		want[bet.GetBetId()] = []string{formatSettled(1, win, "25")}
	}
	got := f.settledByBet()
	if len(got) != len(want) {
		t.Errorf("%d bets settled, want %d", len(got), len(want))
	}
	f.wantSettled(want)
	f.wantCounted(len(want), "after the job")
	if _, ok := got[voided.GetBetId()]; ok {
		t.Errorf("the voided bet was settled: %v", got[voided.GetBetId()])
	}
	// Every event is keyed by the player and carries the result's version
	// as its own.
	for _, event := range f.settledEvents() {
		if event.GetEnvelope().GetEntityVersion() != 1 || event.GetEnvelope().GetBrandId() != f.brand.String() {
			t.Errorf("BetSettled of %s has version %d and brand %s, want 1 and %s",
				event.GetBetId(), event.GetEnvelope().GetEntityVersion(), event.GetEnvelope().GetBrandId(), f.brand)
		}
	}
	if done := f.count(`SELECT count(*) FROM settlement.results WHERE done_at IS NOT NULL`); done != 1 {
		t.Errorf("%d finished jobs, want 1", done)
	}
}

// A job cut off after its first page is carried on by the next delivery of
// its result, from the page after the last one that committed: no bet is
// settled twice and none is left out.
func TestRunJob_carriesOnAfterCut(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	var placed []*betv1.BetAccepted
	for range pageSize*2 + 1 {
		placed = append(placed, f.accept(m.selections[0], "10", "2.5"))
	}
	event := m.result(1, win, lose)

	cut := errors.New("cut after the first page")
	f.results.afterPage = func(context.Context) error { return cut }
	if err := f.results.Apply(f.ctx, event); !errors.Is(err, cut) {
		t.Fatalf("the first delivery: %v, want it cut", err)
	}
	if got := len(f.settledEvents()); got != pageSize {
		t.Fatalf("%d bets settled by the first page, want %d", got, pageSize)
	}
	f.wantCounted(pageSize, "after the first page")

	f.results.afterPage = nil
	if err := f.results.Apply(f.ctx, event); err != nil {
		t.Fatalf("the delivery again: %v", err)
	}
	got := f.settledByBet()
	if len(got) != len(placed) {
		t.Errorf("%d bets settled, want %d", len(got), len(placed))
	}
	f.wantCounted(len(placed), "after the job carried on")
	for _, bet := range placed {
		if len(got[bet.GetBetId()]) != 1 {
			t.Errorf("the bet %s was settled %d times, want once", bet.GetBetId(), len(got[bet.GetBetId()]))
		}
	}
}

// A later version settles every bet of the market again with its own
// payout; an older one changes nothing; the same version again, by a repeat
// of its event or by another event, changes nothing; the same version with
// other outcomes can never be applied.
func TestApply_versions(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	first := f.accept(m.selections[0], "10", "2.5")
	second := f.accept(m.selections[1], "10", "1.5")

	v1 := m.result(1, win, lose)
	steps := []struct {
		name    string
		apply   func() error
		wantErr bool
		want    map[string][]string
	}{
		{
			name:  "version 1",
			apply: func() error { return f.results.Apply(f.ctx, v1) },
			want: map[string][]string{
				first.GetBetId():  {formatSettled(1, win, "25")},
				second.GetBetId(): {formatSettled(1, lose, "0")},
			},
		},
		{name: "a repeat of version 1", apply: func() error { return f.results.Apply(f.ctx, v1) }},
		{name: "version 1 in another event", apply: func() error { return f.results.Apply(f.ctx, m.result(1, win, lose)) }},
		{name: "version 1 with other outcomes", apply: func() error { return f.results.Apply(f.ctx, m.result(1, lose, win)) }, wantErr: true},
		{
			name:  "version 2 with the other winner",
			apply: func() error { return f.results.Apply(f.ctx, m.result(2, lose, win)) },
			want: map[string][]string{
				first.GetBetId():  {formatSettled(1, win, "25"), formatSettled(2, lose, "0")},
				second.GetBetId(): {formatSettled(1, lose, "0"), formatSettled(2, win, "15")},
			},
		},
		{name: "version 1 after version 2", apply: func() error { return f.results.Apply(f.ctx, m.result(1, void, void)) }},
	}
	var want map[string][]string
	for _, step := range steps {
		err := step.apply()
		if step.wantErr != errors.Is(err, settle.ErrInvalid) || (!step.wantErr && err != nil) {
			t.Fatalf("%s: %v, want an invalid result: %v", step.name, err, step.wantErr)
		}
		if step.want != nil {
			want = step.want
		}
		got := f.settledByBet()
		for bet, settled := range want {
			if fmt.Sprint(got[bet]) != fmt.Sprint(settled) {
				t.Errorf("%s: the bet %s: %v, want %v", step.name, bet, got[bet], settled)
			}
		}
	}
}

// A page that fails in the middle is rolled back whole, its cursor with it:
// the job's cursor stays after the last page that committed, and the next
// delivery settles every bet of the failed page once. The page is failed by
// cancelling its query while it waits for the settlement of one of its
// bets, which another transaction holds, as pg_stat_activity shows.
func TestPage_failureKeepsCursor(t *testing.T) {
	f := newFixture(t)
	m := newMarket(1)
	var ids []uuid.UUID
	for range pageSize * 2 {
		ids = append(ids, uuid.MustParse(f.accept(m.selections[0], "10", "2.5").GetBetId()))
	}
	// The order a job pages through the bets of one selection.
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })

	holder, err := f.pool.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(f.ctx) }()
	var holderPID int
	if err := holder.QueryRow(f.ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
		t.Fatal(err)
	}
	// The second bet of the second page: the page settles the first one
	// and then waits.
	if _, err := holder.Exec(f.ctx, `
		INSERT INTO settlement.settlements (bet_id, result_version, outcome, payout)
		VALUES ($1, 1, 'win', 25)`, ids[pageSize+1]); err != nil {
		t.Fatal(err)
	}

	event := m.result(1, win)
	done := make(chan error, 1)
	go func() { done <- f.results.Apply(f.ctx, event) }()
	standtest.Eventually(t, 10*time.Second, "the second page to wait for the settlement the other transaction holds", func() bool {
		select {
		case err := <-done:
			t.Fatalf("the result was applied while a settlement of one of its bets was held: %v", err)
		default:
		}
		var cancelled bool
		err := f.pool.QueryRow(f.ctx, `
			SELECT coalesce(bool_or(pg_cancel_backend(pid)), false) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))`, holderPID).Scan(&cancelled)
		if err != nil {
			t.Fatal(err)
		}
		return cancelled
	})
	if err := <-done; err == nil || errors.Is(err, settle.ErrInvalid) {
		t.Fatalf("the delivery whose page was cancelled: %v, want an error that is not invalid", err)
	}
	if err := holder.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}

	if got := len(f.settledEvents()); got != pageSize {
		t.Errorf("%d BetSettled after the failed page, want the %d of the first page", got, pageSize)
	}
	var after uuid.NullUUID
	if err := f.pool.QueryRow(f.ctx, `SELECT after_bet_id FROM settlement.results WHERE market_id = $1 AND version = 1`, m.id).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if !after.Valid || after.UUID != ids[pageSize-1] {
		t.Errorf("the job's cursor stands after %v, want after %s, the last bet of the first page", after, ids[pageSize-1])
	}

	if err := f.results.Apply(f.ctx, event); err != nil {
		t.Fatalf("the delivery again: %v", err)
	}
	want := map[string][]string{}
	for _, id := range ids {
		want[id.String()] = []string{formatSettled(1, win, "25")}
	}
	f.wantSettled(want)
}

// A version older than the one kept settles nothing, also when it comes for
// the first time: the selections' rows keep the newer version, and a bet
// that comes after it is settled by the newer one. wallet-service would
// skip an older version anyway; here it is not even written.
func TestApply_olderVersionAfterNewer(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	first := f.accept(m.selections[0], "10", "2.5")
	second := f.accept(m.selections[1], "10", "1.5")
	if err := f.results.Apply(f.ctx, m.result(2, lose, win)); err != nil {
		t.Fatal(err)
	}
	if err := f.results.Apply(f.ctx, m.result(1, win, lose)); err != nil {
		t.Fatal(err)
	}
	late := f.accept(m.selections[0], "10", "2.5")

	f.wantSettled(map[string][]string{
		first.GetBetId():  {formatSettled(2, lose, "0")},
		second.GetBetId(): {formatSettled(2, win, "15")},
		late.GetBetId():   {formatSettled(2, lose, "0")},
	})
}

// A result that can never be processed is invalid, which the consumer
// sends to the dead-letter topic, and it leaves nothing behind.
func TestApply_invalid(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	tests := []struct {
		name  string
		event func() *feedv1.ResultReported
	}{
		{name: "a result without selections", event: func() *feedv1.ResultReported { return m.result(1) }},
		{name: "a result of version 0", event: func() *feedv1.ResultReported { return m.result(0, win, lose) }},
		{name: "a result without an outcome", event: func() *feedv1.ResultReported {
			return m.result(1, win, commonv1.Outcome_OUTCOME_UNSPECIFIED)
		}},
		{name: "a result of a market that is no UUID", event: func() *feedv1.ResultReported {
			event := m.result(1, win, lose)
			event.MarketId = "market"
			return event
		}},
		{name: "a result that names a selection twice", event: func() *feedv1.ResultReported {
			event := m.result(1, win, lose)
			event.Results[1].SelectionId = event.Results[0].GetSelectionId()
			return event
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := f.results.Apply(f.ctx, tt.event()); !errors.Is(err, settle.ErrInvalid) {
				t.Errorf("got %v, want an invalid message", err)
			}
		})
	}
	f.wantNothingWritten()
}

// One bet whose payout no column holds does not hold up its market. The job
// settles the other bets, finishes and leaves that one out with
// settlement_bets_left_out_total{reason="overflow"}; a late bet of the same
// kind is left out the same way, and its BetAccepted is processed, not a
// dead letter. The bet keeps its hold in wallet-service until an operator
// voids it.
func TestApply_payoutOverflow(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	var normal []*betv1.BetAccepted
	for range pageSize + 1 {
		normal = append(normal, f.accept(m.selections[0], "10", "2.5"))
	}
	huge := f.accept(m.selections[0], "999999999999999999", "2")
	loser := f.accept(m.selections[1], "999999999999999999", "2")
	leftOut := f.settler.leftOut.WithLabelValues(leftOutOverflow)

	if err := f.results.Apply(f.ctx, m.result(1, win, lose)); err != nil {
		t.Fatalf("the result with a bet whose payout overflows: %v, want it applied", err)
	}
	want := map[string][]string{
		// A loss pays nothing, whatever the stake: only the win overflows.
		loser.GetBetId(): {formatSettled(1, lose, "0")},
	}
	for _, b := range normal {
		want[b.GetBetId()] = []string{formatSettled(1, win, "25")}
	}
	f.wantSettled(want)
	if _, settled := f.settledByBet()[huge.GetBetId()]; settled {
		t.Errorf("the bet whose payout overflows was settled: %v", f.settledByBet()[huge.GetBetId()])
	}
	if done := f.count(`SELECT count(*) FROM settlement.results WHERE market_id = $1 AND done_at IS NOT NULL`, m.id); done != 1 {
		t.Errorf("the job of the result is not done: %d finished jobs, want 1", done)
	}
	if n := testutil.ToFloat64(leftOut); n != 1 {
		t.Errorf(`settlement_bets_left_out_total{reason="overflow"} = %v after the job, want 1`, n)
	}

	late := f.acceptedEvent(m.selections[0], "999999999999999999", "2")
	if err := f.bets.Accepted(f.ctx, late); err != nil {
		t.Fatalf("a late bet whose payout overflows: %v, want it processed", err)
	}
	if f.count(`SELECT count(*) FROM settlement.bets WHERE bet_id = $1`, late.GetBetId()) != 1 {
		t.Error("the late bet is not kept")
	}
	if _, settled := f.settledByBet()[late.GetBetId()]; settled {
		t.Error("the late bet whose payout overflows was settled")
	}
	if n := testutil.ToFloat64(leftOut); n != 2 {
		t.Errorf(`settlement_bets_left_out_total{reason="overflow"} = %v after the late bet, want 2`, n)
	}
}

// A page that does not return when its time is up, held here by a hook that
// does not look at its context, is a stall of the loop settlement-batch. A
// page cut off on time is none: the watchdog fires its grace after the
// page's own time. The times are seconds, a page of 2 s and a grace of 1 s,
// so that a loaded runner does not turn a page on time into a stall.
func TestPage_hangIsStall(t *testing.T) {
	f := newFixture(t)
	watchdog, err := obs.NewWatchdog(discard, obs.WatchdogConfig{Grace: time.Second, DumpDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	f.results.watchdog = watchdog
	f.results.pageTimeout = 2 * time.Second
	stalls := watchdog.Collectors()[0].(*prometheus.CounterVec).WithLabelValues(watchdogPage)

	m := newMarket(1)
	f.accept(m.selections[0], "10", "2.5")
	hung, free := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(free) })
	defer release()
	f.results.inPage = func(context.Context) error {
		close(hung)
		<-free
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- f.results.Apply(f.ctx, m.result(1, win)) }()
	select {
	case <-hung:
	case err := <-done:
		t.Fatalf("the result was applied without its page reaching the hook: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the page did not reach the hook within 10 s")
	}
	standtest.Eventually(t, 10*time.Second, `watchdog_stalls_total{loop="settlement-batch"} to count the hanging page`, func() bool {
		return testutil.ToFloat64(stalls) >= 1
	})
	release()
	// The page outlived its context, and its transaction cannot commit.
	if err := <-done; err == nil {
		t.Error("the hanging page was committed after its time")
	}

	// The same job on time, with the service's time: no stall more.
	f.results.inPage = nil
	f.results.pageTimeout = 0
	if err := f.results.Apply(f.ctx, m.result(1, win)); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(stalls); got != 1 {
		t.Errorf(`watchdog_stalls_total{loop="settlement-batch"} = %v, want 1: a page on time is no stall`, got)
	}
}

// A bet left out on a page that fails and is tried again is counted once,
// when the page commits, not once an attempt.
func TestPage_leftOutCountedOnce(t *testing.T) {
	f := newFixture(t)
	m := newMarket(1)
	normal := f.accept(m.selections[0], "10", "2.5")
	huge := f.accept(m.selections[0], "999999999999999999", "2")
	leftOut := f.settler.leftOut.WithLabelValues(leftOutOverflow)

	failed := errors.New("the page fails once")
	attempts := 0
	f.results.inPage = func(context.Context) error {
		attempts++
		if attempts == 1 {
			return failed
		}
		return nil
	}
	event := m.result(1, win)
	if err := f.results.Apply(f.ctx, event); !errors.Is(err, failed) {
		t.Fatalf("the first delivery: %v, want the page failed", err)
	}
	if n := testutil.ToFloat64(leftOut); n != 0 {
		t.Errorf(`settlement_bets_left_out_total{reason="overflow"} = %v after a page that failed, want 0`, n)
	}
	f.wantCounted(0, "after a page that failed")
	if err := f.results.Apply(f.ctx, event); err != nil {
		t.Fatalf("the delivery again: %v", err)
	}
	if n := testutil.ToFloat64(leftOut); n != 1 {
		t.Errorf(`settlement_bets_left_out_total{reason="overflow"} = %v after the page was tried again, want 1`, n)
	}
	f.wantCounted(1, "after the page was tried again")
	f.wantSettled(map[string][]string{normal.GetBetId(): {formatSettled(1, win, "25")}})
	if _, settled := f.settledByBet()[huge.GetBetId()]; settled {
		t.Error("the bet whose payout overflows was settled")
	}
}
