package settlement

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	win  = commonv1.Outcome_OUTCOME_WIN
	lose = commonv1.Outcome_OUTCOME_LOSE
	void = commonv1.Outcome_OUTCOME_VOID
)

// AC-01. A result settles every accepted bet of its market, a page at a
// time: two and a half pages on the winner, one bet on the loser and one on
// the void selection; a bet that was voided before the result is not
// settled. Each other bet gets one BetSettled with its payout: the stake
// times the odds for a win, nothing for a loss, the stake for a void.
//
// The bets on the loser and the void selection are accepted first. Their
// ids are older than every bet on the winner and their selections come
// after the winner's, so a job whose cursor compared the bet without its
// selection would leave them out after its first page.
func TestResultSettlesEveryAcceptedBet(t *testing.T) {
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
	err := f.bets.Voided(f.ctx, &betv1.BetVoided{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 2, BrandId: f.brand.String(), OccurredAt: timestamppb.Now()},
		BetId:    voided.GetBetId(),
		PlayerId: voided.GetPlayerId(),
	})
	if err != nil {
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
	for bet, settled := range want {
		if fmt.Sprint(got[bet]) != fmt.Sprint(settled) {
			t.Errorf("the bet %s: %v, want %v", bet, got[bet], settled)
		}
	}
	if _, ok := got[voided.GetBetId()]; ok {
		t.Errorf("the voided bet was settled: %v", got[voided.GetBetId()])
	}
	// Every event is keyed by the player and carries the version of the
	// result as its version.
	for _, event := range f.settledEvents() {
		if event.GetEnvelope().GetEntityVersion() != 1 || event.GetEnvelope().GetBrandId() != f.brand.String() {
			t.Errorf("BetSettled of %s has version %d and brand %s, want 1 and %s", event.GetBetId(), event.GetEnvelope().GetEntityVersion(), event.GetEnvelope().GetBrandId(), f.brand)
		}
	}
	if done := f.count(`SELECT count(*) FROM settlement.results WHERE done_at IS NOT NULL`); done != 1 {
		t.Errorf("%d finished jobs, want 1", done)
	}
}

// AC-01. A job cut off after its first page is carried on by the next
// delivery of its result, from the page after the last one that committed:
// no bet is settled twice and none is left out.
func TestJobCutOffCarriesOnWithoutDuplicates(t *testing.T) {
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

	f.results.afterPage = nil
	if err := f.results.Apply(f.ctx, event); err != nil {
		t.Fatalf("the delivery again: %v", err)
	}
	got := f.settledByBet()
	if len(got) != len(placed) {
		t.Errorf("%d bets settled, want %d", len(got), len(placed))
	}
	for _, bet := range placed {
		if len(got[bet.GetBetId()]) != 1 {
			t.Errorf("the bet %s was settled %d times, want once", bet.GetBetId(), len(got[bet.GetBetId()]))
		}
	}
}

// AC-02 and AC-03 on the side of settlement-service. A later version
// settles every bet of the market again with its own payout; an older one
// changes nothing; the same version again, by a repeat of its event or by
// another event, changes nothing; the same version with other outcomes can
// never be applied.
func TestVersionsOfAResult(t *testing.T) {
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
		if step.wantErr != isInvalid(err) || (!step.wantErr && err != nil) {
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

// AC-01. A page that fails in the middle is rolled back whole, its cursor
// with it: the cursor of the job stays after the last page that committed,
// and the next delivery settles every bet of the failed page once. The page
// is failed by cancelling its query while it waits for the settlement of one
// of its bets, which another transaction holds, as pg_stat_activity shows.
func TestPageThatFailsKeepsItsCursor(t *testing.T) {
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
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		var cancelled bool
		err := f.pool.QueryRow(f.ctx, `
			SELECT coalesce(bool_or(pg_cancel_backend(pid)), false) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))`, holderPID).Scan(&cancelled)
		if err != nil {
			t.Fatal(err)
		}
		if cancelled {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("the result was applied while a settlement of one of its bets was held: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the second page does not wait for the settlement the other transaction holds")
		}
	}
	if err := <-done; err == nil || isInvalid(err) {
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
		t.Errorf("the cursor of the job stands after %v, want after %s, the last bet of the first page", after, ids[pageSize-1])
	}

	if err := f.results.Apply(f.ctx, event); err != nil {
		t.Fatalf("the delivery again: %v", err)
	}
	got := f.settledByBet()
	for _, id := range ids {
		if fmt.Sprint(got[id.String()]) != fmt.Sprint([]string{formatSettled(1, win, "25")}) {
			t.Errorf("the bet %s: %v, want one settlement by version 1", id, got[id.String()])
		}
	}
}

// AC-03 on the side of settlement-service. A version older than the one
// kept settles nothing, also when it comes for the first time: the rows of
// the selections keep the newer version, and a bet that comes after it is
// settled by the newer one. wallet-service would skip an older version
// anyway (DEC-100089); here it is not even written.
func TestOlderVersionAfterANewerSettlesNothing(t *testing.T) {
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

	got := f.settledByBet()
	for bet, want := range map[string][]string{
		first.GetBetId():  {formatSettled(2, lose, "0")},
		second.GetBetId(): {formatSettled(2, win, "15")},
		late.GetBetId():   {formatSettled(2, lose, "0")},
	} {
		if fmt.Sprint(got[bet]) != fmt.Sprint(want) {
			t.Errorf("the bet %s: %v, want %v", bet, got[bet], want)
		}
	}
}

// A bet whose BetAccepted comes after the result of its market is settled
// when it comes, by the latest version (PR-100275, item 2).
func TestLateBetIsSettledOnArrival(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	if err := f.results.Apply(f.ctx, m.result(1, win, lose)); err != nil {
		t.Fatal(err)
	}
	if err := f.results.Apply(f.ctx, m.result(2, lose, win)); err != nil {
		t.Fatal(err)
	}
	late := f.accept(m.selections[1], "10", "2.5")
	again := f.bets.Accepted(f.ctx, late)
	if again != nil {
		t.Fatal(again)
	}
	got := f.settledByBet()
	if fmt.Sprint(got[late.GetBetId()]) != fmt.Sprint([]string{formatSettled(2, win, "25")}) {
		t.Errorf("the late bet: %v, want one settlement by version 2", got[late.GetBetId()])
	}
}

// PR-100275, item 2: a bet and the result of its market at the same moment.
// The row of the selection is there already, made by an earlier bet, so the
// insert of the new bet does not lock it. The bet has read the row without a
// result and holds it; the result waits for the bet on that row, as
// pg_stat_activity shows, and its job then finds the bet. Without the lock
// the job would miss a bet that had not committed, and the bet, which read
// no result, would never be settled.
func TestResultWaitsForABetThatReadItsSelection(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	earlier := f.accept(m.selections[0], "10", "2.5")
	bet := f.acceptedEvent(m.selections[0], "10", "2.5")

	holding, held := make(chan struct{}), make(chan struct{})
	// A failure below ends the test with the bet still held: it is let go
	// whichever way the test ends.
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	f.bets.afterRead = func(ctx context.Context) error {
		close(holding)
		select {
		case <-held:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	betDone := make(chan error, 1)
	go func() { betDone <- f.bets.Accepted(f.ctx, bet) }()
	select {
	case <-holding:
	case <-time.After(30 * time.Second):
		t.Fatal("the bet did not read its selection")
	}

	resultDone := make(chan error, 1)
	go func() { resultDone <- f.results.Apply(f.ctx, m.result(1, win, lose)) }()

	// The wait shows in pg_stat_activity of the database of the test.
	waited := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if f.count(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) > 0 {
			waited = true
			break
		}
		select {
		case err := <-resultDone:
			t.Fatalf("the result was applied while the bet held its selection: %v", err)
		default:
		}
	}
	if !waited {
		t.Error("the result did not wait for the bet on the row of the selection")
	}

	release()
	if err := <-betDone; err != nil {
		t.Fatal(err)
	}
	if err := <-resultDone; err != nil {
		t.Fatal(err)
	}
	got := f.settledByBet()
	for _, b := range []*betv1.BetAccepted{earlier, bet} {
		if fmt.Sprint(got[b.GetBetId()]) != fmt.Sprint([]string{formatSettled(1, win, "25")}) {
			t.Errorf("the bet %s: %v, want one settlement by version 1", b.GetBetId(), got[b.GetBetId()])
		}
	}
}

// AC-04 on the side of settlement-service: a message that can never be
// processed is invalid, which the consumer sends to the dead-letter topic,
// and it leaves nothing behind.
func TestMessagesThatCannotBeProcessed(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	tests := []struct {
		name  string
		apply func() error
	}{
		{name: "a result without selections", apply: func() error { return f.results.Apply(f.ctx, m.result(1)) }},
		{name: "a result of version 0", apply: func() error { return f.results.Apply(f.ctx, m.result(0, win, lose)) }},
		{name: "a result without an outcome", apply: func() error {
			return f.results.Apply(f.ctx, m.result(1, win, commonv1.Outcome_OUTCOME_UNSPECIFIED))
		}},
		{name: "a result of a market that is no UUID", apply: func() error {
			event := m.result(1, win, lose)
			event.MarketId = "market"
			return f.results.Apply(f.ctx, event)
		}},
		{name: "a result that names a selection twice", apply: func() error {
			event := m.result(1, win, lose)
			event.Results[1].SelectionId = event.Results[0].GetSelectionId()
			return f.results.Apply(f.ctx, event)
		}},
		{name: "a bet of two selections", apply: func() error {
			event := f.acceptedEvent(m.selections[0], "10", "2.5")
			event.Selections = append(event.Selections, event.Selections[0])
			return f.bets.Accepted(f.ctx, event)
		}},
		{name: "a bet at odds of 1", apply: func() error { return f.bets.Accepted(f.ctx, f.acceptedEvent(m.selections[0], "10", "1")) }},
		{name: "a bet without a stake", apply: func() error { return f.bets.Accepted(f.ctx, f.acceptedEvent(m.selections[0], "", "2.5")) }},
		{name: "a bet in a currency the table cannot hold", apply: func() error {
			event := f.acceptedEvent(m.selections[0], "10", "2.5")
			event.Currency = "USDOLLARS"
			return f.bets.Accepted(f.ctx, event)
		}},
		{name: "a void without a time", apply: func() error {
			return f.bets.Voided(f.ctx, &betv1.BetVoided{Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String()}, BetId: uuid.Must(uuid.NewV7()).String()})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.apply(); !isInvalid(err) {
				t.Errorf("got %v, want an invalid message", err)
			}
		})
	}
	for _, table := range []string{"inbox", "settlement.results", "settlement.selections", "settlement.bets", "outbox_events"} {
		if n := f.count(`SELECT count(*) FROM ` + table); n != 0 {
			t.Errorf("%d rows in %s, want none", n, table)
		}
	}
}

// The payout of a bet under each outcome (DEC-100136); a win whose payout
// has more than 18 digits before the point can never be settled.
func TestPayout(t *testing.T) {
	for _, tt := range []struct {
		outcome     outcome
		stake, odds string
		want        string
		tooLarge    bool
	}{
		{outcome: outcomeWin, stake: "10", odds: "2.5", want: "25"},
		{outcome: outcomeWin, stake: "0.333333333333333333", odds: "3", want: "0.999999999999999999"},
		{outcome: outcomeWin, stake: "1.000000000000000001", odds: "1.5", want: "1.500000000000000001"},
		{outcome: outcomeLose, stake: "10", odds: "2.5", want: "0"},
		{outcome: outcomeVoid, stake: "12.34", odds: "2.5", want: "12.34"},
		{outcome: outcomeWin, stake: "999999999999999999", odds: "2", tooLarge: true},
	} {
		stake, err := money.Parse(tt.stake)
		if err != nil {
			t.Fatal(err)
		}
		odds, err := money.Parse(tt.odds)
		if err != nil {
			t.Fatal(err)
		}
		got, err := payoutOf(tt.outcome, stake, odds)
		switch {
		case tt.tooLarge && !errors.Is(err, errPayoutTooLarge):
			t.Errorf("%s %s × %s: %v, want errPayoutTooLarge", tt.outcome, tt.stake, tt.odds, err)
		case !tt.tooLarge && (err != nil || got.String() != tt.want):
			t.Errorf("%s %s × %s = %s, %v; want %s", tt.outcome, tt.stake, tt.odds, got, err, tt.want)
		}
	}
}

// Reviewer #4: one bet whose payout no column holds does not hold up its
// market. The job settles the other bets, finishes and leaves that one out
// with settlement_bets_left_out_total{reason="overflow"}; a late bet of the same
// kind is left out the same way, and its BetAccepted is processed, not a
// dead letter. The bet keeps its hold in wallet-service until an operator
// voids it.
func TestBetWhosePayoutOverflowsIsLeftOut(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	var normal []*betv1.BetAccepted
	for range pageSize + 1 {
		normal = append(normal, f.accept(m.selections[0], "10", "2.5"))
	}
	huge := f.accept(m.selections[0], "999999999999999999", "2")
	loser := f.accept(m.selections[1], "999999999999999999", "2")

	if err := f.results.Apply(f.ctx, m.result(1, win, lose)); err != nil {
		t.Fatalf("the result with a bet whose payout overflows: %v, want it applied", err)
	}
	got := f.settledByBet()
	for _, b := range normal {
		if fmt.Sprint(got[b.GetBetId()]) != fmt.Sprint([]string{formatSettled(1, win, "25")}) {
			t.Errorf("the bet %s: %v, want one settlement by version 1", b.GetBetId(), got[b.GetBetId()])
		}
	}
	// A loss pays nothing, whatever the stake: only the win overflows.
	if fmt.Sprint(got[loser.GetBetId()]) != fmt.Sprint([]string{formatSettled(1, lose, "0")}) {
		t.Errorf("the losing bet with the large stake: %v, want it settled with 0", got[loser.GetBetId()])
	}
	if _, settled := got[huge.GetBetId()]; settled {
		t.Errorf("the bet whose payout overflows was settled: %v", got[huge.GetBetId()])
	}
	if done := f.count(`SELECT count(*) FROM settlement.results WHERE market_id = $1 AND done_at IS NOT NULL`, m.id); done != 1 {
		t.Errorf("the job of the result is not done: %d finished jobs, want 1", done)
	}
	if n := testutil.ToFloat64(f.results.leftOut.WithLabelValues(leftOutOverflow)); n != 1 {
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
	if n := testutil.ToFloat64(f.results.leftOut.WithLabelValues(leftOutOverflow)); n != 2 {
		t.Errorf(`settlement_bets_left_out_total{reason="overflow"} = %v after the late bet, want 2`, n)
	}
}

// Reviewer #6, the other way round from
// TestResultWaitsForABetThatReadItsSelection: the result has written the row
// of the selection and not committed yet when a bet comes. The bet waits on
// that row, as pg_stat_activity shows, and reads the result FOR SHARE once
// the result has committed. PostgreSQL makes it wait one statement before
// the FOR SHARE: the insert of the row ON CONFLICT DO NOTHING checks the
// unique key against the row the result is updating, and waits for it. The
// job of the result has run and ended without the bet, which had not
// committed; the bet settles itself on arrival, once. FOR SHARE itself is
// covered by TestResultWaitsForABetThatReadItsSelection: in this order the
// unique check of the insert is what holds the bet.
func TestBetWaitsForAResultThatWroteItsSelection(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	// The row of the selection is there already, so the result updates it
	// and the bet inserts nothing: the lock is the one of the row.
	earlier := f.accept(m.selections[0], "10", "2.5")
	bet := f.acceptedEvent(m.selections[0], "10", "2.5")

	keepHeld, keepFree := make(chan struct{}), make(chan struct{})
	betRead, betFree := make(chan struct{}), make(chan struct{})
	// A failure below ends the test with a transaction held: both are let
	// go whichever way the test ends.
	releaseKeep := sync.OnceFunc(func() { close(keepFree) })
	releaseBet := sync.OnceFunc(func() { close(betFree) })
	defer releaseKeep()
	defer releaseBet()
	hold := func(held, free chan struct{}) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			close(held)
			select {
			case <-free:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	f.results.afterKeep = hold(keepHeld, keepFree)
	f.bets.afterRead = hold(betRead, betFree)

	resultDone := make(chan error, 1)
	go func() { resultDone <- f.results.Apply(f.ctx, m.result(1, win, lose)) }()
	select {
	case <-keepHeld:
	case <-time.After(30 * time.Second):
		t.Fatal("the result did not write its selections")
	}
	betDone := make(chan error, 1)
	go func() { betDone <- f.bets.Accepted(f.ctx, bet) }()

	var waiting string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		err := f.pool.QueryRow(f.ctx, `
			SELECT coalesce(min(query), '') FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting != "" {
			break
		}
	}
	if !strings.Contains(waiting, "settlement.selections") {
		t.Fatalf("the bet waits on %q, want it to wait on the row of its selection", waiting)
	}
	select {
	case <-betRead:
		t.Fatal("the bet read its selection while the result held the row")
	default:
	}

	releaseKeep()
	if err := <-resultDone; err != nil {
		t.Fatal(err)
	}
	if _, settled := f.settledByBet()[bet.GetBetId()]; settled {
		t.Fatal("the job settled a bet that had not committed")
	}
	select {
	case <-betRead:
	case <-time.After(30 * time.Second):
		t.Fatal("the bet did not read its selection once the result committed")
	}
	releaseBet()
	if err := <-betDone; err != nil {
		t.Fatal(err)
	}
	got := f.settledByBet()
	for _, b := range []*betv1.BetAccepted{earlier, bet} {
		if fmt.Sprint(got[b.GetBetId()]) != fmt.Sprint([]string{formatSettled(1, win, "25")}) {
			t.Errorf("the bet %s: %v, want one settlement by version 1", b.GetBetId(), got[b.GetBetId()])
		}
	}
}

// PRA-STAB-WATCHDOG, tester #3: a page of a job that does not return when
// its time is up, here held by a hook that does not look at its context, is
// a stall of the loop settlement-batch. A page cut off on time is none: the
// watchdog fires its grace after the page's own time. The times are seconds,
// a page of 2 s and a grace of 1 s, so that a loaded runner does not turn a
// page on time into a stall.
func TestAHangingPageIsAStallOfItsLoop(t *testing.T) {
	f := newFixture(t)
	watchdog, err := obs.NewWatchdog(slog.New(slog.NewTextHandler(io.Discard, nil)), obs.WatchdogConfig{Grace: time.Second, DumpDir: t.TempDir()})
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
	for deadline := time.Now().Add(10 * time.Second); testutil.ToFloat64(stalls) < 1; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal(`watchdog_stalls_total{loop="settlement-batch"} did not count the hanging page within 10 s`)
		}
	}
	release()
	// The page outlived its context, and its transaction cannot commit.
	if err := <-done; err == nil {
		t.Error("the hanging page was committed after its time")
	}

	// The same job on time, with the time of the service: no stall more.
	f.results.inPage = nil
	f.results.pageTimeout = 0
	if err := f.results.Apply(f.ctx, m.result(1, win)); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(stalls); got != 1 {
		t.Errorf(`watchdog_stalls_total{loop="settlement-batch"} = %v, want 1: a page on time is no stall`, got)
	}
}

// Tester gap of round 2: a bet left out on a page that fails and is tried
// again is counted once, when the page commits, not once an attempt.
func TestBetLeftOutOnARetriedPageIsCountedOnce(t *testing.T) {
	f := newFixture(t)
	m := newMarket(1)
	normal := f.accept(m.selections[0], "10", "2.5")
	huge := f.accept(m.selections[0], "999999999999999999", "2")
	leftOut := f.results.leftOut.WithLabelValues(leftOutOverflow)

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
		t.Errorf("settlement_bets_left_out_total{reason=\"overflow\"} = %v after a page that failed, want 0", n)
	}
	if err := f.results.Apply(f.ctx, event); err != nil {
		t.Fatalf("the delivery again: %v", err)
	}
	if n := testutil.ToFloat64(leftOut); n != 1 {
		t.Errorf("settlement_bets_left_out_total{reason=\"overflow\"} = %v after the page was tried again, want 1", n)
	}
	got := f.settledByBet()
	if fmt.Sprint(got[normal.GetBetId()]) != fmt.Sprint([]string{formatSettled(1, win, "25")}) {
		t.Errorf("the other bet: %v, want one settlement by version 1", got[normal.GetBetId()])
	}
	if _, settled := got[huge.GetBetId()]; settled {
		t.Error("the bet whose payout overflows was settled")
	}
}

// The series of a reason is on /metrics before its first bet, at zero:
// increase() over a series that appears with its first value sees nothing.
func TestLeftOutSeriesExistsFromTheStart(t *testing.T) {
	if n := testutil.CollectAndCount(newLeftOutCounter(), "settlement_bets_left_out_total"); n != 1 {
		t.Errorf("a new settlement_bets_left_out_total has %d series, want the one of overflow", n)
	}
}
