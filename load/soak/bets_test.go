package main

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

func acceptedAnswer(betID string) *walletv1.PlaceBetResponse {
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{Bet: &betv1.Bet{BetId: betID}}}}
}

func refusedAnswer(code walletv1.PlaceBetRejectionCode) *walletv1.PlaceBetResponse {
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: &walletv1.PlaceBetRejected{Code: code}}}
}

// A key sent again has to get the answer of its first request: the same
// bet, or the same refusal. ABORTED while the first one runs is what
// MEC-IDEMPOTENCY gives it, and no error.
func TestTallyOfTheBets(t *testing.T) {
	const insufficient = walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS
	aborted := placed{err: status.Error(codes.Aborted, "busy")}
	tests := []struct {
		name           string
		first, again   placed
		raced          bool
		wantViolations int
		wantErrors     int
		wantAborted    int
	}{
		{name: "the same bet twice", first: placed{response: acceptedAnswer("b1")}, again: placed{response: acceptedAnswer("b1")}},
		{name: "the same refusal twice", first: placed{response: refusedAnswer(insufficient)}, again: placed{response: refusedAnswer(insufficient)}},
		{name: "two bets for one key", first: placed{response: acceptedAnswer("b1")}, again: placed{response: acceptedAnswer("b2")}, wantViolations: 1},
		{name: "a bet and a refusal for one key", first: placed{response: acceptedAnswer("b1")}, again: placed{response: refusedAnswer(insufficient)}, wantViolations: 1},
		{name: "another error of the repeat", first: placed{response: acceptedAnswer("b1")}, again: placed{err: status.Error(codes.Internal, "boom")}, wantErrors: 1},
		// Two calls at once: either may be the one that waits.
		{name: "ABORTED to the repeat sent at once", first: placed{response: acceptedAnswer("b1")}, again: aborted, raced: true, wantAborted: 1},
		{name: "ABORTED to the first sent at once", first: aborted, again: placed{response: acceptedAnswer("b1")}, raced: true, wantAborted: 1},
		// After the answer of the first call there is nothing to wait for.
		{name: "ABORTED to a repeat after the answer", first: placed{response: acceptedAnswer("b1")}, again: aborted, wantErrors: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tally := newBetTally()
			req := &walletv1.PlaceBetRequest{IdempotencyKey: "k"}
			now := time.Now()
			first, again := firstCall, repeatCall
			if tt.raced {
				first, again = racedFirstCall, racedRepeatCall
			}
			tally.called(req, tt.first.response, tt.first.err, first, time.Millisecond, now)
			tally.called(req, tt.again.response, tt.again.err, again, time.Millisecond, now)
			tally.compare(req, tt.first, tt.again)
			if tally.violated != tt.wantViolations || tally.errors != tt.wantErrors || tally.aborted != tt.wantAborted {
				t.Errorf("violations %d, errors %d, ABORTED %d; want %d, %d, %d (%q, %q)",
					tally.violated, tally.errors, tally.aborted, tt.wantViolations, tt.wantErrors, tt.wantAborted, tally.firstViolation, tally.firstError)
			}
			if tally.bets != 1 || tally.repeats != 1 || len(tally.latencies) != 2 {
				t.Errorf("%d bets, %d repeats, %d latencies; want 1, 1 and 2", tally.bets, tally.repeats, len(tally.latencies))
			}
		})
	}

	t.Run("the bet of a key the first call lost the race for", func(t *testing.T) {
		tally := newBetTally()
		req := &walletv1.PlaceBetRequest{IdempotencyKey: "k"}
		tally.called(req, nil, aborted.err, racedFirstCall, time.Millisecond, time.Now())
		tally.called(req, acceptedAnswer("b1"), nil, racedRepeatCall, time.Millisecond, time.Now())
		if _, found := tally.accepted["b1"]; !found || tally.answers["accepted"] != 1 {
			t.Errorf("accepted %v, answers %v; want the bet of the call that won", tally.accepted, tally.answers)
		}
	})
}

// Every answer of the scenario has to come once, but LINE_STALE, and a bet
// with refuse_higher_odds has to be refused for odds that rose.
func TestEveryAnswerOfTheScenarioHasToCome(t *testing.T) {
	answers := map[string]int{}
	for _, code := range codesOfTheScenario {
		answers[code] = 1
	}
	if failures := (betsOutcome{Answers: answers, RefusedHigher: 1}).failures(); len(failures) != 0 {
		t.Errorf("failures = %q, want none when every answer came", failures)
	}
	if failures := (betsOutcome{Answers: answers}).failures(); len(failures) != 1 || !strings.Contains(failures[0], "refuse_higher_odds") {
		t.Errorf("failures = %q, want the one about the flag that never refused a bet", failures)
	}
	delete(answers, "PLACE_BET_REJECTION_CODE_ODDS_CHANGED")
	failures := betsOutcome{Answers: answers, RefusedHigher: 1}.failures()
	if len(failures) != 1 || !strings.Contains(failures[0], "ODDS_CHANGED") {
		t.Errorf("failures = %q, want the one answer that never came", failures)
	}
}

// A bet with refuse_higher_odds answered ODDS_CHANGED is counted apart; one
// without the flag, or with it and another answer, is not.
func TestRefusedHigherOddsAreCounted(t *testing.T) {
	tally := newBetTally()
	oddsChanged := &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: &walletv1.PlaceBetRejected{
		Code: walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED, CurrentOdds: "2",
	}}}
	tally.called(&walletv1.PlaceBetRequest{IdempotencyKey: "flag", RefuseHigherOdds: true}, oddsChanged, nil, firstCall, time.Millisecond, time.Now())
	tally.called(&walletv1.PlaceBetRequest{IdempotencyKey: "no flag"}, oddsChanged, nil, firstCall, time.Millisecond, time.Now())
	tally.called(&walletv1.PlaceBetRequest{IdempotencyKey: "flag, taken", RefuseHigherOdds: true}, acceptedAnswer("b1"), nil, firstCall, time.Millisecond, time.Now())
	if tally.refusedHigher != 1 {
		t.Errorf("refused for higher odds: %d, want 1", tally.refusedHigher)
	}
}

// A bet asking for odds below the line is a step below, with two places, and
// odds a step would bring to 1 or below are left as they are.
func TestBelowTheLine(t *testing.T) {
	for in, want := range map[string]string{"1.85": "1.80", "2": "1.95", "1.05": "1.05", "1.04": "1.04", "x": "x"} {
		if got := belowTheLine(in); got != want {
			t.Errorf("belowTheLine(%s) = %s, want %s", in, got, want)
		}
	}
}

// eventRecord is an event of the topics as the service writes it.
func eventRecord(t *testing.T, event proto.Message) *kgo.Record {
	t.Helper()
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(event.ProtoReflect().Descriptor().FullName())}}}
}

func betAccepted(eventID, brand, betID string) *betv1.BetAccepted {
	return &betv1.BetAccepted{Envelope: &commonv1.Envelope{EventId: eventID, BrandId: brand}, BetId: betID}
}

func balanceChanged(eventID, brand, txID string, reason walletv1.BalanceChangeReason) *walletv1.BalanceChanged {
	return &walletv1.BalanceChanged{Envelope: &commonv1.Envelope{EventId: eventID, BrandId: brand}, LedgerTxId: txID, Reason: reason}
}

// The events of the run against the bets and the deposits it made: a
// delivery twice is one effect, two event_ids for one bet or one operation
// are two, and an effect that never came is lost.
func TestEventsAreJudgedByTheirEffects(t *testing.T) {
	const (
		brand   = "brand-of-the-run"
		hold    = walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_ACCEPTED
		deposit = walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_DEPOSIT
	)
	answered := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	accepted := map[string]time.Time{"b1": answered, "b2": answered}
	healthy := []proto.Message{
		betAccepted("e1", brand, "b1"), betAccepted("e2", brand, "b2"),
		balanceChanged("e3", brand, "t1", hold), balanceChanged("e4", brand, "t2", hold),
		balanceChanged("e5", brand, "t3", deposit),
	}
	tests := []struct {
		name           string
		more           []proto.Message
		drop           int // how many of healthy to leave out, from the first
		wantLost       int
		wantDuplicates int
	}{
		{name: "every effect once"},
		{name: "a delivery twice", more: []proto.Message{betAccepted("e1", brand, "b1"), balanceChanged("e5", brand, "t3", deposit)}},
		{name: "the events of another run", more: []proto.Message{betAccepted("x", "another brand", "b9")}},
		{name: "a bet accepted twice", more: []proto.Message{betAccepted("e9", brand, "b1")}, wantDuplicates: 1},
		{name: "an operation with two events", more: []proto.Message{balanceChanged("e9", brand, "t1", hold)}, wantDuplicates: 1},
		{name: "a bet the run never got", more: []proto.Message{betAccepted("e9", brand, "b9")}, wantDuplicates: 1},
		{name: "a BetAccepted that never came", drop: 1, wantLost: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := &eventWatch{brand: brand, betAccepted: map[string]arrived{}, balances: map[string]arrived{}, reasons: map[string]walletv1.BalanceChangeReason{}}
			for _, event := range append(healthy[tt.drop:], tt.more...) {
				w.note(eventRecord(t, event), answered.Add(40*time.Millisecond))
			}
			verdict := w.judge(accepted, 1)
			if verdict.lost != tt.wantLost || verdict.duplicates != tt.wantDuplicates {
				t.Errorf("lost %d, duplicates %d; want %d and %d (%s)", verdict.lost, verdict.duplicates, tt.wantLost, tt.wantDuplicates, verdict.firstProblem)
			}
			if want := 2 - tt.wantLost; len(verdict.latencies) != want || verdict.latencies[0] != 40*time.Millisecond {
				t.Errorf("latencies %v, want %d of 40ms", verdict.latencies, want)
			}
		})
	}

	t.Run("a deposit without its event", func(t *testing.T) {
		w := &eventWatch{brand: brand, betAccepted: map[string]arrived{}, balances: map[string]arrived{}, reasons: map[string]walletv1.BalanceChangeReason{}}
		for _, event := range healthy {
			w.note(eventRecord(t, event), answered)
		}
		if verdict := w.judge(accepted, 2); verdict.lost != 1 {
			t.Errorf("lost %d, want the one deposit of two without its BalanceChanged (%s)", verdict.lost, verdict.firstProblem)
		}
	})
}

// RM-0006: a bet is placed against the line the harness has read from
// line.odds — its odds and the version of those odds, whatever the status of
// the selection. Now and then it asks for odds above the line, or names a
// selection the service does not know.
func TestBetsTakeTheLineFromTheView(t *testing.T) {
	watch := &lineWatch{view: newLineView()}
	line := []lineRecord{
		{Selection: "s1", Event: "e1", Market: "m1", Odds: "1.85", Status: open, Version: 3},
		{Selection: "s2", Event: "e1", Market: "m1", Odds: "2.40", Status: suspended, Version: 7},
		{Selection: "s3", Event: "e2", Market: "m1", Odds: "9.99", Status: closed, Version: 2},
	}
	for _, record := range line {
		watch.view.apply(record, time.Now())
	}
	stranger := uuid.Must(uuid.NewV7())
	load := newBetLoad(nil, uuid.Must(uuid.NewV7()), watch, []uuid.UUID{uuid.Must(uuid.NewV7())}, []uuid.UUID{stranger})

	var asked, above, below, refusing, unknown, strangers int
	for range 2000 {
		req, _ := load.nextBet()
		// A player the service does not know is a stranger of the run: BFF
		// takes its token, and the service refuses its bet.
		switch req.GetPlayerId() {
		case load.players[0].id.String():
		case stranger.String():
			strangers++
		default:
			t.Fatalf("a bet of the player %s, who is no user of the run", req.GetPlayerId())
		}
		selection := req.GetSelections()[0]
		state, inTheLine := watch.view.states[selection.GetSelectionId()]
		if req.GetRefuseHigherOdds() {
			refusing++
		}
		switch {
		case !inTheLine:
			unknown++
			continue
		case selection.GetOdds() == state.Odds:
			asked++
		case selection.GetOdds() == aboveTheLine(state.Odds):
			above++
		case req.GetRefuseHigherOdds() && selection.GetOdds() == belowTheLine(state.Odds):
			below++
		default:
			t.Fatalf("a bet on %s asks for the odds %s, which the line has as %s",
				state.Selection, selection.GetOdds(), state.Odds)
		}
		if selection.GetOddsVersion() != state.Version {
			t.Fatalf("a bet on %s names the version %d, which the line has as %d",
				state.Selection, selection.GetOddsVersion(), state.Version)
		}
	}
	// 5% of the bets ask for odds above the line and 1% name a selection
	// nobody knows; 10% refuse higher odds, half of them asking for odds
	// below the line, a step lower, only with the flag: the shares are far
	// enough from zero to show in 2000 bets, and the rest take the line as
	// it is.
	if asked == 0 || above == 0 || below == 0 || refusing == 0 || unknown == 0 || strangers == 0 {
		t.Errorf("2000 bets: %d at the odds of the line, %d above them, %d below them, %d refusing higher odds, %d on a selection nobody knows, %d of a stranger; want some of each",
			asked, above, below, refusing, unknown, strangers)
	}
}

// The odds a bet asks for above the line are a decimal number with two
// places, never a float.
func TestAboveTheLine(t *testing.T) {
	tests := []struct{ odds, want string }{
		{odds: "1.85", want: "1.90"},
		{odds: "1.95", want: "2.00"},
		{odds: "2", want: "2.05"},
		{odds: "10.00", want: "10.05"},
		{odds: "1.10", want: "1.15"},
		// Odds the harness could not read go out as they came, and the
		// service answers them.
		{odds: "", want: ""},
		{odds: "what", want: "what"},
	}
	for _, tt := range tests {
		t.Run(tt.odds, func(t *testing.T) {
			if got := aboveTheLine(tt.odds); got != tt.want {
				t.Errorf("aboveTheLine(%q) = %q, want %q", tt.odds, got, tt.want)
			}
		})
	}
}
