package load

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

func acceptedAnswer(betID string) *walletv1.PlaceBetResponse {
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{Bet: &betv1.Bet{BetId: betID}}}}
}

func refusedAnswer(code walletv1.PlaceBetRejectionCode) *walletv1.PlaceBetResponse {
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: &walletv1.PlaceBetRejected{Code: code}}}
}

// A key sent again has to get the answer of its first request: the same
// bet, or the same refusal. ABORTED while the first one runs is what the
// service gives the call that waits, and no error.
func TestBetTally_oneAnswerPerKey(t *testing.T) {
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

// A bet with refuse_higher_odds answered ODDS_CHANGED is counted apart; one
// without the flag, or with it and another answer, is not.
func TestBetTally_refusedHigherOdds(t *testing.T) {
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
