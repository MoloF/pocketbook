package measure

import (
	"fmt"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// codesOfTheScenario are the answers a run of the scenario has to get at
// least once: every refusal of a bet but LINE_STALE.
var codesOfTheScenario = []string{
	"accepted",
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_MARKET_SUSPENDED.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED.String(),
}

// BetsOutcome is what the bets of a run measured.
type BetsOutcome struct {
	// Bets is the number of first calls of a key that ended, answered or
	// failed; RatePerSecond and RateShare are set by measure.
	Bets          int     `json:"bets"`
	RatePerSecond float64 `json:"rate_per_second"`
	RateShare     float64 `json:"rate_share"`
	Dropped       int     `json:"dropped"`
	// Answers counts the answers to the first calls: accepted, or the code.
	Answers map[string]int `json:"answers"`
	// RefusedHigher counts the bets with refuse_higher_odds answered
	// ODDS_CHANGED.
	RefusedHigher int `json:"refused_higher_odds"`
	Repeats       int `json:"repeats"`
	// Aborted counts the calls answered ABORTED while another call of
	// their key ran.
	Aborted  int `json:"aborted"`
	Reads    int `json:"reads"`
	Deposits int `json:"deposits"`
	// PlayerStates counts the limits the players set through BFF.
	PlayerStates int `json:"player_states"`
	// Errors counts the calls of the API that failed, and the publishes.
	Errors                int     `json:"errors"`
	FirstError            string  `json:"first_error,omitempty"`
	IdempotencyViolations int     `json:"idempotency_violations"`
	FirstViolation        string  `json:"first_violation,omitempty"`
	LatencyMs             Latency `json:"latency_ms"`
	// The events: see eventWatch.
	EventsLost             int     `json:"events_lost"`
	EventsDuplicateEffects int     `json:"events_duplicate_effects"`
	FirstEventProblem      string  `json:"first_event_problem,omitempty"`
	EventLatencyMs         Latency `json:"event_latency_ms"`
	// The answers of access, when the bets go through BFF: the probes
	// answered 401 and 403, the requests of the noisy player answered 429,
	// and the 429 any other request of the scenario got.
	ThroughBFF            bool `json:"through_bff"`
	Unauthorized          int  `json:"unauthorized"`
	Forbidden             int  `json:"forbidden"`
	RateLimited           int  `json:"rate_limited"`
	RateLimitedUnexpected int  `json:"rate_limited_unexpected"`
}

// Failures are the reasons the bets fail a run beyond their budgets: an
// answer of the scenario that never came.
func (o BetsOutcome) Failures() []string {
	var failures []string
	for _, code := range codesOfTheScenario {
		if o.Answers[code] == 0 {
			failures = append(failures, fmt.Sprintf("no bet was answered %s: the scenario did not reach that rule", code))
		}
	}
	if o.RefusedHigher == 0 {
		failures = append(failures, "no bet with refuse_higher_odds was answered ODDS_CHANGED: the scenario did not reach the flag")
	}
	if o.ThroughBFF {
		for _, answer := range []struct {
			count int
			what  string
		}{
			{o.Unauthorized, "401 to a request without a token"},
			{o.Forbidden, "403 to a role without the right"},
			{o.RateLimited, "429 to the noisy player"},
		} {
			if answer.count == 0 {
				failures = append(failures, fmt.Sprintf("BFF never answered %s: the scenario did not reach that check", answer.what))
			}
		}
	}
	return failures
}
