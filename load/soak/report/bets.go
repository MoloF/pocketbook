package report

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// betsSection writes what the bets of the run came to: their answers, their
// keys, their latency and the events they caused.
func betsSection(b *strings.Builder, bets *measure.BetsOutcome) {
	if bets == nil {
		return
	}
	b.WriteString("\n## Bets\n\n")
	tableHead(b, "What", "Value")
	fmt.Fprintf(b, "| Bets | %d, %s per second, %s%% of the target rate |\n",
		bets.Bets, measure.Format(bets.RatePerSecond), measure.Format(bets.RateShare*100))
	for _, answer := range slices.Sorted(maps.Keys(bets.Answers)) {
		fmt.Fprintf(b, "| Answered %s | %d |\n", answer, bets.Answers[answer])
	}
	fmt.Fprintf(b, "| Bets with refuse_higher_odds answered ODDS_CHANGED | %d |\n", bets.RefusedHigher)
	fmt.Fprintf(b, "| Keys sent again | %d |\n", bets.Repeats)
	fmt.Fprintf(b, "| Calls answered ABORTED while another call of their key ran | %d |\n", bets.Aborted)
	fmt.Fprintf(b, "| Bets the harness could not start | %d |\n", bets.Dropped)
	fmt.Fprintf(b, "| Reads, deposits | %d, %d |\n", bets.Reads, bets.Deposits)
	fmt.Fprintf(b, "| Limits the players set through BFF | %d |\n", bets.PlayerStates)
	fmt.Fprintf(b, "| Errors | %d |\n", bets.Errors)
	if bets.FirstError != "" {
		fmt.Fprintf(b, "| First error | %s |\n", bets.FirstError)
	}
	fmt.Fprintf(b, "| Idempotency violations | %d |\n", bets.IdempotencyViolations)
	if bets.FirstViolation != "" {
		fmt.Fprintf(b, "| First violation | %s |\n", bets.FirstViolation)
	}
	fmt.Fprintf(b, "| PlaceBet latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(bets.LatencyMs.P50), measure.Format(bets.LatencyMs.P95),
		measure.Format(bets.LatencyMs.P99), measure.Format(bets.LatencyMs.Worst))
	fmt.Fprintf(b, "| Events lost, %s after the load | %d |\n", profile.EventsDrain, bets.EventsLost)
	fmt.Fprintf(b, "| Duplicate effects | %d |\n", bets.EventsDuplicateEffects)
	if bets.FirstEventProblem != "" {
		fmt.Fprintf(b, "| First problem of the events | %s |\n", bets.FirstEventProblem)
	}
	fmt.Fprintf(b, "| BetAccepted latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(bets.EventLatencyMs.P50), measure.Format(bets.EventLatencyMs.P95),
		measure.Format(bets.EventLatencyMs.P99), measure.Format(bets.EventLatencyMs.Worst))
	betsScenario(b)
}

// betsScenario tells what the bets of the run were and how they are judged.
func betsScenario(b *strings.Builder) {
	b.WriteString("\nA bet is a PlaceBet with a new key; a refusal by a rule is an answer, not an\n")
	b.WriteString("error. Some keys are sent again, after the answer or at the same time, and\n")
	b.WriteString("must get the same answer, or ABORTED while the first request runs. The latency\n")
	b.WriteString("of an event runs from the answer to PlaceBet to the moment the harness reads\n")
	b.WriteString("BetAccepted from bet.events. At the end the harness reads the bets of the run\n")
	b.WriteString("from the database: one row, one hold and one key for every accepted bet,\n")
	b.WriteString("and no other. LINE_STALE is not expected: a stand that works never falls\n")
	b.WriteString("five seconds behind its line. The brand of the run has settings, which its\n")
	b.WriteString("admin writes through PUT /admin/brand at the start: every bet and deposit\n")
	b.WriteString("reads the currency of the brand, with two decimals and stakes of 1 to 1000.\n")
	b.WriteString("A tenth of the bets refuse higher odds, half of them asking for odds a step\n")
	b.WriteString("below the line, which must be answered ODDS_CHANGED.\n")
}

// bffSection writes what BFF came to: the access answers it gave the bets,
// its process and its Redis pool.
func bffSection(b *strings.Builder, bff *measure.BFFOutcome, bets *measure.BetsOutcome) {
	if bff == nil {
		return
	}
	b.WriteString("\n## BFF\n\n")
	tableHead(b, "What", "Value")
	if bets != nil {
		fmt.Fprintf(b, "| Answered 401, 403, and 429 to the noisy player | %d, %d, %d |\n", bets.Unauthorized, bets.Forbidden, bets.RateLimited)
		fmt.Fprintf(b, "| 429 to anyone else | %d |\n", bets.RateLimitedUnexpected)
	}
	memoryRows(b, "BFF", "Heap in use of BFF", bff.MemoryOutcome)
	fmt.Fprintf(b, "| Goroutines slope / peak | %s per min / %s |\n", measure.Format(bff.GoroutinesSlopePerMin), measure.Format(bff.GoroutinesPeak))
	minima := make([]string, 0, len(bff.GoroutineMinima))
	for _, minimum := range bff.GoroutineMinima {
		minima = append(minima, measure.Format(minimum))
	}
	fmt.Fprintf(b, "| Goroutines less the requests in flight, minimum of every 30 s of the last two thirds | %s |\n", strings.Join(minima, ", "))
	fmt.Fprintf(b, "| Watchdog stalls | %s |\n", measure.Format(bff.WatchdogStalls))
	fmt.Fprintf(b, "| Requests that waited for a Redis pool turn over the run, time waited | %s, %s s |\n",
		measure.Format(bff.RedisPoolWaits), measure.Format(bff.RedisPoolWaitS))
	fmt.Fprintf(b, "| Requests let through uncounted: Redis did not answer, no connection in time | %s, %s |\n",
		measure.Format(bff.RateLimitFailures), measure.Format(bff.RedisPoolTimeouts))
	b.WriteString("\nEvery request of the bets goes through BFF with the token of a player of the\n")
	b.WriteString("run, and k6 asks BFF for the catalog. Once a second a request without a token\n")
	b.WriteString("must get 401, and two of the support user to routes of players, the balance and\n")
	b.WriteString("the profile, 403; every few\n")
	b.WriteString("seconds the noisy player sends more than its limit of a second, four at a time, and must\n")
	b.WriteString("get 429 for some of it. A 429 to anyone else counts against its budget.\n")
}
