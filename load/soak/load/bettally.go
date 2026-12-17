package load

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

// placed is one answer to PlaceBet, or its error.
type placed struct {
	response *walletv1.PlaceBetResponse
	err      error
}

// call says which call of its key a PlaceBet is.
type call struct {
	// repeat: the key was sent before; the call counts as a repeat, not as
	// a bet.
	repeat bool
	// raced: another call of the key runs at the same time. The one that
	// waits for the other is answered ABORTED, which is no error.
	raced bool
}

var (
	firstCall       = call{}
	repeatCall      = call{repeat: true}
	racedFirstCall  = call{raced: true}
	racedRepeatCall = call{repeat: true, raced: true}
)

// acceptedBet is a bet accepted: its player and the moment it was sent, and
// what its settlement is judged by: its selection, its stake and its odds.
type acceptedBet struct {
	player    string
	sent      time.Time
	selection string
	stake     string
	odds      string
}

// betTally is what the bets of a run came to.
type betTally struct {
	mu sync.Mutex
	// bets counts the first calls of a key that ended; answers the answers
	// to them, by "accepted" or the code of the refusal.
	bets    int
	answers map[string]int
	// answerOf is the answer of every key, its first one: what a repeat
	// has to get again.
	answerOf map[string]string
	// accepted has every bet accepted, by bet_id, with the moment its
	// answer came: its BetAccepted is waited for from then on.
	accepted map[string]time.Time
	// placedBy has the player of every bet accepted and the moment it was
	// sent: realtime-service shows the player the bet.
	placedBy map[string]acceptedBet
	// betIDs keeps the ids of the accepted bets in their order, for the
	// reads of GetBet.
	betIDs    []string
	latencies []time.Duration
	repeats   int
	// aborted are the calls answered ABORTED while another call of their
	// key ran: what the service gives the one that waits.
	aborted    int
	errors     int
	firstError string
	// violated counts the keys that got two answers, and the bets the
	// check of the database found wrong.
	violated       int
	firstViolation string
	dropped        int
	reads          int
	deposits       int
	// refusedHigher counts the first calls with refuse_higher_odds answered
	// ODDS_CHANGED.
	refusedHigher int
}

func newBetTally() *betTally {
	return &betTally{answers: map[string]int{}, answerOf: map[string]string{}, accepted: map[string]time.Time{}, placedBy: map[string]acceptedBet{}}
}

// answerText is what an answer is compared by: the bet it accepted, or the
// code of its refusal with the odds it names.
func answerText(response *walletv1.PlaceBetResponse) string {
	if bet := response.GetAccepted().GetBet(); bet != nil {
		return "accepted " + bet.GetBetId()
	}
	refusal := response.GetRejected()
	return refusal.GetCode().String() + " " + refusal.GetCurrentOdds()
}

// called notes one PlaceBet call.
func (t *betTally) called(req *walletv1.PlaceBetRequest, response *walletv1.PlaceBetResponse, err error, which call, took time.Duration, answered time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.latencies = append(t.latencies, took)
	if which.repeat {
		t.repeats++
	} else {
		t.bets++
	}
	switch {
	case err != nil && which.raced && status.Code(err) == codes.Aborted:
		t.aborted++
		return
	case err != nil:
		t.failLocked("PlaceBet", err)
		return
	}
	key := req.GetIdempotencyKey()
	if _, answered := t.answerOf[key]; answered {
		// The second answer of a key: compare checks it.
		return
	}
	t.answerOf[key] = answerText(response)
	if bet := response.GetAccepted().GetBet(); bet != nil {
		t.acceptLocked(req, bet, took, answered)
		return
	}
	t.refuseLocked(req, response.GetRejected())
}

// acceptLocked notes the bet an answer accepted. The caller holds t.mu.
func (t *betTally) acceptLocked(req *walletv1.PlaceBetRequest, bet *betv1.Bet, took time.Duration, answered time.Time) {
	t.answers["accepted"]++
	t.accepted[bet.GetBetId()] = answered
	placed := acceptedBet{player: req.GetPlayerId(), sent: answered.Add(-took), stake: bet.GetStake()}
	if selections := bet.GetSelections(); len(selections) == 1 {
		placed.selection, placed.odds = selections[0].GetSelectionId(), selections[0].GetOdds()
	}
	t.placedBy[bet.GetBetId()] = placed
	t.betIDs = append(t.betIDs, bet.GetBetId())
}

// refuseLocked notes the code a bet was refused with. The caller holds t.mu.
func (t *betTally) refuseLocked(req *walletv1.PlaceBetRequest, refusal *walletv1.PlaceBetRejected) {
	code := refusal.GetCode()
	t.answers[code.String()]++
	if req.GetRefuseHigherOdds() && code == walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED {
		t.refusedHigher++
	}
}

// compare checks that the two calls of one key got one answer. A call that
// failed has no answer to compare.
func (t *betTally) compare(req *walletv1.PlaceBetRequest, first, again placed) {
	if first.err != nil || again.err != nil {
		return
	}
	if a, b := answerText(first.response), answerText(again.response); a != b {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.violated++
		if t.firstViolation == "" {
			t.firstViolation = fmt.Sprintf("the key %s got %q and %q", req.GetIdempotencyKey(), a, b)
		}
	}
}

// codeOf is the answer the key of the request got, "" when none.
func (t *betTally) codeOf(req *walletv1.PlaceBetRequest) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	answer, _, _ := cutLast(t.answerOf[req.GetIdempotencyKey()])
	return answer
}

// cutLast cuts s at its last space.
func cutLast(s string) (before, after string, found bool) {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == ' ' {
			return s[:i], s[i+1:], true
		}
	}
	return s, "", false
}

// someBet returns one of the bets accepted so far.
func (t *betTally) someBet() (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.betIDs) == 0 {
		return "", false
	}
	return t.betIDs[rand.IntN(len(t.betIDs))], true
}

func (t *betTally) fail(what string, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failLocked(what, err)
}

func (t *betTally) failLocked(what string, err error) {
	t.errors++
	if t.firstError == "" {
		t.firstError = fmt.Sprintf("%s: %s: %v", time.Now().UTC().Format("15:04:05.000"), what, err)
	}
}

// violations adds what the check of the database found.
func (t *betTally) violations(count int, first string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.violated += count
	if t.firstViolation == "" {
		t.firstViolation = first
	}
}

func (t *betTally) drop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropped++
}

func (t *betTally) read() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.reads++
}

func (t *betTally) deposited() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.deposits++
}

// acceptedBets returns the bets accepted so far with the moments of their
// answers.
func (t *betTally) acceptedBets() map[string]time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	accepted := make(map[string]time.Time, len(t.accepted))
	for id, at := range t.accepted {
		accepted[id] = at
	}
	return accepted
}

// acceptedSince returns the bets accepted after the first n, in their order.
func (t *betTally) acceptedSince(n int) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if n >= len(t.betIDs) {
		return nil
	}
	return slices.Clone(t.betIDs[n:])
}

// acceptedByPlayers returns the bets accepted so far with their players.
func (t *betTally) acceptedByPlayers() map[string]acceptedBet {
	t.mu.Lock()
	defer t.mu.Unlock()
	return maps.Clone(t.placedBy)
}

// depositCount is how many deposits the run has made.
func (t *betTally) depositCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.deposits
}

// outcome is what the bets came to, with what the events and the check of
// the database found.
func (l *betLoad) outcome(events eventsVerdict) measure.BetsOutcome {
	t := l.Tally
	t.mu.Lock()
	defer t.mu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	measured := measure.BetsOutcome{
		Bets:                   t.bets,
		Dropped:                t.dropped,
		Answers:                t.answers,
		RefusedHigher:          t.refusedHigher,
		Repeats:                t.repeats,
		Aborted:                t.aborted,
		Reads:                  t.reads,
		Deposits:               t.deposits,
		PlayerStates:           l.me.limitsSetSoFar(),
		Errors:                 t.errors,
		FirstError:             t.firstError,
		IdempotencyViolations:  t.violated,
		FirstViolation:         t.firstViolation,
		LatencyMs:              measure.Percentiles(t.latencies),
		EventsLost:             events.lost,
		EventsDuplicateEffects: events.duplicates,
		FirstEventProblem:      events.firstProblem,
		EventLatencyMs:         measure.Percentiles(events.latencies),
	}
	if l.probes != nil {
		l.probes.mu.Lock()
		defer l.probes.mu.Unlock()
		measured.ThroughBFF = true
		measured.Unauthorized, measured.Forbidden, measured.RateLimited = l.probes.unauthorized, l.probes.forbidden, l.probes.limited
		measured.Errors += l.probes.errors
		if measured.FirstError == "" {
			measured.FirstError = l.probes.firstError
		}
	}
	if l.wallet != nil {
		measured.RateLimitedUnexpected = l.wallet.rateLimitedUnexpected()
	}
	return measured
}
