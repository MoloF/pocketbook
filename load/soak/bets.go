package main

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The bets of a run. The line comes from the chain: feed-simulator
// publishes the odds, line-service makes the line of them, and the harness
// places its bets against the line it has read from line.odds itself. The
// bets, the reads and the top-ups go through BFF as REST, with the tokens
// of the players of the run (RM-0007). Player-service does not exist yet,
// so the harness stands in for it (DEC-100112): it publishes the states of
// the players to player.events, with the ids Keycloak gave them. It places
// bets at the rate of the profile and reads balances and bets beside them;
// a run is a brand of its own, an organization of the realm, with its
// players.
//
// The scenario makes every rule of PlaceBet answer, but LINE_STALE: a copy
// of the line that falls five seconds behind its topic is a failure of the
// stand, not something a healthy one shows. That code is proved by the
// tests of the module (internal/wallet/betting).
const (
	// playerCount is the number of players of a run.
	playerCount = 100
	// betWorkers is the most PlaceBet calls in flight at once. A tick that
	// finds them all busy places no bet, and is counted as dropped.
	betWorkers = 32
	// topUp is what a player gets at the start and whenever a bet is
	// refused for its money; dailyLimit the limit of a day some states of
	// a player set.
	topUp      = "300"
	dailyLimit = "150"
	// poorTopUp is what one player in poorPlayers gets at the start.
	poorTopUp   = "5"
	poorPlayers = 10
	// strangerCount is the number of players of the run the service is
	// never told of: a bet of one is refused with PLAYER_BLOCKED.
	strangerCount = 2
)

// The shares of the scenario, in percent.
const (
	// Of the bets: sent again with their key, after the answer or, for half
	// of them, at the same time as the first request.
	repeatPercent = 10
	// Of the bets: asking for odds above the ones the line has, which gives
	// ODDS_CHANGED; with a stake out of the bounds, LIMIT_EXCEEDED; on a
	// selection or by a player the service does not know, MARKET_SUSPENDED
	// and PLAYER_BLOCKED. A suspended or closed selection of the line gives
	// MARKET_SUSPENDED as well: the feed goes silent about a match now and
	// then, and every match ends.
	oddsAbovePercent   = 5
	outOfBoundsPercent = 2
	unknownPercent     = 1
	// Of the states of the players: a blocked player, a daily limit.
	blockedPercent = 20
	limitPercent   = 30
	// Of the states of either: sent again as they were, or an older state
	// sent after a newer one.
	repeatedStatePercent = 5
	staleStatePercent    = 5
)

// scenarioCurrencies are the currencies of the players, one each.
var scenarioCurrencies = []string{"USD", "EUR", "USDT"}

// playersTopic is the topic of the stand the harness publishes the states of
// the players to (MEC-KAFKA).
const playersTopic = "player.events"

// oddsStep is what a bet that asks for odds above the line adds to them.
var oddsStep = decimal.New(5, -2)

// oddsOfTheUnknown are the odds a bet names on a selection the service does
// not know: it is refused for the market, whatever they are.
const oddsOfTheUnknown = "1.85"

// playerState is the last state of a player the harness published.
type playerState struct {
	id       uuid.UUID
	currency string
	version  int64
	blocked  bool
	limit    string
}

// betLoad is the bets of one run.
type betLoad struct {
	api       walletv1.WalletServiceClient
	publisher *kafkax.Producer
	brand     uuid.UUID
	tally     *betTally
	// line is the harness's view of line.odds: the line a bet is placed
	// against, with its odds, its version and its status.
	line *lineWatch

	// strangers are players the service is never told of.
	strangers []uuid.UUID
	// wallet and probes are set when the bets go through BFF: the REST
	// client counts the 429 no player of the scenario should get, and the
	// probes ask for the other answers of access.
	wallet *restWallet
	probes *probes

	// mu guards the players. They change by the states the harness
	// publishes, and are read by every bet.
	mu        sync.Mutex
	players   []playerState
	published struct{ players int }
}

// newBetLoad returns the bets of a run of the players with the given ids.
func newBetLoad(api walletv1.WalletServiceClient, publisher *kafkax.Producer, brand uuid.UUID, line *lineWatch, players, strangers []uuid.UUID) *betLoad {
	l := &betLoad{api: api, publisher: publisher, brand: brand, tally: newBetTally(), line: line, strangers: strangers}
	l.players = make([]playerState, len(players))
	for i, id := range players {
		l.players[i] = playerState{id: id, currency: scenarioCurrencies[i%len(scenarioCurrencies)], version: 1}
	}
	return l
}

// seed publishes the players in their first states, active, and gives every
// player its money. The line is not seeded: it is the one line-service
// writes.
func (l *betLoad) seed(ctx context.Context) error {
	for i := range l.players {
		if err := l.publishPlayer(ctx, l.players[i]); err != nil {
			return err
		}
		// One player in poorPlayers starts with less than a stake may be,
		// so that a bet is refused for its money from the first minute on;
		// the refusal tops it up.
		amount := topUp
		if i%poorPlayers == 0 {
			amount = poorTopUp
		}
		if err := l.deposit(ctx, l.players[i], amount); err != nil {
			return err
		}
	}
	return nil
}

// run places bets, reads and publishes states at the rates of the profile
// for length, or until ctx is cancelled, and returns once every call it
// started has ended.
//
// The length ends the ticks, not the calls: a call started in the last
// moment runs under ctx and its own hangAfter, and is answered or fails on
// its own. Under a context that ended with the length, such a call would
// fail at once with the deadline of the run, which is no fault of the
// service.
func (l *betLoad) run(ctx context.Context, p profile, length time.Duration) {
	ticking, stop := context.WithTimeout(ctx, length)
	defer stop()
	var group sync.WaitGroup
	group.Go(func() { l.placeBets(ctx, ticking, p.BetRate) })
	group.Go(func() { every(ticking, p.ReadRate, func() { l.read(ctx) }) })
	group.Go(func() { every(ticking, p.PlayerRate, func() { l.changePlayer(ctx) }) })
	if l.probes != nil {
		group.Go(func() { every(ticking, 1, func() { l.probes.tick(ctx) }) })
	}
	group.Wait()
}

// every calls do rate times a second until ticking is done, one call at a
// time: a call that takes longer than its tick delays the next ones.
func every(ticking context.Context, rate int, do func()) {
	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			do()
		case <-ticking.Done():
			return
		}
	}
}

// placeBets starts a bet at every tick until ticking is done, each in a
// goroutine of its own, at most betWorkers at once.
func (l *betLoad) placeBets(ctx, ticking context.Context, rate int) {
	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()
	workers := make(chan struct{}, betWorkers)
	var group sync.WaitGroup
	defer group.Wait()
	for {
		select {
		case <-ticker.C:
		case <-ticking.Done():
			return
		}
		select {
		case workers <- struct{}{}:
			group.Go(func() {
				defer func() { <-workers }()
				l.placeOne(ctx)
			})
		default:
			l.tally.drop()
		}
	}
}

// placeOne places one bet, and sends it again with its key when the
// scenario says so.
func (l *betLoad) placeOne(ctx context.Context) {
	req, player := l.nextBet()
	switch roll := rand.IntN(100); {
	case roll < repeatPercent/2:
		first := l.place(ctx, req, firstCall)
		again := l.place(ctx, req, repeatCall)
		l.tally.compare(req, first, again)
	case roll < repeatPercent:
		// Which of the two inserts the key first is chance: either may be
		// the one that waits for the other and is answered ABORTED.
		var first, again placed
		var group sync.WaitGroup
		group.Go(func() { first = l.place(ctx, req, racedFirstCall) })
		group.Go(func() { again = l.place(ctx, req, racedRepeatCall) })
		group.Wait()
		l.tally.compare(req, first, again)
	default:
		l.place(ctx, req, firstCall)
	}
	if code := l.tally.codeOf(req); code == walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS.String() && player != nil {
		if err := l.deposit(ctx, *player, topUp); err != nil {
			l.tally.fail("Deposit", err)
		}
	}
}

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
	// waits for the other is answered ABORTED (MEC-IDEMPOTENCY), which is
	// no error.
	raced bool
}

var (
	firstCall       = call{}
	repeatCall      = call{repeat: true}
	racedFirstCall  = call{raced: true}
	racedRepeatCall = call{repeat: true, raced: true}
)

// place makes one PlaceBet call within hangAfter and notes it.
func (l *betLoad) place(ctx context.Context, req *walletv1.PlaceBetRequest, which call) placed {
	callCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	started := time.Now()
	response, err := l.api.PlaceBet(callCtx, req)
	answered := time.Now()
	if ctx.Err() != nil {
		// The run is over: a call it cut off says nothing of the service.
		return placed{err: ctx.Err()}
	}
	l.tally.called(req, response, err, which, answered.Sub(started), answered)
	return placed{response: response, err: err}
}

// nextBet makes the next bet of the scenario: a player of the run and a
// selection of the line as the harness last read it, with its odds and the
// version of those odds, and a stake within the bounds; now and then one of
// them made to be refused. player is nil for a player the service does not
// know; a selection the line no longer has leaves the request without one,
// and the bet is answered MARKET_SUSPENDED.
func (l *betLoad) nextBet() (*walletv1.PlaceBetRequest, *playerState) {
	selection, found := l.line.pick()
	if !found {
		// A line with nothing in it: the bet goes out on a selection nobody
		// knows and is answered MARKET_SUSPENDED, as a bet on one the line
		// has forgotten is.
		selection = lineState{Selection: uuid.NewString(), Odds: oddsOfTheUnknown, Version: 1}
	}
	l.mu.Lock()
	player := l.players[rand.IntN(len(l.players))]
	l.mu.Unlock()

	req := &walletv1.PlaceBetRequest{
		BrandId:        l.brand.String(),
		PlayerId:       player.id.String(),
		IdempotencyKey: uuid.NewString(),
		Selections: []*betv1.BetSelection{{
			SelectionId: selection.Selection,
			Odds:        selection.Odds,
			OddsVersion: selection.Version,
		}},
		Stake:    fmt.Sprint(1 + rand.IntN(20)),
		Currency: player.currency,
	}
	known := &player
	switch roll := rand.IntN(100); {
	case roll < oddsAbovePercent:
		req.Selections[0].Odds = aboveTheLine(selection.Odds)
	case roll < oddsAbovePercent+outOfBoundsPercent:
		req.Stake = pick([]string{"0.5", "1500"})
	case roll < oddsAbovePercent+outOfBoundsPercent+unknownPercent:
		req.Selections[0].SelectionId = uuid.NewString()
	case roll < oddsAbovePercent+outOfBoundsPercent+2*unknownPercent:
		req.PlayerId, known = l.stranger(), nil
	}
	return req, known
}

// stranger returns a player the service does not know: one of the run that
// was never published, whose token BFF takes; without BFF any new id.
func (l *betLoad) stranger() string {
	if len(l.strangers) == 0 {
		return uuid.NewString()
	}
	return pick(l.strangers).String()
}

// aboveTheLine returns odds a step above the ones given, as a decimal string
// with two places: the line does not offer them, so the bet is answered
// ODDS_CHANGED. Odds the harness cannot read are passed on as they came, and
// the service answers them.
func aboveTheLine(odds string) string {
	value, err := decimal.NewFromString(odds)
	if err != nil {
		return odds
	}
	return value.Add(oddsStep).StringFixed(2)
}

func pick[T any](from []T) T {
	return from[rand.IntN(len(from))]
}

// read reads a balance or, every second time, a bet the run has placed.
func (l *betLoad) read(ctx context.Context) {
	callCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	l.mu.Lock()
	player := l.players[rand.IntN(len(l.players))]
	l.mu.Unlock()

	var err error
	method := "GetBalance"
	started := time.Now()
	if betID, found := l.tally.someBet(); found && rand.IntN(2) == 0 {
		method = "GetBet " + betID
		_, err = l.api.GetBet(callCtx, &walletv1.GetBetRequest{BrandId: l.brand.String(), BetId: betID})
	} else {
		_, err = l.api.GetBalance(callCtx, &walletv1.GetBalanceRequest{BrandId: l.brand.String(), PlayerId: player.id.String(), Currency: player.currency})
	}
	if ctx.Err() != nil {
		return
	}
	l.tally.read()
	if err != nil {
		l.tally.fail(fmt.Sprintf("%s after %s", method, time.Since(started).Round(time.Millisecond)), err)
	}
}

// deposit tops the player up in its currency, under a new key: every
// deposit moves money and has its BalanceChanged.
func (l *betLoad) deposit(ctx context.Context, player playerState, amount string) error {
	callCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	_, err := l.api.Deposit(callCtx, &walletv1.DepositRequest{
		BrandId: l.brand.String(), PlayerId: player.id.String(),
		IdempotencyKey: uuid.NewString(), Amount: amount, Currency: player.currency,
	})
	if err != nil {
		return fmt.Errorf("deposit of the harness: %w", err)
	}
	l.tally.deposited()
	return nil
}

// changePlayer publishes a new state of a player, or, now and then, its
// state again or an older one.
func (l *betLoad) changePlayer(ctx context.Context) {
	l.mu.Lock()
	i := rand.IntN(len(l.players))
	state := l.players[i]
	switch roll := rand.IntN(100); {
	case roll < repeatedStatePercent:
	case roll < repeatedStatePercent+staleStatePercent && state.version > 1:
		state.version--
		state.blocked = !state.blocked
	default:
		state.version++
		state.blocked = rand.IntN(100) < blockedPercent
		state.limit = ""
		if rand.IntN(100) < limitPercent {
			state.limit = dailyLimit
		}
		l.players[i] = state
	}
	l.published.players++
	l.mu.Unlock()
	if err := l.publishPlayer(ctx, state); err != nil && ctx.Err() == nil {
		l.tally.fail("publish PlayerUpdated", err)
	}
}

func (l *betLoad) publishPlayer(ctx context.Context, state playerState) error {
	status := playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE
	if state.blocked {
		status = playerv1.PlayerStatus_PLAYER_STATUS_BLOCKED
	}
	return l.publish(ctx, playersTopic, state.id.String(), &playerv1.PlayerUpdated{
		Envelope: l.envelope(state.version, l.brand.String()),
		PlayerId: state.id.String(),
		Status:   status,
		Currency: state.currency,
		Limits:   &playerv1.Limits{DailyStake: state.limit},
	})
}

// envelope is the envelope of a state the harness publishes.
func (l *betLoad) envelope(version int64, brand string) *commonv1.Envelope {
	return &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, BrandId: brand, OccurredAt: timestamppb.Now()}
}

// publish writes one event to Kafka within hangAfter.
func (l *betLoad) publish(ctx context.Context, topic, key string, event proto.Message) error {
	payload, err := proto.Marshal(event)
	if err != nil {
		return err
	}
	sendCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	_, err = l.publisher.Send(sendCtx, []kafkax.Message{{
		Topic: topic, Key: key, EventType: string(event.ProtoReflect().Descriptor().FullName()), Payload: payload,
	}})
	return err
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
	// key ran: what MEC-IDEMPOTENCY gives the one that waits.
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
		t.answers["accepted"]++
		t.accepted[bet.GetBetId()] = answered
		placed := acceptedBet{player: req.GetPlayerId(), sent: answered.Add(-took), stake: bet.GetStake()}
		if selections := bet.GetSelections(); len(selections) == 1 {
			placed.selection, placed.odds = selections[0].GetSelectionId(), selections[0].GetOdds()
		}
		t.placedBy[bet.GetBetId()] = placed
		t.betIDs = append(t.betIDs, bet.GetBetId())
	} else {
		t.answers[response.GetRejected().GetCode().String()]++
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

// acceptedBet is a bet accepted: its player and the moment it was sent, and
// what its settlement is judged by: its selection, its stake and its odds.
type acceptedBet struct {
	player    string
	sent      time.Time
	selection string
	stake     string
	odds      string
}

// acceptedByPlayers returns the bets accepted so far with their players.
func (t *betTally) acceptedByPlayers() map[string]acceptedBet {
	t.mu.Lock()
	defer t.mu.Unlock()
	return maps.Clone(t.placedBy)
}

func (t *betTally) depositCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.deposits
}

// codesOfTheScenario are the answers a run of the scenario has to get at
// least once: every refusal of MEC-BET-PLACEMENT but LINE_STALE.
var codesOfTheScenario = []string{
	"accepted",
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_MARKET_SUSPENDED.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED.String(),
	walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED.String(),
}

// betsOutcome is what the bets of a run measured.
type betsOutcome struct {
	// Bets is the number of first calls of a key that ended, answered or
	// failed; RatePerSecond and RateShare are set by measure.
	Bets          int     `json:"bets"`
	RatePerSecond float64 `json:"rate_per_second"`
	RateShare     float64 `json:"rate_share"`
	Dropped       int     `json:"dropped"`
	// Answers counts the answers to the first calls: accepted, or the code.
	Answers map[string]int `json:"answers"`
	Repeats int            `json:"repeats"`
	// Aborted counts the calls answered ABORTED while another call of
	// their key ran.
	Aborted      int `json:"aborted"`
	Reads        int `json:"reads"`
	Deposits     int `json:"deposits"`
	PlayerStates int `json:"player_states"`
	// Errors counts the calls of the API that failed, and the publishes.
	Errors                int     `json:"errors"`
	FirstError            string  `json:"first_error,omitempty"`
	IdempotencyViolations int     `json:"idempotency_violations"`
	FirstViolation        string  `json:"first_violation,omitempty"`
	LatencyMs             latency `json:"latency_ms"`
	// The events: see eventWatch.
	EventsLost             int     `json:"events_lost"`
	EventsDuplicateEffects int     `json:"events_duplicate_effects"`
	FirstEventProblem      string  `json:"first_event_problem,omitempty"`
	EventLatencyMs         latency `json:"event_latency_ms"`
	// The answers of access, when the bets go through BFF: the probes
	// answered 401 and 403, the requests of the noisy player answered 429,
	// and the 429 any other request of the scenario got.
	ThroughBFF            bool `json:"through_bff"`
	Unauthorized          int  `json:"unauthorized"`
	Forbidden             int  `json:"forbidden"`
	RateLimited           int  `json:"rate_limited"`
	RateLimitedUnexpected int  `json:"rate_limited_unexpected"`
}

// outcome is what the bets came to, with what the events and the check of
// the database found.
func (l *betLoad) outcome(events eventsVerdict) betsOutcome {
	t := l.tally
	t.mu.Lock()
	defer t.mu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	measured := betsOutcome{
		Bets:                   t.bets,
		Dropped:                t.dropped,
		Answers:                t.answers,
		Repeats:                t.repeats,
		Aborted:                t.aborted,
		Reads:                  t.reads,
		Deposits:               t.deposits,
		PlayerStates:           l.published.players,
		Errors:                 t.errors,
		FirstError:             t.firstError,
		IdempotencyViolations:  t.violated,
		FirstViolation:         t.firstViolation,
		LatencyMs:              percentiles(t.latencies),
		EventsLost:             events.lost,
		EventsDuplicateEffects: events.duplicates,
		FirstEventProblem:      events.firstProblem,
		EventLatencyMs:         percentiles(events.latencies),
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

// failures are the reasons the bets fail a run beyond their budgets: an
// answer of the scenario that never came.
func (o betsOutcome) failures() []string {
	var failures []string
	for _, code := range codesOfTheScenario {
		if o.Answers[code] == 0 {
			failures = append(failures, fmt.Sprintf("no bet was answered %s: the scenario did not reach that rule", code))
		}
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

// percentiles returns the median, the 95th and the 99th percentile and the
// worst of the durations, in milliseconds. A percentile is the smallest
// duration that at least that share of the calls did not exceed.
func percentiles(durations []time.Duration) latency {
	if len(durations) == 0 {
		return latency{}
	}
	sorted := slices.Clone(durations)
	slices.Sort(sorted)

	at := func(percent int) float64 {
		// The rank of the percentile, rounded up, counted from 1.
		rank := (len(sorted)*percent + 99) / 100
		return milliseconds(sorted[rank-1])
	}
	return latency{P50: at(50), P95: at(95), P99: at(99), Worst: milliseconds(sorted[len(sorted)-1])}
}

func milliseconds(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
