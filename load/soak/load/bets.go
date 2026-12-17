package load

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// The bets of a run. The line comes from the chain: feed-simulator
// publishes the odds, line-service makes the line of them, and the harness
// places its bets against the line it has read from line.odds itself. The
// bets, the reads and the top-ups go through BFF as REST, with the tokens
// of the players of the run. The players register in player-service through
// BFF, which publishes them to player.events: the harness writes no event
// of its own. It places bets at the rate of the profile and reads balances
// and bets beside them; a run is a brand of its own, an organization of the
// realm, with its players.
//
// The scenario makes every rule of PlaceBet answer, but LINE_STALE: a copy
// of the line that falls five seconds behind its topic is a failure of the
// stand, not something a healthy one shows. That code is proved by the
// tests of the scenarios (internal/wallet/app).
const (
	// betWorkers is the most PlaceBet calls in flight at once. A tick that
	// finds them all busy places no bet, and is counted as dropped.
	betWorkers = 32
	// topUp is what a player gets at the start and whenever a bet is
	// refused for its money.
	topUp = "300"
	// poorTopUp is what one player in poorPlayers gets at the start.
	poorTopUp   = "5"
	poorPlayers = 10
	// strangerCount is the number of players of the run that never
	// register: a bet of one is refused with PLAYER_BLOCKED, as one of an
	// erased player is.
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
	// Of the bets: with refuse_higher_odds, half of them asking for odds a
	// step below the line, as if the odds rose after the client read them:
	// those are refused ODDS_CHANGED, which without the flag would be taken.
	refuseHigherPercent = 10
)

// oddsStep is what a bet that asks for odds above the line adds to them.
var oddsStep = decimal.New(5, -2)

// oddsOfTheUnknown are the odds a bet names on a selection the service does
// not know: it is refused for the market, whatever they are.
const oddsOfTheUnknown = "1.85"

// playerState is a player of the bets: its id and its one currency.
type playerState struct {
	id       uuid.UUID
	currency string
}

// betLoad is the bets of one run.
type betLoad struct {
	api   walletv1.WalletServiceClient
	brand uuid.UUID
	Tally *betTally
	// line is the harness's view of line.odds: the line a bet is placed
	// against, with its odds, its version and its status.
	line *measure.LineWatch

	// strangers are players the service is never told of.
	strangers []uuid.UUID
	// wallet and probes are set when the bets go through BFF: the REST
	// client counts the 429 no player of the scenario should get, and the
	// probes ask for the other answers of access.
	wallet *restWallet
	probes *probes
	// me registers the players in player-service, sets their limits, reads
	// their profiles and erases the erasers; nil without BFF. pool is the
	// harness's own pool, where the erasures are waited for.
	me   *meRun
	pool *pgxpool.Pool

	// mu guards the players, which every bet reads.
	mu      sync.Mutex
	players []playerState
}

// newBetLoad returns the bets of a run of the players with the given ids.
func newBetLoad(api walletv1.WalletServiceClient, brand uuid.UUID, line *measure.LineWatch, tally *betTally, players, strangers []uuid.UUID) *betLoad {
	l := &betLoad{api: api, brand: brand, Tally: tally, line: line, strangers: strangers}
	l.players = make([]playerState, len(players))
	for i, id := range players {
		l.players[i] = playerState{id: id, currency: profile.ScenarioCurrencies[i%len(profile.ScenarioCurrencies)]}
	}
	return l
}

// seed gives every player and eraser, signed up by then, its money. The line
// is not seeded: it is the one line-service writes.
func (l *betLoad) seed(ctx context.Context) error {
	if l.me != nil {
		for _, eraser := range l.me.erasers {
			if err := l.deposit(ctx, playerState{id: eraser.id, currency: eraser.currency}, topUp); err != nil {
				return err
			}
		}
	}
	for i := range l.players {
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

// run places bets, reads balances and bets, and sets the limits of the
// players and reads their profiles at the rates of the profile for length,
// or until ctx is cancelled; halfway through, the erasers erase themselves.
// It returns once every call it started has ended.
//
// The length ends the ticks, not the calls: a call started in the last
// moment runs under ctx and its own harness.HangAfter, and is answered or
// fails on its own. Under a context that ended with the length, such a call
// would fail at once with the deadline of the run, which is no fault of the
// service.
func (l *betLoad) run(ctx context.Context, p profile.Profile, length time.Duration) {
	ticking, stop := context.WithTimeout(ctx, length)
	defer stop()
	var group sync.WaitGroup
	group.Go(func() { l.placeBets(ctx, ticking, p.BetRate) })
	group.Go(func() { every(ticking, p.ReadRate, func() { l.read(ctx) }) })
	if l.me != nil {
		group.Go(func() { every(ticking, p.PlayerRate, func() { l.me.tick(ctx) }) })
		group.Go(func() { l.me.eraseHalfway(ctx, ticking, length/2, l, l.pool) })
	}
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
			l.Tally.drop()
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
		l.Tally.compare(req, first, again)
	case roll < repeatPercent:
		// Which of the two inserts the key first is chance: either may be
		// the one that waits for the other and is answered ABORTED.
		var first, again placed
		var group sync.WaitGroup
		group.Go(func() { first = l.place(ctx, req, racedFirstCall) })
		group.Go(func() { again = l.place(ctx, req, racedRepeatCall) })
		group.Wait()
		l.Tally.compare(req, first, again)
	default:
		l.place(ctx, req, firstCall)
	}
	if code := l.Tally.codeOf(req); code == walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS.String() && player != nil {
		if err := l.deposit(ctx, *player, topUp); err != nil {
			l.Tally.fail("Deposit", err)
		}
	}
}

// place makes one PlaceBet call within harness.HangAfter and notes it.
func (l *betLoad) place(ctx context.Context, req *walletv1.PlaceBetRequest, which call) placed {
	callCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	started := time.Now()
	response, err := l.api.PlaceBet(callCtx, req)
	answered := time.Now()
	if ctx.Err() != nil {
		// The run is over: a call it cut off says nothing of the service.
		return placed{err: ctx.Err()}
	}
	l.Tally.called(req, response, err, which, answered.Sub(started), answered)
	return placed{response: response, err: err}
}

// nextBet makes the next bet of the scenario: a player of the run and a
// selection of the line as the harness last read it, with its odds and their
// version, and a stake within the bounds; now and then one made to be
// refused. player is nil for a player the service does not
// know; a selection the line no longer has leaves the request without one,
// and the bet is answered MARKET_SUSPENDED.
func (l *betLoad) nextBet() (*walletv1.PlaceBetRequest, *playerState) {
	selection, found := l.line.Pick()
	if !found {
		// A line with nothing in it: the bet goes out on a selection nobody
		// knows and is answered MARKET_SUSPENDED, as a bet on one the line
		// has forgotten is.
		selection = measure.LineState{Selection: uuid.Must(uuid.NewV7()).String(), Odds: oddsOfTheUnknown, Version: 1}
	}
	l.mu.Lock()
	player := l.players[rand.IntN(len(l.players))]
	l.mu.Unlock()

	req := &walletv1.PlaceBetRequest{
		BrandId:        l.brand.String(),
		PlayerId:       player.id.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(),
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
		req.Selections[0].SelectionId = uuid.Must(uuid.NewV7()).String()
	case roll < oddsAbovePercent+outOfBoundsPercent+2*unknownPercent:
		req.PlayerId, known = l.stranger(), nil
	case roll < oddsAbovePercent+outOfBoundsPercent+2*unknownPercent+refuseHigherPercent:
		req.RefuseHigherOdds = true
		if rand.IntN(2) == 0 {
			req.Selections[0].Odds = belowTheLine(selection.Odds)
		}
	}
	return req, known
}

// belowTheLine returns odds a step below the ones given, as a decimal string
// with two places, when they stay above 1: the line offers more, which a bet
// with refuse_higher_odds refuses. Other odds are passed on as they came.
func belowTheLine(odds string) string {
	value, err := decimal.NewFromString(odds)
	if err != nil || value.Sub(oddsStep).LessThanOrEqual(decimal.NewFromInt(1)) {
		return odds
	}
	return value.Sub(oddsStep).StringFixed(2)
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

// stranger returns a player the service does not know: one of the run that
// was never published, whose token BFF takes; without BFF any new id.
func (l *betLoad) stranger() string {
	if len(l.strangers) == 0 {
		return uuid.Must(uuid.NewV7()).String()
	}
	return pick(l.strangers).String()
}

func pick[T any](from []T) T {
	return from[rand.IntN(len(from))]
}

// read reads a balance or, every second time, a bet the run has placed.
func (l *betLoad) read(ctx context.Context) {
	callCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	l.mu.Lock()
	player := l.players[rand.IntN(len(l.players))]
	l.mu.Unlock()

	var err error
	method := "GetBalance"
	started := time.Now()
	if betID, found := l.Tally.someBet(); found && rand.IntN(2) == 0 {
		method = "GetBet " + betID
		_, err = l.api.GetBet(callCtx, &walletv1.GetBetRequest{BrandId: l.brand.String(), BetId: betID})
	} else {
		_, err = l.api.GetBalance(callCtx, &walletv1.GetBalanceRequest{BrandId: l.brand.String(), PlayerId: player.id.String(), Currency: player.currency})
	}
	if ctx.Err() != nil {
		return
	}
	l.Tally.read()
	if err != nil {
		l.Tally.fail(fmt.Sprintf("%s after %s", method, time.Since(started).Round(time.Millisecond)), err)
	}
}

// deposit tops the player up in its currency, under a new key: every
// deposit moves money and has its BalanceChanged.
func (l *betLoad) deposit(ctx context.Context, player playerState, amount string) error {
	callCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	_, err := l.api.Deposit(callCtx, &walletv1.DepositRequest{
		BrandId: l.brand.String(), PlayerId: player.id.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(), Amount: amount, Currency: player.currency,
	})
	if err != nil {
		return fmt.Errorf("deposit of the harness: %w", err)
	}
	l.Tally.deposited()
	return nil
}
