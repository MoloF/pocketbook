package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// player-service in a run (RM-0010). The harness no longer writes
// player.events itself (DEC-100112 is over): the players of the run sign up
// through BFF, POST /signup and POST /me/kyc, with markers of the run in
// their name, their email and the number of their document, and
// player-service publishes them; they sign in by their email through POST
// /signin and renew their tokens through POST /token/refresh (PR-100308).
// At the rate of the players the harness sets daily limits, reads profiles
// and signs a player in; halfway through the load five players of their own
// erase themselves with DELETE /me. The harness reads
// player.events to see every version it caused, and at the end compares the
// projection of wallet-service with what it did. The canary then searches
// everything the run wrote for the markers (canary.go, DEC-100143).

const (
	playerProcess = "player-service"
	// playerStartTimeout is how long player-service may take to answer its
	// first /healthz.
	playerStartTimeout = 15 * time.Second
	// eraserCount is the number of players that erase themselves halfway
	// through the load. They hold no connection to realtime-service.
	eraserCount = 5
	// playerDrain is how long the last events of the players and the
	// projection of wallet-service are waited for once the load has ended.
	playerDrain = 30 * time.Second
	// tombstoneWait is how long the projection of wallet-service may take
	// to hold the tombstone of an erased player.
	tombstoneWait = 30 * time.Second
	// playersEventTopic is the topic of the players (MEC-KAFKA).
	playersEventTopic = "player.events"
	// limitPercent and repeatLimitPercent are the shares of the changes of
	// limits, in percent: a daily limit of dailyLimit, or the limit the
	// player has, sent again; the rest takes the limit away.
	limitPercent       = 30
	repeatLimitPercent = 5
	dailyLimit         = "150"
	// eraserStake is the stake of the bets of the erasers.
	eraserStake = "5"
)

// The secrets of player-service and of the realm, to the harness from make:
// the connection string and the two secrets of the keys, which only
// player-service is given, and the secret of the service account of BFF in
// the realm, which only BFF is given.
const (
	playerDSNVariable         = "PLAYER_POSTGRES_DSN"
	playerMasterKeyVariable   = "PLAYER_MASTER_KEY"
	playerIndexKeyVariable    = "PLAYER_BLIND_INDEX_KEY"
	realmAdminSecretVariable  = "KEYCLOAK_BFF_ADMIN_CLIENT_SECRET"
	realmSigninSecretVariable = "KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET"
	realmStaffSecretVariable  = "KEYCLOAK_BFF_STAFF_CLIENT_SECRET"
)

// playerPool is the name the pool of player-service is reported under.
const playerPool = "player"

// startPlayer starts player-service and waits for its /healthz. On an error
// nothing of it is left running.
func startPlayer(ctx context.Context, cfg config, client *http.Client, logPath string, logger *log.Logger) (*child, string, error) {
	adminURL, err := localURL(cfg.PlayerAddr)
	if err != nil {
		return nil, "", err
	}
	if answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, "", fmt.Errorf("something already answers at %s: stop the %s running there", adminURL, playerProcess)
	}
	started, err := startChild(logPath, stopGrace, playerEnv(cfg), cfg.PlayerPath)
	if err != nil {
		return nil, "", err
	}
	if err := waitReady(ctx, client, started, playerProcess, adminURL+"/healthz", playerStartTimeout); err != nil {
		started.halt()
		return nil, "", fmt.Errorf("%w; its log is %s", err, logPath)
	}
	logger.Printf("player-service is up on %s and %s, its log is %s", cfg.PlayerAddr, cfg.PlayerGRPCAddr, logPath)
	return started, adminURL + "/metrics", nil
}

// playerEnv is the environment of player-service: that of the harness
// without any secret but its own three, and with its own variables set.
func playerEnv(cfg config) []string {
	return append(withoutVariables(os.Environ(), secretVariables...),
		"PLAYER_ADMIN_ADDR="+cfg.PlayerAddr,
		"PLAYER_GRPC_ADDR="+cfg.PlayerGRPCAddr,
		"PLAYER_KAFKA_BROKERS="+cfg.KafkaBroker,
		"PLAYER_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		playerDSNVariable+"="+cfg.PlayerDSN,
		playerMasterKeyVariable+"="+cfg.PlayerMasterKey,
		playerIndexKeyVariable+"="+cfg.PlayerIndexKey,
	)
}

// playerScraped is what one reading of the /metrics of player-service says.
type playerScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	Goroutines     float64
	// HeapInuseBytes and HeapAllocBytes are the heap of the Go runtime: the
	// spans in use and the bytes of live and not yet collected objects. A
	// heap that stands while the RSS climbs is the runtime and its pages,
	// not objects the service keeps.
	HeapInuseBytes float64
	HeapAllocBytes float64
	WatchdogStalls float64
	// OutboxAge is outbox_oldest_age_seconds of its relay.
	OutboxAge float64
	// The one pool of the service: in use, its size, and how long its
	// acquires waited in all since the start.
	PoolAcquired    float64
	PoolMax         float64
	PoolWaitSeconds float64
}

// scrapePlayer reads the state of player-service from its /metrics.
func scrapePlayer(ctx context.Context, client *http.Client, metricsURL string) (playerScraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return playerScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parsePlayerMetrics(response.Body)
}

// parsePlayerMetrics takes what the harness follows of player-service out of
// a response in the Prometheus text format. Every gauge must be there.
func parsePlayerMetrics(body io.Reader) (playerScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return playerScraped{}, err
	}
	var state playerScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_goroutines", &state.Goroutines},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_memstats_heap_alloc_bytes", &state.HeapAllocBytes},
		{"outbox_oldest_age_seconds", &state.OutboxAge},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return playerScraped{}, err
		}
	}
	if state.PoolAcquired, err = labeledGauge(families, "db_pool_acquired_connections", "pool", playerPool); err != nil {
		return playerScraped{}, err
	}
	if state.PoolMax, err = labeledGauge(families, "db_pool_max_connections", "pool", playerPool); err != nil {
		return playerScraped{}, err
	}
	if state.PoolWaitSeconds, err = labeledCounter(families, "db_pool_acquire_wait_seconds_total", "pool", playerPool); err != nil {
		return playerScraped{}, err
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}

// meState is what the harness knows of a player it registered: the version
// of the player its own calls have brought it to, the limit in force, and
// the values of its profile, which GET /me must give back.
type meState struct {
	id       uuid.UUID
	currency string
	fullName string
	email    string
	document string
	limit    string
	version  int64
	erased   bool
}

// meRun is the traffic of /me of a run: the registrations, the limits, the
// reads and the erasures, through BFF with the tokens of the players.
type meRun struct {
	url    string
	client *http.Client
	realm  *realm
	brand  uuid.UUID
	// key makes the Idempotency-Key of a sign-up, and pause the wait before
	// a repeat (retryPause); a test sets its own.
	key   func() string
	pause func(repeat int) time.Duration
	// token is the marker of the run: every personal value of the run holds
	// it. It is never printed or written by the harness.
	token string
	// runName names the run, the domain of the emails of its players.
	runName string
	// tally takes the errors of /me, with those of the bets.
	tally *betTally

	mu      sync.Mutex
	players []*meState // the players of the bets, in the order of the realm
	erasers []*meState
	// others are the players of the run that neither bet nor erase: the
	// noisy one, the users k6 reads the catalog as and the probe of
	// realtime-service. They sign up and sign in as the others do.
	others []*meState
	// The calls of /me that ended with their answers, and how long each
	// took; signInTimes those of POST /signin.
	latencies    []time.Duration
	signInTimes  []time.Duration
	limitsSet    int
	limitChanges int
	reads        int
	erased       int
	// retries are the repeats of a sign-up, an erasure or a sign-in BFF
	// answered 503, by route: a client repeats them, and the repeat
	// finishes them.
	retries map[string]int
	// failures are the reasons the players fail the run beyond their
	// budgets: an erasure that did not take.
	failures []string
}

// newMeRun returns the traffic of /me of the players and erasers of a run,
// and of others other players, with the token as the marker of their
// personal data and runName as the domain of their email.
func newMeRun(url string, client *http.Client, r *realm, brand uuid.UUID, token, runName string, tally *betTally, others int) *meRun {
	m := &meRun{
		url: url, client: client, realm: r, brand: brand, token: token, runName: runName, tally: tally,
		key:     func() string { return uuid.Must(uuid.NewV7()).String() },
		pause:   retryPause,
		retries: map[string]int{},
	}
	state := func(i int) *meState {
		return &meState{
			currency: scenarioCurrencies[i%len(scenarioCurrencies)],
			fullName: personalName(token, i),
			email:    personalEmail(token, i, runName),
			document: personalDocument(token, i),
		}
	}
	for i := range playerCount {
		m.players = append(m.players, state(i))
	}
	for i := range eraserCount {
		m.erasers = append(m.erasers, state(playerCount+i))
	}
	for i := range others {
		m.others = append(m.others, state(playerCount+eraserCount+i))
	}
	return m
}

// otherIDs are the player_ids of the other players, in their order.
func (m *meRun) otherIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, len(m.others))
	for i, s := range m.others {
		ids[i] = s.id.String()
	}
	return ids
}

// registered is how many players the run signs up.
func (m *meRun) registered() int {
	return len(m.players) + len(m.erasers) + len(m.others)
}

// playerIDs are the player_ids of the players of the bets, which BFF gave
// them at their sign-up.
func (m *meRun) playerIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, len(m.players))
	for i, s := range m.players {
		ids[i] = s.id.String()
	}
	return ids
}

// The personal values of the i-th player of a run. Each holds the marker of
// the run, which the canary searches for.
func personalName(token string, i int) string {
	return "Canary " + token + "n" + strconv.Itoa(i)
}

func personalEmail(token string, i int, runName string) string {
	return token + "e" + strconv.Itoa(i) + "@" + runName + ".test"
}

func personalDocument(token string, i int) string {
	return token + "d" + strconv.Itoa(i)
}

// profileAnswer is the body of the answers of POST /signup and GET /me.
type profileAnswer struct {
	Profile struct {
		PlayerID string `json:"player_id"`
		FullName string `json:"full_name"`
		Email    string `json:"email"`
		Currency string `json:"currency"`
		Limits   struct {
			DailyStake string `json:"daily_stake"`
		} `json:"limits"`
	} `json:"profile"`
}

// signUp signs every player of the run up through BFF (PR-100303,
// PR-100308): POST /signup with an Idempotency-Key, its profile and a
// password, which gives it its player_id, a UUID v7; the realm must then
// hold its login and nothing personal; it signs in through POST /signin by
// its email, which must give a token of its player_id and a refresh token;
// and it submits its document. The sign-up is one version of the player in
// player.events, the document none. Last, a wrong password and an unknown
// email must get the same refusal.
func (m *meRun) signUp(ctx context.Context) error {
	for _, s := range slices.Concat(m.players, m.erasers, m.others) {
		password, err := newPassword()
		if err != nil {
			return err
		}
		// A repeat after a 503 keeps the Idempotency-Key: it finishes the
		// registration the first one started (PR-100308).
		status, answer, err := m.sendRetried(ctx, http.MethodPost, "/signup", uuid.Nil, map[string]string{
			"brand_id": m.brand.String(), "full_name": s.fullName, "email": s.email, "currency": s.currency, "password": password,
		}, map[string]string{"Idempotency-Key": m.key()})
		if err != nil {
			return fmt.Errorf("POST /signup: %w", err)
		}
		if status != http.StatusCreated {
			return fmt.Errorf("POST /signup: status %d, want 201", status)
		}
		var signedUp profileAnswer
		if err := json.Unmarshal(answer, &signedUp); err != nil {
			return errors.New("POST /signup: the answer is not a profile")
		}
		id, err := uuid.Parse(signedUp.Profile.PlayerID)
		if err != nil || id.Version() != 7 {
			return fmt.Errorf("POST /signup gave the player_id %q, want a UUID v7", signedUp.Profile.PlayerID)
		}
		m.mu.Lock()
		s.id = id
		m.mu.Unlock()
		if err := m.sameProfile(answer, s); err != nil {
			return fmt.Errorf("POST /signup of the player %s: %w", s.id, err)
		}
		if err := m.realm.addPlayer(ctx, id.String()); err != nil {
			return err
		}
		if err := m.signInByEmail(ctx, s, password); err != nil {
			return fmt.Errorf("POST /signin of the player %s: %w", s.id, err)
		}
		status, _, err = m.send(ctx, http.MethodPost, "/me/kyc", s.id, map[string]string{"document_number": s.document})
		if err != nil {
			return fmt.Errorf("POST /me/kyc of the player %s: %w", s.id, err)
		}
		if status != http.StatusOK {
			return fmt.Errorf("POST /me/kyc of the player %s: status %d, want 200", s.id, status)
		}
		m.mu.Lock()
		s.version = 1
		m.mu.Unlock()
	}
	return m.refusedAlike(ctx)
}

// signInByEmail signs the player in through BFF by its email: the access
// token must be one of its player_id, with a refresh token that lives
// longer. The realm keeps them, and BFF renews them. The tokens are read,
// never printed. BFF answers 503 when its Keycloak call does not fit
// BFF_KEYCLOAK_TIMEOUT, the wait for one of its two connections included, or
// when its limit on token-free routes is full; a client repeats the sign-in
// then.
func (m *meRun) signInByEmail(ctx context.Context, s *meState, password string) error {
	status, answer, err := m.sendRetried(ctx, http.MethodPost, signinRoute, uuid.Nil, map[string]string{
		"brand_id": m.brand.String(), "email": s.email, "password": password,
	}, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("status %d, want 200", status)
	}
	var token tokenAnswer
	if err := json.Unmarshal(answer, &token); err != nil {
		return errors.New("the answer is no token")
	}
	if token.RefreshToken == "" || token.RefreshExpiresIn <= token.ExpiresIn {
		return errors.New("the answer holds no refresh token that outlives the access token")
	}
	if err := isTokenOf(token.AccessToken, s.id); err != nil {
		return err
	}
	m.realm.keepPlayer(s.id.String(), s.email, password, token)
	return nil
}

// signinRoute is the route of BFF a player signs in through.
const signinRoute = "/signin"

// isTokenOf checks that the access token is one of the player: its sub is
// the player_id.
func isTokenOf(accessToken string, player uuid.UUID) error {
	parts := strings.Split(accessToken, ".")
	if len(parts) != 3 {
		return errors.New("the answer is no token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	var claims struct {
		Sub string `json:"sub"`
	}
	if err != nil || json.Unmarshal(payload, &claims) != nil || claims.Sub != player.String() {
		return errors.New("the token is not one of the player")
	}
	return nil
}

// signInOne signs a random player of the bets in by its email through BFF,
// one sign-in of the rate of the players under the load: its time is
// measured, and a failure is an error of the run.
func (m *meRun) signInOne(ctx context.Context) {
	m.mu.Lock()
	s := m.players[rand.IntN(len(m.players))]
	m.mu.Unlock()
	email, password := m.realm.credentials(s.id.String())
	if email == "" {
		return
	}
	if err := m.signInByEmail(ctx, s, password); err != nil && ctx.Err() == nil {
		m.tally.fail("POST "+signinRoute, err)
	}
}

// refusedAlike checks that BFF refuses a wrong password of a player and an
// email of nobody with the same answer: it tells nothing of which.
func (m *meRun) refusedAlike(ctx context.Context) error {
	refusal := func(email string) (int, []byte, error) {
		return m.sendRetried(ctx, http.MethodPost, signinRoute, uuid.Nil, map[string]string{
			"brand_id": m.brand.String(), "email": email, "password": "not-the-password",
		}, nil)
	}
	wrongStatus, wrong, err := refusal(m.players[0].email)
	if err != nil {
		return err
	}
	unknownStatus, unknown, err := refusal("nobody@" + m.runName + ".test")
	if err != nil {
		return err
	}
	if wrongStatus != http.StatusUnauthorized || unknownStatus != wrongStatus || !bytes.Equal(wrong, unknown) {
		return fmt.Errorf("POST /signin refused a wrong password with %d and an unknown email with %d, or with other bodies: want the same 401", wrongStatus, unknownStatus)
	}
	return nil
}

// sameProfile checks that an answer of /me is the profile of the player as
// the harness registered it. The values are compared, never printed.
func (m *meRun) sameProfile(answer []byte, s *meState) error {
	var got profileAnswer
	if err := json.Unmarshal(answer, &got); err != nil {
		return errors.New("the answer is not a profile")
	}
	p := got.Profile
	m.mu.Lock()
	limit := s.limit
	m.mu.Unlock()
	if p.PlayerID != s.id.String() || p.FullName != s.fullName || p.Email != s.email || p.Currency != s.currency || !sameLimit(p.Limits.DailyStake, limit) {
		return errors.New("the profile in the answer is not the one the player registered")
	}
	return nil
}

// tick sets the daily limit of a player and reads the profile of another:
// one state of the players of the profile rate.
func (m *meRun) tick(ctx context.Context) {
	m.mu.Lock()
	s := m.players[rand.IntN(len(m.players))]
	limit := ""
	switch roll := rand.IntN(100); {
	case roll < repeatLimitPercent:
		limit = s.limit
	case roll < repeatLimitPercent+limitPercent:
		limit = dailyLimit
	}
	reader := m.players[rand.IntN(len(m.players))]
	m.mu.Unlock()
	m.signInOne(ctx)

	status, answer, err := m.send(ctx, http.MethodPut, "/me/limits", s.id, map[string]string{"daily_stake": limit})
	switch {
	case ctx.Err() != nil:
		return
	case err != nil:
		m.tally.fail("PUT /me/limits", err)
	case status != http.StatusOK:
		m.tally.fail("PUT /me/limits", fmt.Errorf("status %d, want 200", status))
	default:
		var got struct {
			Limits struct {
				DailyStake string `json:"daily_stake"`
			} `json:"limits"`
		}
		if err := json.Unmarshal(answer, &got); err != nil || !sameLimit(got.Limits.DailyStake, limit) {
			m.tally.fail("PUT /me/limits", errors.New("the answer does not hold the limit sent"))
			break
		}
		m.mu.Lock()
		m.limitsSet++
		if !sameLimit(s.limit, limit) {
			// A limit in force is no change: no version and no event.
			s.limit = limit
			s.version++
			m.limitChanges++
		}
		m.mu.Unlock()
	}

	status, answer, err = m.send(ctx, http.MethodGet, "/me", reader.id, nil)
	switch {
	case ctx.Err() != nil:
		return
	case err != nil:
		m.tally.fail("GET /me", err)
	case status != http.StatusOK:
		m.tally.fail("GET /me", fmt.Errorf("status %d, want 200", status))
	default:
		if err := m.sameProfile(answer, reader); err != nil {
			m.tally.fail("GET /me", err)
			return
		}
		m.mu.Lock()
		m.reads++
		m.mu.Unlock()
	}
}

// sameLimit compares two limits as amounts: "150" and "150.00" are one
// limit, and empty is none.
func sameLimit(a, b string) bool {
	if a == "" || b == "" {
		return a == b
	}
	x, errA := decimal.NewFromString(a)
	y, errB := decimal.NewFromString(b)
	return errA == nil && errB == nil && x.Equal(y)
}

// eraseHalfway waits for half of the load and then erases the erasers, one
// after another. bets places their bets, pool reads the projection.
func (m *meRun) eraseHalfway(ctx, ticking context.Context, half time.Duration, bets *betLoad, pool *pgxpool.Pool) {
	timer := time.NewTimer(half)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ticking.Done():
		return
	}
	for _, s := range m.erasers {
		if ctx.Err() != nil {
			return
		}
		m.erase(ctx, s, bets, pool)
	}
}

// erase is one player erasing itself: a bet while it is a player, DELETE
// /me, its login gone from the realm, the tombstone in the projection of
// wallet-service, then a bet that is refused PLAYER_BLOCKED, a profile that
// is gone and a sign-in by its email that is refused. Keycloak has removed
// its user, so the realm forgets it.
func (m *meRun) erase(ctx context.Context, s *meState, bets *betLoad, pool *pgxpool.Pool) {
	fail := func(format string, args ...any) {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		m.failures = append(m.failures, fmt.Sprintf("the erasure of the player %s: ", s.id)+fmt.Sprintf(format, args...))
	}
	bets.place(ctx, m.eraserBet(bets, s), firstCall)

	// The token of the player leaves the renewals before DELETE /me is
	// sent, and a renewal of it in flight is waited for: BFF removes its
	// login from the realm, so a renewal beside the erasure would be
	// refused 401 (realm.beginErasure).
	m.realm.beginErasure(s.id.String())

	status, answer, err := m.sendRetried(ctx, http.MethodDelete, "/me", s.id, nil, nil)
	if m.noteErasure(s, status, answer); err != nil || status != http.StatusNoContent {
		fail("DELETE /me: status %d, %v; want 204", status, err)
		return
	}

	if err := m.realm.userGone(ctx, s.id.String()); err != nil {
		fail("after DELETE /me: %v", err)
	}
	if err := waitForTombstone(ctx, pool, s.id); err != nil {
		fail("%v", err)
		return
	}
	req := m.eraserBet(bets, s)
	bets.place(ctx, req, firstCall)
	if code := bets.tally.codeOf(req); code != walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED.String() {
		fail("a bet after the erasure was answered %q, want PLAYER_BLOCKED", code)
	}
	if status, _, err := m.send(ctx, http.MethodGet, "/me", s.id, nil); err != nil || status != http.StatusNotFound {
		fail("GET /me after the erasure: status %d, %v; want 404", status, err)
	}
	// The index of its email is gone with it: the sign-in by the email is
	// refused as an email of nobody is.
	status, _, err = m.sendRetried(ctx, http.MethodPost, signinRoute, uuid.Nil, map[string]string{
		"brand_id": m.brand.String(), "email": s.email, "password": "not-the-password",
	}, nil)
	if err != nil || status != http.StatusUnauthorized {
		fail("POST /signin by the email after the erasure: status %d, %v; want 401", status, err)
	}
	m.realm.forget(s.id.String())
}

// The repeats of a client after BFF answered 503 to a sign-up, an erasure,
// a sign-in or a renewal: retryTries in all, the first repeat after
// retryFirst, every next one after twice as long, up to retryCeiling. k6
// repeats the sign-ins and the renewals of its users by the same numbers
// (k6Args).
const (
	retryTries   = 5
	retryFirst   = 250 * time.Millisecond
	retryCeiling = 4 * time.Second
)

// retryPause is how long a client waits before its repeat-th repeat.
func retryPause(repeat int) time.Duration {
	pause := retryFirst
	for range repeat - 1 {
		pause = min(2*pause, retryCeiling)
	}
	return pause
}

// whileUnavailable sends a request through send, which reports whether BFF
// answered it 503, until BFF answers otherwise or retryTries were sent,
// waiting pause(n) before the n-th repeat and calling repeated as it sends
// one. The end of ctx ends the repeats, and a repeat never sent is never
// counted.
func whileUnavailable(ctx context.Context, pause func(repeat int) time.Duration, send func() bool, repeated func()) {
	for try := 1; send() && try < retryTries; try++ {
		timer := time.NewTimer(pause(try))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
		if ctx.Err() != nil {
			return
		}
		repeated()
	}
}

// accountNotRemoved is the code of a 503 of DELETE /me after which the
// player is erased and its login is still in the realm.
const accountNotRemoved = "ACCOUNT_NOT_REMOVED"

// sendRetried sends the request until BFF answers it with anything but 503,
// as a client repeats a request that did not finish (whileUnavailable): the
// same body and headers, the Idempotency-Key of a sign-up among them. Every
// repeat is counted under its route; the run counts a failure only by the
// last answer, which it returns.
func (m *meRun) sendRetried(ctx context.Context, method, path string, player uuid.UUID, body any, headers map[string]string) (int, []byte, error) {
	var status int
	var answer []byte
	var err error
	whileUnavailable(ctx, m.pause, func() bool {
		status, answer, err = m.sendWith(ctx, method, path, player, body, headers)
		return status == http.StatusServiceUnavailable
	}, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.retries[method+" "+path]++
	})
	return status, answer, err
}

// noteErasure notes what the last answer of DELETE /me says of the player:
// 204, erased, and one more eraser done; 503 ACCOUNT_NOT_REMOVED, erased by
// player-service with its login left in the realm, so that its tombstone is
// in player.events all the same and the projection must hold it; anything
// else, not erased.
func (m *meRun) noteErasure(s *meState, status int, answer []byte) {
	done := status == http.StatusNoContent
	if !done && (status != http.StatusServiceUnavailable || problemCode(answer) != accountNotRemoved) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s.erased = true
	s.version++
	if done {
		m.erased++
	}
}

// problemCode is the code of an error body of BFF, empty without one.
func problemCode(answer []byte) string {
	var problem struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(answer, &problem)
	return problem.Code
}

// eraserBet is a bet of an eraser on a selection of the line.
func (m *meRun) eraserBet(bets *betLoad, s *meState) *walletv1.PlaceBetRequest {
	selection, found := bets.line.pick()
	if !found {
		selection = lineState{Selection: uuid.Must(uuid.NewV7()).String(), Odds: oddsOfTheUnknown, Version: 1}
	}
	return &walletv1.PlaceBetRequest{
		BrandId:        m.brand.String(),
		PlayerId:       s.id.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(),
		Selections:     []*betv1.BetSelection{{SelectionId: selection.Selection, Odds: selection.Odds, OddsVersion: selection.Version}},
		Stake:          eraserStake,
		Currency:       s.currency,
	}
}

// waitForTombstone waits until the projection of wallet-service holds the
// player as deleted.
func waitForTombstone(ctx context.Context, pool *pgxpool.Pool, player uuid.UUID) error {
	var deleted bool
	var readErr error
	err := until(ctx, tombstoneWait, func() bool {
		readCtx, cancel := context.WithTimeout(ctx, hangAfter)
		defer cancel()
		readErr = pool.QueryRow(readCtx, `SELECT deleted_at IS NOT NULL FROM bet.player_projection WHERE player_id = $1`, player).Scan(&deleted)
		return readErr == nil && deleted
	}, func() error {
		if readErr != nil {
			return fmt.Errorf("the projection of wallet-service could not be read %s after the erasure: %w", tombstoneWait, readErr)
		}
		return fmt.Errorf("the projection of wallet-service has no tombstone %s after the erasure", tombstoneWait)
	})
	return err
}

// send sends one request to BFF as the player, with its body when given,
// and notes how long it took: a request of /me among the latencies of /me,
// POST /signin among those of the sign-in. The body is never quoted in an
// error.
func (m *meRun) send(ctx context.Context, method, path string, player uuid.UUID, body any) (int, []byte, error) {
	return m.sendWith(ctx, method, path, player, body, nil)
}

// sendWith is send with the headers given besides.
func (m *meRun) sendWith(ctx context.Context, method, path string, player uuid.UUID, body any, headers map[string]string) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(payload)
	}
	request, err := http.NewRequestWithContext(ctx, method, m.url+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if token := m.realm.accessToken(player.String()); token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	started := time.Now()
	response, err := m.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	took := time.Since(started)
	if err != nil {
		return 0, nil, err
	}
	m.mu.Lock()
	switch {
	case path == signinRoute && method == http.MethodPost:
		m.signInTimes = append(m.signInTimes, took)
	case strings.HasPrefix(path, "/me"):
		m.latencies = append(m.latencies, took)
	}
	m.mu.Unlock()
	return response.StatusCode, answer, nil
}

// expected is the last version of every player the harness's own calls
// caused, and whether it is erased.
func (m *meRun) expected() map[string]meState {
	m.mu.Lock()
	defer m.mu.Unlock()
	expected := map[string]meState{}
	for _, s := range slices.Concat(m.players, m.erasers, m.others) {
		if s.version > 0 {
			expected[s.id.String()] = *s
		}
	}
	return expected
}

// playerWatch reads player.events from the ends of its partitions as they
// were when it started, and keeps every version of every player of the brand
// of the run it read.
type playerWatch struct {
	client *kgo.Client
	brand  string

	mu sync.Mutex
	// versions has, by player, every version read and whether it said the
	// player was deleted.
	versions    map[string]map[int64]bool
	undecodable int
}

func startPlayerWatch(ctx context.Context, broker, brand string) (*playerWatch, error) {
	ends, err := endsOf(ctx, broker, playersEventTopic)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumePartitions(ends))
	if err != nil {
		return nil, fmt.Errorf("the reader of player.events: %w", err)
	}
	return &playerWatch{client: client, brand: brand, versions: map[string]map[int64]bool{}}, nil
}

// run reads until ctx is cancelled.
func (w *playerWatch) run(ctx context.Context) {
	for {
		fetches := w.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachRecord(w.note)
	}
}

func (w *playerWatch) note(record *kgo.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var event playerv1.PlayerUpdated
	if err := proto.Unmarshal(record.Value, &event); err != nil {
		w.undecodable++
		return
	}
	if event.GetEnvelope().GetBrandId() != w.brand {
		return
	}
	seen := w.versions[event.GetPlayerId()]
	if seen == nil {
		seen = map[int64]bool{}
		w.versions[event.GetPlayerId()] = seen
	}
	seen[event.GetEnvelope().GetEntityVersion()] = seen[event.GetEnvelope().GetEntityVersion()] || event.GetDeleted()
}

func (w *playerWatch) stop() {
	w.client.Close()
}

// lost counts the versions the calls of the harness caused that the reader
// has not seen, and the erasures whose version did not say deleted.
func (w *playerWatch) lost(expected map[string]meState) (expectedEvents, lost int, first string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, id := range slices.Sorted(maps.Keys(expected)) {
		s := expected[id]
		for version := int64(1); version <= s.version; version++ {
			expectedEvents++
			deleted, seen := w.versions[id][version]
			switch {
			case !seen:
				lost++
				if first == "" {
					first = fmt.Sprintf("the version %d of the player %s never reached player.events", version, id)
				}
			case s.erased && version == s.version && !deleted:
				lost++
				if first == "" {
					first = fmt.Sprintf("the version %d of the erased player %s does not say deleted", version, id)
				}
			}
		}
	}
	return expectedEvents, lost, first
}

// projectionRow is a player of the run as the projection of wallet-service
// holds it.
type projectionRow struct {
	version int64
	deleted bool
	limit   string
}

// readProjection reads the projection of the players of the brand.
func readProjection(ctx context.Context, pool *pgxpool.Pool, brand uuid.UUID) (map[string]projectionRow, error) {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	rows, err := pool.Query(ctx, `
		SELECT player_id::text, version, deleted_at IS NOT NULL, coalesce(daily_stake::text, '')
		FROM bet.player_projection WHERE brand_id = $1`, brand)
	if err != nil {
		return nil, fmt.Errorf("read the projection of the players: %w", err)
	}
	defer rows.Close()
	found := map[string]projectionRow{}
	for rows.Next() {
		var id string
		var row projectionRow
		if err := rows.Scan(&id, &row.version, &row.deleted, &row.limit); err != nil {
			return nil, err
		}
		found[id] = row
	}
	return found, rows.Err()
}

// projectionMismatches compares the projection with what the harness did:
// every player at its version, erased or not, with its limit.
func projectionMismatches(expected map[string]meState, found map[string]projectionRow) (count int, first string) {
	for _, id := range slices.Sorted(maps.Keys(expected)) {
		want := expected[id]
		got, there := found[id]
		problem := ""
		switch {
		case !there:
			problem = "is not in the projection"
		case got.version != want.version:
			problem = fmt.Sprintf("has the version %d in the projection, want %d", got.version, want.version)
		case got.deleted != want.erased:
			problem = fmt.Sprintf("is deleted %v in the projection, want %v", got.deleted, want.erased)
		case !sameLimit(got.limit, want.limit):
			problem = "has another daily limit in the projection"
		}
		if problem != "" {
			count++
			if first == "" {
				first = "the player " + id + " " + problem
			}
		}
	}
	return count, first
}

// playerMeasured is what the players of the run came to, apart from the
// process of player-service.
type playerMeasured struct {
	Registered   int     `json:"registered"`
	Erased       int     `json:"erased"`
	LimitsSet    int     `json:"limits_set"`
	LimitChanges int     `json:"limit_changes"`
	Reads        int     `json:"reads"`
	LatencyMs    latency `json:"latency_ms"`
	// SignIns are the sign-ins by an email through POST /signin, at the
	// sign-up and under the load, their repeats among them, and
	// SigninLatencyMs their time.
	SignIns         int     `json:"sign_ins"`
	SigninLatencyMs latency `json:"signin_latency_ms"`
	// SignUpRetries, EraseRetries, SigninRetries and RefreshRetries are the
	// repeats of POST /signup, DELETE /me, POST /signin and POST
	// /token/refresh after a 503, as a client repeats them: they are no
	// errors, unless the last try fails too.
	SignUpRetries  int `json:"signup_retries"`
	EraseRetries   int `json:"erase_retries"`
	SigninRetries  int `json:"signin_retries"`
	RefreshRetries int `json:"refresh_retries"`
	// EventsExpected are the versions the calls of the harness caused,
	// EventsLost those the reader of player.events did not see.
	EventsExpected       int    `json:"events_expected"`
	EventsLost           int    `json:"events_lost"`
	ProjectionMismatches int    `json:"projection_mismatches"`
	FirstProblem         string `json:"first_problem,omitempty"`
}

// judge waits, for playerDrain at most, until every version the harness
// caused is in player.events and the projection of wallet-service holds
// them, and measures what came.
func (m *meRun) judge(ctx context.Context, watch *playerWatch, pool *pgxpool.Pool) (playerMeasured, error) {
	expected := m.expected()
	var measured playerMeasured
	var readErr error
	err := until(ctx, playerDrain, func() bool {
		var firstEvent, firstRow string
		measured.EventsExpected, measured.EventsLost, firstEvent = watch.lost(expected)
		var found map[string]projectionRow
		if found, readErr = readProjection(ctx, pool, m.brand); readErr != nil {
			return false
		}
		measured.ProjectionMismatches, firstRow = projectionMismatches(expected, found)
		measured.FirstProblem = firstEvent
		if measured.FirstProblem == "" {
			measured.FirstProblem = firstRow
		}
		return measured.EventsLost == 0 && measured.ProjectionMismatches == 0
	}, func() error { return readErr })
	if errors.Is(err, errInterrupted) {
		return measured, err
	}
	measured.RefreshRetries = m.realm.refreshRetries()
	m.mu.Lock()
	defer m.mu.Unlock()
	measured.Registered = len(expected)
	measured.Erased, measured.LimitsSet, measured.LimitChanges, measured.Reads = m.erased, m.limitsSet, m.limitChanges, m.reads
	measured.LatencyMs = percentiles(m.latencies)
	measured.SignIns, measured.SigninLatencyMs = len(m.signInTimes), percentiles(m.signInTimes)
	measured.SignUpRetries, measured.EraseRetries = m.retries[http.MethodPost+" /signup"], m.retries[http.MethodDelete+" /me"]
	measured.SigninRetries = m.retries[http.MethodPost+" "+signinRoute]
	return measured, readErr
}

// playerFailures are the reasons the players fail the run beyond their
// budgets.
func (m *meRun) playerFailures() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	failures := slices.Clone(m.failures)
	if m.erased < len(m.erasers) && len(failures) == 0 {
		failures = append(failures, fmt.Sprintf("%d of the %d erasers erased themselves", m.erased, len(m.erasers)))
	}
	return failures
}

// playerOutcome is what player-service and the players of the run came to:
// its process, its outbox and its pool from the samples of the chain, the
// rest from the calls of the harness, player.events and the projection.
type playerOutcome struct {
	playerMeasured
	memoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	GoroutinesPeak        float64 `json:"goroutines_peak"`
	WatchdogStalls        float64 `json:"watchdog_stalls"`
	OutboxAgeWorstS       float64 `json:"outbox_age_worst_s"`
	PoolPeakShare         float64 `json:"pool_peak_share"`
	// PoolAcquireWaitS is how long the acquires of its pool waited for a
	// connection over the run, in seconds: the last sample less the first.
	PoolAcquireWaitS float64 `json:"pool_acquire_wait_s"`
}

// fromSamples fills in what the samples of the chain say of player-service.
func (o *playerOutcome) fromSamples(samples []chainSample, run time.Duration) error {
	var memory memoryTrack
	var goroutines []point
	first, last := -1.0, 0.0
	for _, s := range samples {
		p := s.Player
		if p == nil {
			continue
		}
		memory.add(s.At, memoryReading{rss: p.RSSBytes, footprint: p.FootprintBytes, heap: p.HeapInuseBytes})
		goroutines = append(goroutines, point{at: s.At, value: p.Goroutines})
		o.GoroutinesPeak = max(o.GoroutinesPeak, p.Goroutines)
		o.WatchdogStalls = max(o.WatchdogStalls, p.WatchdogStalls)
		o.OutboxAgeWorstS = max(o.OutboxAgeWorstS, p.OutboxAge)
		if p.PoolMax > 0 {
			o.PoolPeakShare = max(o.PoolPeakShare, p.PoolAcquired/p.PoolMax)
		}
		if first < 0 {
			first = p.PoolWaitSeconds
		}
		last = p.PoolWaitSeconds
	}
	if first >= 0 {
		o.PoolAcquireWaitS = last - first
	}
	var ok bool
	if o.memoryOutcome, ok = memory.result(run); !ok {
		return fmt.Errorf("%d samples of the memory of player-service in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	if o.GoroutinesSlopePerMin, err = goroutineSlope(goroutines, run); err != nil {
		return fmt.Errorf("player-service: %w", err)
	}
	return nil
}

// limitsSetSoFar is how many limits the players have set; zero without
// players.
func (m *meRun) limitsSetSoFar() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.limitsSet
}
