package load

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

const (
	// playerDrain is how long the last events of the players and the
	// projection of wallet-service are waited for once the load has ended.
	playerDrain = 30 * time.Second
	// limitPercent and repeatLimitPercent are the shares of the changes of
	// limits, in percent: a daily limit of dailyLimit, or the limit the
	// player has, sent again; the rest takes the limit away.
	limitPercent       = 30
	repeatLimitPercent = 5
	dailyLimit         = "150"
)

// signinRoute is the route of BFF a player signs in through.
const signinRoute = "/signin"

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

// newMeRun returns the /me traffic of a run: its players, its erasers and
// others other players. token marks their personal data, runName is the
// domain of their email.
func newMeRun(url string, client *http.Client, r *realm, brand uuid.UUID, token, runName string, tally *betTally, others int) *meRun {
	m := &meRun{
		url: url, client: client, realm: r, brand: brand, token: token, runName: runName, tally: tally,
		key:     func() string { return uuid.Must(uuid.NewV7()).String() },
		pause:   retryPause,
		retries: map[string]int{},
	}
	state := func(i int) *meState {
		return &meState{
			currency: profile.ScenarioCurrencies[i%len(profile.ScenarioCurrencies)],
			fullName: personalName(token, i),
			email:    personalEmail(token, i, runName),
			document: personalDocument(token, i),
		}
	}
	for i := range profile.PlayerCount {
		m.players = append(m.players, state(i))
	}
	for i := range profile.EraserCount {
		m.erasers = append(m.erasers, state(profile.PlayerCount+i))
	}
	for i := range others {
		m.others = append(m.others, state(profile.PlayerCount+profile.EraserCount+i))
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

// signUp signs every player of the run up through BFF, then checks that a
// wrong password and an unknown email get the same refusal.
func (m *meRun) signUp(ctx context.Context) error {
	for _, s := range slices.Concat(m.players, m.erasers, m.others) {
		if err := m.signUpOne(ctx, s); err != nil {
			return err
		}
	}
	return m.refusedAlike(ctx)
}

// signUpOne signs one player up: POST /signup with an Idempotency-Key, its
// profile and a password, which gives it its player_id, a UUID v7; the realm
// must then hold its login and nothing personal; it signs in through POST
// /signin by its email, which must give a token of its player_id and a
// refresh token; and it submits its document. The sign-up is one version of
// the player in player.events, the document none.
func (m *meRun) signUpOne(ctx context.Context, s *meState) error {
	password, err := newPassword()
	if err != nil {
		return err
	}
	// A repeat after a 503 keeps the Idempotency-Key: it finishes the
	// registration the first one started.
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
	return nil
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
// one sign-in of the player rate under the load: its time is measured, and a
// failure is an error of the run.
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
		return fmt.Errorf("POST /signin refused a wrong password with %d and an unknown email with %d, or with other bodies: want the same 401",
			wrongStatus, unknownStatus)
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
	if !m.setLimit(ctx, s, limit) {
		return
	}
	m.readProfile(ctx, reader)
}

// setLimit sends the limit of the player through PUT /me/limits: the answer
// has to hold it back, and a limit in force is no change — no version and no
// event. It reports whether the run goes on.
func (m *meRun) setLimit(ctx context.Context, s *meState, limit string) bool {
	status, answer, err := m.send(ctx, http.MethodPut, "/me/limits", s.id, map[string]string{"daily_stake": limit})
	switch {
	case ctx.Err() != nil:
		return false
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
			return true
		}
		m.mu.Lock()
		m.limitsSet++
		if !sameLimit(s.limit, limit) {
			s.limit = limit
			s.version++
			m.limitChanges++
		}
		m.mu.Unlock()
	}
	return true
}

// readProfile reads GET /me of the player, which must give the profile the
// harness registered.
func (m *meRun) readProfile(ctx context.Context, reader *meState) {
	status, answer, err := m.send(ctx, http.MethodGet, "/me", reader.id, nil)
	switch {
	case ctx.Err() != nil:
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

// send sends one request to BFF as the player, with its body when given,
// and notes how long it took: a /me request among the /me latencies, POST
// /signin among the sign-in's. The body is never quoted in an error.
func (m *meRun) send(ctx context.Context, method, path string, player uuid.UUID, body any) (int, []byte, error) {
	return m.sendWith(ctx, method, path, player, body, nil)
}

// sendWith is send with the headers given besides.
func (m *meRun) sendWith(ctx context.Context, method, path string, player uuid.UUID, body any, headers map[string]string) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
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
	answer, err := io.ReadAll(io.LimitReader(response.Body, harness.MaxAnswerBytes))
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

// judge waits, for playerDrain at most, until every version the harness
// caused is in player.events and the projection of wallet-service holds
// them, and measures what came.
func (m *meRun) judge(ctx context.Context, watch *playerWatch, pool *pgxpool.Pool) (measure.PlayerMeasured, error) {
	expected := m.expected()
	var measured measure.PlayerMeasured
	var readErr error
	err := harness.Until(ctx, playerDrain, func() bool {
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
	if errors.Is(err, harness.ErrInterrupted) {
		return measured, err
	}
	measured.RefreshRetries = m.realm.refreshRetries()
	m.mu.Lock()
	defer m.mu.Unlock()
	measured.Registered = len(expected)
	measured.Erased, measured.LimitsSet, measured.LimitChanges, measured.Reads = m.erased, m.limitsSet, m.limitChanges, m.reads
	measured.LatencyMs = measure.Percentiles(m.latencies)
	measured.SignIns, measured.SigninLatencyMs = len(m.signInTimes), measure.Percentiles(m.signInTimes)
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
