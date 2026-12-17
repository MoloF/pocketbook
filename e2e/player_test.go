package e2e

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/bff"
	walletapp "github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// playerProcess is player-service run by a test, on addresses that stay the
// same across a kill and a restart.
type playerProcess struct {
	admin, grpc, dsn string
	cmd              *exec.Cmd
	exited           <-chan struct{}
	// logs is the process's output across restarts, for the personal-data
	// canary.
	logs *processLog
}

// startPlayer starts player-service on the test database, as its own role,
// and waits for its /healthz.
func startPlayer(t *testing.T, dsn string) *playerProcess {
	t.Helper()
	p := &playerProcess{admin: freeAddr(t), grpc: freeAddr(t), dsn: dsn, logs: &processLog{}}
	p.start(t)
	return p
}

func (p *playerProcess) start(t *testing.T) {
	t.Helper()
	p.cmd, p.exited = startService(t, "player-service", runPlayerEnv, p.admin, []string{
		"PLAYER_ADMIN_ADDR=" + p.admin,
		"PLAYER_GRPC_ADDR=" + p.grpc,
		"PLAYER_POSTGRES_DSN=" + p.dsn,
		"PLAYER_KAFKA_BROKERS=" + strings.Join(theStand.KafkaBrokers(t), ","),
		"PLAYER_MASTER_KEY=master-secret-of-the-e2e-tests-0123456789",
		"PLAYER_BLIND_INDEX_KEY=index-secret-of-the-e2e-tests-0123456789",
	}, p.logs)
}

// kill ends the process with SIGKILL: nothing of it stops cleanly.
func (p *playerProcess) kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-p.exited
}

// startProjection runs wallet-service's player.events consumer on the pool
// until the test ends: the players' projection, kept as the service's
// background keeps it.
func startProjection(t *testing.T, pool *pgxpool.Pool, logger *slog.Logger) {
	t.Helper()
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	players := walletapp.NewPlayers(pool)
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.Group, cfg.Topics = theStand.KafkaBrokers(t), "wallet-player-"+uuid.Must(uuid.NewV7()).String(), []string{"player.events"}
	consumer, err := kafkax.NewConsumer(cfg, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	err = kafkax.Handle(consumer, func(ctx context.Context, event *playerv1.PlayerUpdated) error {
		_, err := players.Apply(ctx, event)
		if errors.Is(err, betting.ErrInvalidPlayer) {
			return kafkax.Permanent(err)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// testRealm is a fake Keycloak for BFF. It issues the service account's
// token; makes, finds, deletes and sets passwords for users; adds them to
// brand organizations; and signs users in by name and password, or by a
// refresh token, with the test's key. While failing is set every DELETE
// answers 500, and while failingMembers is set every membership does.
type testRealm struct {
	*httptest.Server
	key            *rsa.PrivateKey
	failing        atomic.Bool
	failingMembers atomic.Bool
	mu             sync.Mutex
	// made holds the user representations as they came; users and
	// passwords are by user id, brands by member id.
	made      []map[string]any
	users     map[string]string
	passwords map[string]string
	brands    map[string]string
	deleted   []string
	// searches counts user searches by name, which a login whose id
	// player-service recorded never needs.
	searches int
}

func newTestRealm(t *testing.T, key *rsa.PrivateKey) *testRealm {
	t.Helper()
	realm := &testRealm{key: key, users: map[string]string{}, passwords: map[string]string{}, brands: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, req *http.Request) { realm.token(t, w, req) })
	mux.HandleFunc("POST /admin/realms/pocketbook/users", realm.createUser)
	mux.HandleFunc("GET /admin/realms/pocketbook/organizations/{org}", func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte(`{"id":"` + req.PathValue("org") + `"}`))
	})
	mux.HandleFunc("PUT /admin/realms/pocketbook/users/{id}/reset-password", realm.resetPassword)
	mux.HandleFunc("POST /admin/realms/pocketbook/organizations/{org}/members", realm.addMember)
	mux.HandleFunc("GET /admin/realms/pocketbook/users", realm.findUsers)
	mux.HandleFunc("DELETE /admin/realms/pocketbook/users/{id}", realm.deleteUser)
	realm.Server = httptest.NewServer(mux)
	t.Cleanup(realm.Close)
	return realm
}

// token answers the service account with a fixed token, and a user with a
// token pair when the password, or the refresh token, matches.
func (r *testRealm) token(t *testing.T, w http.ResponseWriter, req *http.Request) {
	if err := req.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	grant := req.PostForm.Get("grant_type")
	if grant != "password" && grant != "refresh_token" {
		_, _ = w.Write([]byte(`{"access_token":"admin-token"}`))
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	refreshOf, _ := strings.CutPrefix(req.PostForm.Get("refresh_token"), "refresh-of-")
	for id, username := range r.users {
		signedIn := grant == "password" && username == req.PostForm.Get("username") && r.passwords[id] == req.PostForm.Get("password")
		if signedIn || (grant == "refresh_token" && username == refreshOf) {
			answer, _ := json.Marshal(map[string]any{
				"access_token": signToken(t, r.key, username, r.brands[id]), "token_type": "Bearer", "expires_in": 300,
				"refresh_token": "refresh-of-" + username, "refresh_expires_in": 604800,
			})
			_, _ = w.Write(answer)
			return
		}
	}
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
}

func (r *testRealm) createUser(w http.ResponseWriter, req *http.Request) {
	var user map[string]any
	if err := json.NewDecoder(req.Body).Decode(&user); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.made = append(r.made, user)
	for _, username := range r.users {
		if username == user["username"] {
			w.WriteHeader(http.StatusConflict)
			return
		}
	}
	id := uuid.Must(uuid.NewV7()).String()
	r.users[id], _ = user["username"].(string)
	if credentials, _ := user["credentials"].([]any); len(credentials) == 1 {
		r.passwords[id], _ = credentials[0].(map[string]any)["value"].(string)
	}
	w.Header().Set("Location", r.URL+"/admin/realms/pocketbook/users/"+id)
	w.WriteHeader(http.StatusCreated)
}

func (r *testRealm) resetPassword(w http.ResponseWriter, req *http.Request) {
	var credential struct {
		Value string `json:"value"`
	}
	if err := json.NewDecoder(req.Body).Decode(&credential); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.passwords[req.PathValue("id")] = credential.Value
	w.WriteHeader(http.StatusNoContent)
}

func (r *testRealm) addMember(w http.ResponseWriter, req *http.Request) {
	if r.failingMembers.Load() {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	var id string
	if err := json.NewDecoder(req.Body).Decode(&id); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.brands[id] = req.PathValue("org")
	w.WriteHeader(http.StatusCreated)
}

func (r *testRealm) findUsers(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.searches++
	found := []map[string]string{}
	for id, username := range r.users {
		if username == req.URL.Query().Get("username") {
			found = append(found, map[string]string{"id": id, "username": username})
		}
	}
	_ = json.NewEncoder(w).Encode(found)
}

func (r *testRealm) deleteUser(w http.ResponseWriter, req *http.Request) {
	if r.failing.Load() {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deleted = append(r.deleted, r.users[req.PathValue("id")])
	delete(r.users, req.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

func (r *testRealm) searchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.searches
}

// deletions are the deleted users' names.
func (r *testRealm) deletions() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.deleted...)
}

// representations are the users the realm made, as BFF sent them.
func (r *testRealm) representations() []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]map[string]any(nil), r.made...)
}

// playerChain is what a player-service test runs against: wallet-service
// with its relay and players' projection, player-service as a process, and
// BFF pointed at both and at a test realm.
type playerChain struct {
	ctx    context.Context
	pool   *pgxpool.Pool
	player *playerProcess
	realm  *testRealm
	key    *rsa.PrivateKey
	bffURL string
	// bffLog is every line BFF wrote, for the personal-data canary.
	bffLog    *processLog
	brand     uuid.UUID
	selection uuid.UUID
}

func newPlayerChain(ctx context.Context, t *testing.T) *playerChain {
	t.Helper()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	walletTopics.create(ctx, t)
	settlementTopics.create(ctx, t)
	playerTopics.create(ctx, t)
	brand, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	// wallet-service knows only another player: the test's players reach
	// its projection from player-service.
	walletAddr, pool := startWallet(ctx, t, provider, logger, brand, uuid.Must(uuid.NewV7()), selection)
	startRelay(t, pool, logger)
	startProjection(t, pool, logger)
	key := realmKey(t)
	c := &playerChain{ctx: ctx, pool: pool, brand: brand, selection: selection, realm: newTestRealm(t, key), key: key}
	c.player = startPlayer(t, theStand.DSNAs(t, pool.Config().ConnString(), "player"))
	jwks := jwksServer(t, key)
	c.bffURL, c.bffLog = startBFFWithLog(ctx, t, provider, walletAddr, jwks.URL, func(cfg *bff.Config) {
		cfg.PlayerAddr = c.player.grpc
		cfg.KeycloakAdminURL = c.realm.URL + "/admin/realms/pocketbook"
		cfg.KeycloakTokenURL = c.realm.URL + "/token"
	})
	return c
}

// call sends a request to BFF with the token, under a fresh
// Idempotency-Key.
func (c *playerChain) call(t *testing.T, token, method, path, body string) (int, string) {
	t.Helper()
	return c.callWithKey(t, token, method, path, body, uuid.Must(uuid.NewV7()).String())
}

// callWithKey sends a request to BFF with the token, under the given
// Idempotency-Key. An empty token sends no Authorization header.
func (c *playerChain) callWithKey(t *testing.T, token, method, path, body, key string) (int, string) {
	t.Helper()
	request, err := http.NewRequestWithContext(c.ctx, method, c.bffURL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	request.Header.Set("Idempotency-Key", key)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(answer)
}

// expect sends a request and fails the test on another status.
func (c *playerChain) expect(t *testing.T, token, method, path, body string, want int) string {
	t.Helper()
	status, answer := c.call(t, token, method, path, body)
	if status != want {
		t.Fatalf("%s %s: status %d, body %s; want %d", method, path, status, answer, want)
	}
	return answer
}

// signUp signs a new player up through BFF, waits until wallet-service
// knows it, and returns its player_id.
func (c *playerChain) signUp(t *testing.T, email, password string) uuid.UUID {
	t.Helper()
	answer := c.expect(t, "", http.MethodPost, "/signup", `{"brand_id":"`+c.brand.String()+`","full_name":"E2E Player","email":"`+email+`","currency":"USD","password":"`+password+`"}`, http.StatusCreated)
	var registered struct {
		Profile struct {
			PlayerID string `json:"player_id"`
		} `json:"profile"`
	}
	if err := json.Unmarshal([]byte(answer), &registered); err != nil {
		t.Fatalf("POST /signup answered %s: %v", answer, err)
	}
	playerID, err := uuid.Parse(registered.Profile.PlayerID)
	if err != nil || playerID.Version() != 7 {
		t.Fatalf("POST /signup gave the player_id %q, want a UUID v7", registered.Profile.PlayerID)
	}
	c.waitFor(t, 30*time.Second, "the projection of the registered player",
		`SELECT count(*) FROM bet.player_projection WHERE player_id = $1 AND deleted_at IS NULL`, playerID)
	return playerID
}

// signIn signs a player in through BFF by email.
func (c *playerChain) signIn(t *testing.T, email, password string) (int, string) {
	t.Helper()
	return c.call(t, "", http.MethodPost, "/signin", `{"brand_id":"`+c.brand.String()+`","email":"`+email+`","password":"`+password+`"}`)
}

// subOf is a test realm token's sub: the player_id BFF takes.
func subOf(t *testing.T, token string) string {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("not a token: %q", token)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims struct {
		Sub string `json:"sub"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatal(err)
	}
	return claims.Sub
}

// tokenOf is the access token in a POST /signin answer.
func tokenOf(t *testing.T, answer string) string {
	t.Helper()
	var token struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal([]byte(answer), &token); err != nil || token.AccessToken == "" {
		t.Fatalf("POST /signin answered %s", answer)
	}
	return token.AccessToken
}

// placeBet places a bet of 10 USD on the line's selection.
func (c *playerChain) placeBet(t *testing.T, token string) (int, string) {
	t.Helper()
	return c.call(t, token, http.MethodPost, "/bets", betBody(c.selection, "10", "USD"))
}

// waitFor polls wallet-service's database until the query counts one row.
func (c *playerChain) waitFor(t *testing.T, within time.Duration, what, query string, args ...any) {
	t.Helper()
	waitForRows(c.ctx, t, c.pool, within, 1, what, query, args...)
}

// Erasing a player touches no money. A player signs up through BFF, the
// realm getting a login named by the player_id and nothing personal; signs
// in by email, where a wrong email and a wrong password get the same 401;
// and has a bet accepted and settled once wallet-service learns the player
// from player.events. Support has no right to a profile. DELETE /me against
// a failing realm answers 503 with the player erased already; the repeat
// answers 204 and removes the login. The projection gets the tombstone: a
// new bet is refused PLAYER_BLOCKED, while the settled bet, its ledger
// entries and the tombstone stay.
func TestErase_keepsMoney(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	c := newPlayerChain(ctx, t)
	startSettler(t, c.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	settlementDSN, settlementPool := connectAs(ctx, t, c.pool, "settlement")
	startSettlement(t, settlementDSN)

	playerID := c.signUp(t, "Ann.E2E@Example.test", "the password")
	checkLoginOnly(t, c.realm, playerID)
	signedIn, answer := c.signIn(t, " ann.e2e@example.TEST ", "the password")
	if signedIn != http.StatusOK {
		t.Fatalf("POST /signin by email: status %d, body %s; want 200", signedIn, answer)
	}
	token := tokenOf(t, answer)
	wrongStatus, wrongBody := c.signIn(t, "ann.e2e@example.test", "another password")
	unknownStatus, unknownBody := c.signIn(t, "nobody@example.test", "the password")
	if wrongStatus != http.StatusUnauthorized || unknownStatus != wrongStatus || unknownBody != wrongBody {
		t.Fatalf("a wrong password: %d %s; an unknown email: %d %s; want the same 401", wrongStatus, wrongBody, unknownStatus, unknownBody)
	}
	c.expect(t, token, http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`, http.StatusOK)
	bet := betIDOf(t, c.expect(t, token, http.MethodPost, "/bets", betBody(c.selection, "10", "USD"), http.StatusCreated))
	waitForRows(ctx, t, settlementPool, 30*time.Second, 1, "the bet kept by settlement-service", `SELECT count(*) FROM settlement.bets WHERE bet_id = $1`, bet)
	match, market := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	produceEvent(ctx, t, "feed.results", match.String(), &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1},
		EventId:  match.String(), MarketId: market.String(),
		Results: []*feedv1.ResultReported_SelectionResult{{SelectionId: c.selection.String(), Outcome: commonv1.Outcome_OUTCOME_WIN}},
	})
	c.waitFor(t, 30*time.Second, "the bet settled", `SELECT count(*) FROM bet.bets WHERE id = $1 AND status = 'settled' AND payout = 18.5`, bet)

	support := signTokenAs(t, c.key, uuid.Must(uuid.NewV7()).String(), c.brand.String(), "support")
	for _, route := range []struct{ method, path, body string }{
		{http.MethodGet, "/me", ""}, {http.MethodDelete, "/me", ""}, {http.MethodPut, "/me/limits", `{"daily_stake":"1"}`},
	} {
		c.expect(t, support, route.method, route.path, route.body, http.StatusForbidden)
	}

	c.realm.failing.Store(true)
	c.expect(t, token, http.MethodDelete, "/me", "", http.StatusServiceUnavailable)
	c.expect(t, token, http.MethodGet, "/me", "", http.StatusNotFound)
	c.realm.failing.Store(false)
	c.expect(t, token, http.MethodDelete, "/me", "", http.StatusNoContent)
	if deleted := c.realm.deletions(); len(deleted) != 1 || deleted[0] != playerID.String() {
		t.Fatalf("the realm deleted %v, want the user of the player", deleted)
	}
	if searches := c.realm.searchCount(); searches != 0 {
		t.Fatalf("the realm was searched %d times, want none: player-service recorded the id of the login", searches)
	}

	c.waitFor(t, 30*time.Second, "the tombstone of the player", `SELECT count(*) FROM bet.player_projection WHERE player_id = $1 AND deleted_at IS NOT NULL AND version = 2`, playerID)
	status, body := c.placeBet(t, token)
	if status != http.StatusUnprocessableEntity || !strings.Contains(body, "PLAYER_BLOCKED") {
		t.Fatalf("a bet of the erased player: status %d, body %s; want 422 PLAYER_BLOCKED", status, body)
	}
	c.waitFor(t, time.Second, "the settled bet after the erasure", `SELECT count(*) FROM bet.bets WHERE id = $1 AND status = 'settled' AND payout = 18.5 AND player_id = $2`, bet, playerID)
	var entries int
	if err := c.pool.QueryRow(ctx, `SELECT count(*) FROM wallet.ledger_tx WHERE bet_id = $1`, bet).Scan(&entries); err != nil {
		t.Fatal(err)
	}
	if entries < 2 {
		t.Fatalf("the ledger has %d operations of the bet after the erasure, want its hold and its settlement", entries)
	}
}

// checkLoginOnly checks that sign-up made one realm user, named by the
// player_id and holding nothing personal.
func checkLoginOnly(t *testing.T, realm *testRealm, playerID uuid.UUID) {
	t.Helper()
	made := realm.representations()
	if len(made) != 1 || made[0]["username"] != playerID.String() {
		t.Fatalf("the realm made %v, want one user named by the player_id", made)
	}
	for key := range made[0] {
		if key != "username" && key != "enabled" && key != "groups" && key != "credentials" {
			t.Fatalf("the user in the realm has %q: %v, want a login and nothing personal", key, made[0])
		}
	}
}

// The core takes bets while player-service is down. A registered player
// bets while the service is killed with SIGKILL; the profile answers 503,
// and DELETE /me leaves the realm alone. A registration written just before
// the kill reaches wallet-service once the service is back.
func TestPlaceBet_playerServiceDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	c := newPlayerChain(ctx, t)

	first := c.signUp(t, "first@example.test", "the password")
	firstToken := signToken(t, c.key, first.String(), c.brand.String())
	c.expect(t, firstToken, http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`, http.StatusOK)
	answer := c.expect(t, "", http.MethodPost, "/signup", `{"brand_id":"`+c.brand.String()+`","full_name":"E2E Second","email":"second@example.test","currency":"USD","password":"the password"}`, http.StatusCreated)
	var registered struct {
		Profile struct {
			PlayerID string `json:"player_id"`
		} `json:"profile"`
	}
	if err := json.Unmarshal([]byte(answer), &registered); err != nil {
		t.Fatal(err)
	}
	second := uuid.MustParse(registered.Profile.PlayerID)
	c.player.kill(t)

	if status, body := c.placeBet(t, firstToken); status != http.StatusCreated {
		t.Fatalf("a bet while player-service is down: status %d, body %s; want 201", status, body)
	}
	c.expect(t, firstToken, http.MethodGet, "/me", "", http.StatusServiceUnavailable)
	c.expect(t, firstToken, http.MethodDelete, "/me", "", http.StatusServiceUnavailable)
	if deleted := c.realm.deletions(); len(deleted) != 0 {
		t.Fatalf("the realm deleted %v while the erasure failed, want nobody", deleted)
	}

	// BFF's connection comes back on its own backoff, so the client repeats
	// a 503, as the contract tells it to.
	c.player.start(t)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		status, body := c.call(t, firstToken, http.MethodGet, "/me", "")
		if status == http.StatusOK {
			break
		}
		if status != http.StatusServiceUnavailable || time.Now().After(deadline) {
			t.Fatalf("GET /me after the restart: status %d, body %s; want 200 within 30 s", status, body)
		}
	}
	c.waitFor(t, 30*time.Second, "the player registered before the kill", `SELECT count(*) FROM bet.player_projection WHERE player_id = $1 AND deleted_at IS NULL`, second)
}

// A sign-up writes the database first, so a login that cannot be made loses
// nothing. The answer is 503 SIGNUP_NOT_FINISHED: the player is registered
// and cannot sign in, and its email is taken for any other key. A repeat
// with the same Idempotency-Key finishes the same player, who then signs in
// by email and renews the tokens through BFF.
func TestSignUp_finishedByRepeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c := newPlayerChain(ctx, t)
	body := `{"brand_id":"` + c.brand.String() + `","full_name":"E2E Repeat","email":"repeat@example.test","currency":"USD","password":"the password"}`
	key := uuid.Must(uuid.NewV7()).String()

	c.realm.failingMembers.Store(true)
	if got, answer := c.callWithKey(t, "", http.MethodPost, "/signup", body, key); got != http.StatusServiceUnavailable || !strings.Contains(answer, "SIGNUP_NOT_FINISHED") {
		t.Fatalf("a sign-up whose login fails: status %d, body %s; want 503 SIGNUP_NOT_FINISHED", got, answer)
	}
	c.realm.failingMembers.Store(false)
	if got, answer := c.signIn(t, "repeat@example.test", "the password"); got != http.StatusUnauthorized {
		t.Fatalf("a sign-in of an unfinished sign-up: status %d, body %s; want 401", got, answer)
	}
	if got, answer := c.call(t, "", http.MethodPost, "/signup", body); got != http.StatusConflict || !strings.Contains(answer, "EMAIL_TAKEN") {
		t.Fatalf("a sign-up with another key: status %d, body %s; want 409 EMAIL_TAKEN", got, answer)
	}

	got, answer := c.callWithKey(t, "", http.MethodPost, "/signup", body, key)
	if got != http.StatusCreated {
		t.Fatalf("the repeat with the same key: status %d, body %s; want 201", got, answer)
	}
	if searches := c.realm.searchCount(); searches != 0 {
		t.Fatalf("the repeat searched the realm %d times, want none: the first sign-up recorded the id of its login", searches)
	}
	var profile struct {
		Profile struct {
			PlayerID string `json:"player_id"`
		} `json:"profile"`
	}
	if err := json.Unmarshal([]byte(answer), &profile); err != nil {
		t.Fatal(err)
	}
	players, err := pgx.Connect(ctx, c.player.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = players.Close(context.Background()) }()
	var registered int
	if err := players.QueryRow(ctx, `SELECT count(*) FROM player.players WHERE brand_id = $1`, c.brand).Scan(&registered); err != nil {
		t.Fatal(err)
	}
	if registered != 1 {
		t.Fatalf("the brand has %d players after the repeat, want the one the first sign-up made", registered)
	}
	signedIn, tokens := c.signIn(t, "repeat@example.test", "the password")
	if signedIn != http.StatusOK || subOf(t, tokenOf(t, tokens)) != profile.Profile.PlayerID {
		t.Fatalf("a sign-in after the repeat: status %d, body %s; want the token of %s", signedIn, tokens, profile.Profile.PlayerID)
	}
	var pair struct {
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.Unmarshal([]byte(tokens), &pair); err != nil || pair.RefreshToken == "" {
		t.Fatalf("the sign-in gave no refresh token: %s", tokens)
	}
	renewed := c.expect(t, "", http.MethodPost, "/token/refresh", `{"refresh_token":"`+pair.RefreshToken+`"}`, http.StatusOK)
	if subOf(t, tokenOf(t, renewed)) != profile.Profile.PlayerID {
		t.Fatalf("the refresh gave %s, want a token of %s", renewed, profile.Profile.PlayerID)
	}
}
