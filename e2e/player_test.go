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
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/bff"
	"github.com/MoloF/pocketbook/internal/player"
	walletapp "github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// runPlayerEnv makes the test binary run player-service and nothing else:
// the tests start it as a process of their own, to kill it.
const runPlayerEnv = "E2E_RUN_PLAYER"

// runPlayer runs player-service with the configuration in the environment
// until SIGTERM, as cmd/player does, and returns the exit code.
func runPlayer() int {
	var cfg player.Config
	if err := env.Parse(&cfg); err != nil {
		slog.Error("player failed", "error", err.Error())
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	if err := player.Run(ctx, cfg); err != nil {
		slog.Error("player failed", "error", err.Error())
		return 1
	}
	return 0
}

// playerProcess is player-service run by a test, on addresses that stay the
// same across a kill and a restart.
type playerProcess struct {
	admin, grpc, dsn string
	cmd              *exec.Cmd
	exited           chan struct{}
	// logs is what the process wrote to its stdout and its stderr, across
	// its restarts, for the checks of the canary (MEC-PII).
	logs *processLog
}

// processLog keeps the output of a process: exec copies its stdout and its
// stderr from goroutines of their own.
type processLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *processLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *processLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// startPlayer starts player-service on the database of the test, as its own
// role, against the Kafka of the package, and waits for its /healthz.
func startPlayer(t *testing.T, dsn string) *playerProcess {
	t.Helper()
	p := &playerProcess{admin: freeAddr(t), grpc: freeAddr(t), dsn: dsn}
	p.start(t)
	return p
}

func (p *playerProcess) start(t *testing.T) {
	t.Helper()
	p.cmd = exec.CommandContext(context.Background(), os.Args[0], "-test.run=^$")
	p.cmd.Env = append(os.Environ(),
		runPlayerEnv+"=1",
		"PLAYER_ADMIN_ADDR="+p.admin,
		"PLAYER_GRPC_ADDR="+p.grpc,
		"PLAYER_POSTGRES_DSN="+p.dsn,
		"PLAYER_KAFKA_BROKERS="+strings.Join(theStand.KafkaBrokers(t), ","),
		"PLAYER_MASTER_KEY=master-secret-of-the-e2e-tests-0123456789",
		"PLAYER_BLIND_INDEX_KEY=index-secret-of-the-e2e-tests-0123456789",
		// Nothing listens there: the spans of the process go nowhere.
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:1/v1/traces",
	)
	if p.logs == nil {
		p.logs = &processLog{}
	}
	p.cmd.Stdout, p.cmd.Stderr = p.logs, p.logs
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	p.exited = exited
	cmd := p.cmd
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
	})
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+p.admin+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case <-exited:
			t.Fatal("player-service exited before it was ready")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("player-service does not answer /healthz 30 s after its start")
		}
	}
}

// kill ends the process with SIGKILL: nothing of it is stopped cleanly.
func (p *playerProcess) kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-p.exited
}

// startProjection runs the consumer of player.events of wallet-service on
// the pool of the test until the test ends: the projection of the players,
// as the background of the service keeps it.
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

// testRealm is the realm for BFF: a token for its service account, the
// users it makes, finds, gives a password and deletes, the organizations of
// the brands and their members, and a sign-in by user name and password, and
// its refresh, that give tokens signed by the key of the test, which BFF
// takes. While failing is set, every DELETE answers 500; while
// failingMembers is set, every membership does.
type testRealm struct {
	*httptest.Server
	key            *rsa.PrivateKey
	failing        atomic.Bool
	failingMembers atomic.Bool
	mu             sync.Mutex
	// made are the representations of the users it made, as they came;
	// users and passwords are by id, and brands by the id of a member.
	made      []map[string]any
	users     map[string]string
	passwords map[string]string
	brands    map[string]string
	deleted   []string
	// searches counts the searches of users by their name, which a login
	// whose id player-service recorded never needs.
	searches int
}

// searchCount is the number of searches of users so far.
func (r *testRealm) searchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.searches
}

func newTestRealm(t *testing.T, key *rsa.PrivateKey) *testRealm {
	t.Helper()
	realm := &testRealm{key: key, users: map[string]string{}, passwords: map[string]string{}, brands: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		grant := r.PostForm.Get("grant_type")
		if grant != "password" && grant != "refresh_token" {
			_, _ = w.Write([]byte(`{"access_token":"admin-token"}`))
			return
		}
		realm.mu.Lock()
		defer realm.mu.Unlock()
		refreshOf, _ := strings.CutPrefix(r.PostForm.Get("refresh_token"), "refresh-of-")
		for id, username := range realm.users {
			signedIn := grant == "password" && username == r.PostForm.Get("username") && realm.passwords[id] == r.PostForm.Get("password")
			if signedIn || (grant == "refresh_token" && username == refreshOf) {
				answer, _ := json.Marshal(map[string]any{
					"access_token": signToken(t, key, username, realm.brands[id]), "token_type": "Bearer", "expires_in": 300,
					"refresh_token": "refresh-of-" + username, "refresh_expires_in": 604800,
				})
				_, _ = w.Write(answer)
				return
			}
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
	})
	mux.HandleFunc("POST /admin/realms/pocketbook/users", func(w http.ResponseWriter, r *http.Request) {
		var user map[string]any
		if err := json.NewDecoder(r.Body).Decode(&user); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		realm.mu.Lock()
		defer realm.mu.Unlock()
		realm.made = append(realm.made, user)
		for _, username := range realm.users {
			if username == user["username"] {
				w.WriteHeader(http.StatusConflict)
				return
			}
		}
		id := uuid.Must(uuid.NewV7()).String()
		realm.users[id], _ = user["username"].(string)
		if credentials, _ := user["credentials"].([]any); len(credentials) == 1 {
			realm.passwords[id], _ = credentials[0].(map[string]any)["value"].(string)
		}
		w.Header().Set("Location", realm.URL+"/admin/realms/pocketbook/users/"+id)
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("GET /admin/realms/pocketbook/organizations/{org}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"id":"` + r.PathValue("org") + `"}`))
	})
	mux.HandleFunc("PUT /admin/realms/pocketbook/users/{id}/reset-password", func(w http.ResponseWriter, r *http.Request) {
		var credential struct {
			Value string `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&credential); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		realm.mu.Lock()
		defer realm.mu.Unlock()
		realm.passwords[r.PathValue("id")] = credential.Value
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /admin/realms/pocketbook/organizations/{org}/members", func(w http.ResponseWriter, r *http.Request) {
		if realm.failingMembers.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		var id string
		if err := json.NewDecoder(r.Body).Decode(&id); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		realm.mu.Lock()
		defer realm.mu.Unlock()
		realm.brands[id] = r.PathValue("org")
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("GET /admin/realms/pocketbook/users", func(w http.ResponseWriter, r *http.Request) {
		realm.mu.Lock()
		defer realm.mu.Unlock()
		realm.searches++
		found := []map[string]string{}
		for id, username := range realm.users {
			if username == r.URL.Query().Get("username") {
				found = append(found, map[string]string{"id": id, "username": username})
			}
		}
		_ = json.NewEncoder(w).Encode(found)
	})
	mux.HandleFunc("DELETE /admin/realms/pocketbook/users/{id}", func(w http.ResponseWriter, r *http.Request) {
		if realm.failing.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		realm.mu.Lock()
		defer realm.mu.Unlock()
		realm.deleted = append(realm.deleted, realm.users[r.PathValue("id")])
		delete(realm.users, r.PathValue("id"))
		w.WriteHeader(http.StatusNoContent)
	})
	realm.Server = httptest.NewServer(mux)
	t.Cleanup(realm.Close)
	return realm
}

// deletions are the user names of the users the realm deleted.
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

// playerTopics makes the topics of the players once for the package.
var playerTopics sync.Once

// playerChain is the chain of a test of player-service: wallet-service with
// its relay and its projection of the players, player-service as a process,
// BFF pointed at both and at a realm of the test.
type playerChain struct {
	ctx    context.Context
	pool   *pgxpool.Pool
	player *playerProcess
	realm  *testRealm
	key    *rsa.PrivateKey
	bffURL string
	// bffLog is every line BFF wrote, for the checks of the canary.
	bffLog   *processLog
	brand    uuid.UUID
	selector uuid.UUID
}

func newPlayerChain(ctx context.Context, t *testing.T) *playerChain {
	t.Helper()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// The topics the other tests of the package make once are made through
	// their own Once: whichever test comes first makes them, and nobody
	// twice.
	topicsCreated.Do(func() {
		for _, topic := range []string{"line.odds", "bet.events", "wallet.events"} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
	settlementTopics.Do(func() {
		for _, topic := range []string{"feed.results", "settlement.events", "feed.results.dlq", "bet.events.dlq", "settlement.events.dlq"} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
	playerTopics.Do(func() {
		for _, topic := range []string{"player.events", "player.events.dlq"} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
	brand, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	// wallet-service knows another player only: the players of the test
	// come to its projection from player-service.
	walletAddr, pool := startWallet(ctx, t, provider, logger, brand, uuid.Must(uuid.NewV7()), selection)
	startRelay(t, pool, logger)
	startProjection(t, pool, logger)
	key := realmKey(t)
	c := &playerChain{ctx: ctx, pool: pool, brand: brand, selector: selection, realm: newTestRealm(t, key), key: key}
	c.player = startPlayer(t, theStand.DSNAs(t, pool.Config().ConnString(), "player"))
	jwks := jwksServer(t, key)
	c.bffURL, c.bffLog = startBFFWithLog(ctx, t, provider, walletAddr, jwks.URL, func(cfg *bff.Config) {
		cfg.PlayerAddr = c.player.grpc
		cfg.KeycloakAdminURL = c.realm.URL + "/admin/realms/pocketbook"
		cfg.KeycloakTokenURL = c.realm.URL + "/token"
	})
	return c
}

// call sends a request to BFF as the user of the token, with an
// Idempotency-Key of its own.
func (c *playerChain) call(t *testing.T, token, method, path, body string) (int, string) {
	t.Helper()
	return c.callWithKey(t, token, method, path, body, uuid.Must(uuid.NewV7()).String())
}

// callWithKey sends a request to BFF as the user of the token with the
// Idempotency-Key given.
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

// signUp signs a new player up through BFF with the email and the
// password, waits for wallet-service to know it, and returns its player_id.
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

// signIn signs a player in through BFF by its email and returns the status
// and the body of the answer.
func (c *playerChain) signIn(t *testing.T, email, password string) (int, string) {
	t.Helper()
	return c.call(t, "", http.MethodPost, "/signin", `{"brand_id":"`+c.brand.String()+`","email":"`+email+`","password":"`+password+`"}`)
}

// subOf is the sub of a token of the realm of the test, the player_id BFF
// takes.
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

// tokenOf is the access token of an answer of POST /signin.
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

// placeBet places a bet of 10 on the selection of the line.
func (c *playerChain) placeBet(t *testing.T, token string) (int, string) {
	t.Helper()
	return c.call(t, token, http.MethodPost, "/bets", `{"selections":[{"selection_id":"`+c.selector.String()+`","odds":"1.85","odds_version":1}],"stake":"10","currency":"USD"}`)
}

// waitFor polls the database of wallet-service until the query counts one
// row, with a deadline in seconds.
func (c *playerChain) waitFor(t *testing.T, within time.Duration, what, query string, args ...any) {
	t.Helper()
	var got int
	for deadline := time.Now().Add(within); ; time.Sleep(100 * time.Millisecond) {
		if err := c.pool.QueryRow(c.ctx, query, args...).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d rows after %s, want 1", what, got, within)
		}
	}
}

// T-0015 AC-07: erasing a player touches no money. A player signs up
// through BFF, with a login of its player_id and nothing personal in the
// realm, signs in by its email (a wrong email and a wrong password get the
// same 401), wallet-service learns it from player.events, and its bet is
// accepted and settled. Support has no right to a profile. DELETE /me with a
// realm that fails answers 503 with the player erased already, and the
// repeat answers 204 with the user removed. The projection gets the
// tombstone: a new bet is refused PLAYER_BLOCKED, while the settled bet, its
// entries in the ledger and the tombstone stay.
func TestErasureLeavesTheMoneyWhole(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	c := newPlayerChain(ctx, t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	startSettler(t, c.pool, logger)
	settlementDSN := theStand.DSNAs(t, c.pool.Config().ConnString(), "settlement")
	settlementPool, err := pgxpool.New(ctx, settlementDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(settlementPool.Close)
	startSettlement(t, settlementDSN)

	// PR-100303: the sign-up makes a login of the player_id and nothing
	// personal, and the player signs in by its email.
	playerID := c.signUp(t, "Ann.E2E@Example.test", "the password")
	made := c.realm.representations()
	if len(made) != 1 || made[0]["username"] != playerID.String() {
		t.Fatalf("the realm made %v, want one user named by the player_id", made)
	}
	for key := range made[0] {
		if key != "username" && key != "enabled" && key != "groups" && key != "credentials" {
			t.Fatalf("the user in the realm has %q: %v, want a login and nothing personal", key, made[0])
		}
	}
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
	status, body := c.placeBet(t, token)
	if status != http.StatusCreated {
		t.Fatalf("POST /bets: status %d, body %s", status, body)
	}
	var placed struct {
		Bet struct {
			BetID string `json:"bet_id"`
		} `json:"bet"`
	}
	if err := json.Unmarshal([]byte(body), &placed); err != nil || placed.Bet.BetID == "" {
		t.Fatalf("POST /bets answered %s: %v", body, err)
	}
	var kept int
	for deadline := time.Now().Add(30 * time.Second); kept != 1; time.Sleep(100 * time.Millisecond) {
		if err := settlementPool.QueryRow(ctx, `SELECT count(*) FROM settlement.bets WHERE bet_id = $1`, placed.Bet.BetID).Scan(&kept); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("settlement-service did not keep the bet within 30 s")
		}
	}
	match, market := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	produceEvent(ctx, t, "feed.results", match.String(), &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1},
		EventId:  match.String(), MarketId: market.String(),
		Results: []*feedv1.ResultReported_SelectionResult{{SelectionId: c.selector.String(), Outcome: commonv1.Outcome_OUTCOME_WIN}},
	})
	c.waitFor(t, 30*time.Second, "the bet settled", `SELECT count(*) FROM bet.bets WHERE id = $1 AND status = 'settled' AND payout = 18.5`, placed.Bet.BetID)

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
	status, body = c.placeBet(t, token)
	if status != http.StatusUnprocessableEntity || !strings.Contains(body, "PLAYER_BLOCKED") {
		t.Fatalf("a bet of the erased player: status %d, body %s; want 422 PLAYER_BLOCKED", status, body)
	}
	c.waitFor(t, time.Second, "the settled bet after the erasure", `SELECT count(*) FROM bet.bets WHERE id = $1 AND status = 'settled' AND payout = 18.5 AND player_id = $2`, placed.Bet.BetID, playerID)
	var entries int
	if err := c.pool.QueryRow(ctx, `SELECT count(*) FROM wallet.ledger_tx WHERE bet_id = $1`, placed.Bet.BetID).Scan(&entries); err != nil {
		t.Fatal(err)
	}
	if entries < 2 {
		t.Fatalf("the ledger has %d operations of the bet after the erasure, want its hold and its settlement", entries)
	}
}

// T-0015: the core takes bets while player-service is down. A registered
// player bets while the service is killed with SIGKILL; its profile answers
// 503, and DELETE /me does not touch the realm. A registration written just
// before the kill reaches wallet-service once the service is back.
func TestBetsAreTakenWhilePlayerServiceIsDown(t *testing.T) {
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

	// The connection of BFF reconnects on its own backoff: the client
	// repeats a 503, as the contract tells it to.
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

// PR-100308: a sign-up writes the database first. A login that cannot be
// made loses nothing: the answer is 503 SIGNUP_NOT_FINISHED, the player is
// registered and cannot sign in, its email is taken for any other key, and
// a repeat with the same Idempotency-Key finishes the same player, which
// then signs in by its email and renews its tokens through BFF.
func TestASignUpThatDidNotFinishIsFinishedByItsRepeat(t *testing.T) {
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
