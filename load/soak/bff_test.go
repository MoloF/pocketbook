package main

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// The bets of the scenario go through BFF as REST, and every answer of BFF
// comes back as the answer of the gRPC API the tally knows: an accepted
// bet, a refusal by a rule with its code and odds, ABORTED for 409, and so
// on. A 429 is counted apart.
func TestTheBetsGoThroughBFF(t *testing.T) {
	var answer atomic.Value
	var seen atomic.Value
	bff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen.Store(r.Method + " " + r.URL.RequestURI() + " " + r.Header.Get("Authorization") + " " + r.Header.Get("Idempotency-Key") + " " + string(body))
		a := answer.Load().([2]string)
		w.Header().Set("Content-Type", "application/json")
		code := map[string]int{"201": 201, "422": 422, "409": 409, "429": 429, "503": 503, "200": 200}[a[0]]
		w.WriteHeader(code)
		_, _ = io.WriteString(w, a[1])
	}))
	defer bff.Close()
	r := newRealm("http://keycloak.invalid", "", "", bff.Client())
	r.tokens["player-1"] = &session{access: "token-of-player-1", expires: time.Now().Add(time.Hour)}
	r.tokens["support-1"] = &session{access: "token-of-support", expires: time.Now().Add(time.Hour)}
	api := &restWallet{url: bff.URL, client: bff.Client(), realm: r, support: "support-1"}
	ctx := context.Background()
	bet := &walletv1.PlaceBetRequest{
		PlayerId: "player-1", IdempotencyKey: "key-1", Stake: "10", Currency: "USD",
		Selections: []*betv1.BetSelection{{SelectionId: "s-1", Odds: "1.85", OddsVersion: 3}},
	}

	tests := []struct {
		name       string
		answer     [2]string
		wantResult string // accepted, the code of a refusal, or the gRPC code of the error
	}{
		{name: "accepted", answer: [2]string{"201", `{"bet":{"bet_id":"b-1"},"balance":{"currency":"USD","available":"90"}}`}, wantResult: "accepted b-1"},
		{name: "odds changed", answer: [2]string{"422", `{"code":"ODDS_CHANGED","current_odds":"1.90"}`}, wantResult: "PLACE_BET_REJECTION_CODE_ODDS_CHANGED 1.90"},
		{name: "player blocked", answer: [2]string{"422", `{"code":"PLAYER_BLOCKED"}`}, wantResult: "PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED "},
		{name: "a key reused", answer: [2]string{"422", `{"code":"IDEMPOTENCY_KEY_REUSED"}`}, wantResult: codes.FailedPrecondition.String()},
		{name: "a key in use", answer: [2]string{"409", `{"code":"IN_PROGRESS"}`}, wantResult: codes.Aborted.String()},
		{name: "rate limited", answer: [2]string{"429", `{"code":"RATE_LIMITED"}`}, wantResult: codes.ResourceExhausted.String()},
		{name: "unavailable", answer: [2]string{"503", `{"code":"UNAVAILABLE"}`}, wantResult: codes.Unavailable.String()},
		{name: "a code of no rule", answer: [2]string{"422", `{"code":"SOMETHING"}`}, wantResult: codes.Unknown.String()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			answer.Store(tt.answer)
			response, err := api.PlaceBet(ctx, bet)
			got := ""
			switch {
			case err != nil:
				got = status.Code(err).String()
			default:
				got = answerText(response)
			}
			if got != tt.wantResult {
				t.Errorf("PlaceBet = %q (%v), want %q", got, err, tt.wantResult)
			}
		})
	}
	want := `POST /bets Bearer token-of-player-1 key-1 {"selections":[{"selection_id":"s-1","odds":"1.85","odds_version":3}],"stake":"10","currency":"USD"}`
	if got := seen.Load().(string); got != want {
		t.Errorf("BFF got %q, want %q", got, want)
	}
	if got := api.rateLimitedUnexpected(); got != 1 {
		t.Errorf("429 counted %d times, want 1", got)
	}

	// A bet is read as the support user, a balance as its player.
	answer.Store([2]string{"200", `{"bet":{"bet_id":"b-1"}}`})
	if _, err := api.GetBet(ctx, &walletv1.GetBetRequest{BetId: "b-1"}); err != nil {
		t.Fatal(err)
	}
	if got := seen.Load().(string); !strings.HasPrefix(got, "GET /bets/b-1 Bearer token-of-support") {
		t.Errorf("GetBet sent %q, want GET /bets/b-1 as the support user", got)
	}
	answer.Store([2]string{"200", `{"balance":{"currency":"EUR","available":"5"}}`})
	balance, err := api.GetBalance(ctx, &walletv1.GetBalanceRequest{PlayerId: "player-1", Currency: "EUR"})
	if err != nil || balance.GetBalance().GetAvailable() != "5" {
		t.Errorf("GetBalance = %v, %v", balance, err)
	}
	if got := seen.Load().(string); !strings.HasPrefix(got, "GET /balance?currency=EUR Bearer token-of-player-1") {
		t.Errorf("GetBalance sent %q", got)
	}
}

// The probes count the answers of access the scenario wants, and any other
// answer is an error.
func TestTheProbesOfAccess(t *testing.T) {
	var requests, profilesOfSupport atomic.Int64
	bff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Authorization") {
		case "":
			w.WriteHeader(http.StatusUnauthorized)
		case "Bearer support":
			// T-0015: staff reads no profile of a player.
			if r.URL.Path == "/me" {
				profilesOfSupport.Add(1)
			}
			w.WriteHeader(http.StatusForbidden)
		case "Bearer noisy":
			// The first 20 of a burst pass, the rest are over the limit.
			if requests.Add(1) > 20 {
				w.WriteHeader(http.StatusTooManyRequests)
			}
		}
	}))
	defer bff.Close()
	r := newRealm("http://keycloak.invalid", "", "", bff.Client())
	r.tokens["support"] = &session{access: "support", expires: time.Now().Add(time.Hour)}
	r.tokens["noisy"] = &session{access: "noisy", expires: time.Now().Add(time.Hour)}
	p := &probes{url: bff.URL, client: bff.Client(), realm: r, support: "support", noisy: "noisy"}
	p.tick(context.Background())
	p.tick(context.Background()) // no burst: it came less than noisyEvery ago
	if p.unauthorized != 2 || p.forbidden != 4 || p.limited != noisyBurst-20 || p.errors != 0 {
		t.Errorf("probes counted 401 %d, 403 %d, 429 %d, errors %d (%s); want 2, 4, %d, 0",
			p.unauthorized, p.forbidden, p.limited, p.errors, p.firstError, noisyBurst-20)
	}
	if profilesOfSupport.Load() != 2 {
		t.Errorf("the support user asked for GET /me %d times, want once a tick", profilesOfSupport.Load())
	}

	// A BFF that lets a request without a token through is an error.
	open := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer open.Close()
	p = &probes{url: open.URL, client: open.Client(), realm: r, support: "support", noisy: "noisy", lastBurst: time.Now()}
	p.tick(context.Background())
	if p.errors != 3 || !strings.Contains(p.firstError, "want 401") {
		t.Errorf("a BFF that lets everything through: errors %d, first %q; want 3, the first about 401", p.errors, p.firstError)
	}
}

// A run through BFF fails when one answer of access never came.
func TestEveryAnswerOfAccessHasToCome(t *testing.T) {
	all := betsOutcome{Answers: map[string]int{}, ThroughBFF: true, Unauthorized: 1, Forbidden: 1, RateLimited: 1, RefusedHigher: 1}
	for _, code := range codesOfTheScenario {
		all.Answers[code] = 1
	}
	if failures := all.failures(); len(failures) != 0 {
		t.Fatalf("failures = %q, want none", failures)
	}
	for _, tt := range []struct {
		name   string
		change func(*betsOutcome)
		want   string
	}{
		{name: "no 401", change: func(o *betsOutcome) { o.Unauthorized = 0 }, want: "401"},
		{name: "no 403", change: func(o *betsOutcome) { o.Forbidden = 0 }, want: "403"},
		{name: "no 429", change: func(o *betsOutcome) { o.RateLimited = 0 }, want: "429"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o := all
			tt.change(&o)
			if failures := o.failures(); len(failures) != 1 || !strings.Contains(failures[0], tt.want) {
				t.Errorf("failures = %q, want one about %s", failures, tt.want)
			}
		})
	}
}

func TestParseBFFMetrics(t *testing.T) {
	const text = `# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 3.145728e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE go_goroutines gauge
go_goroutines 25
# TYPE bff_requests_in_flight gauge
bff_requests_in_flight 4
# TYPE bff_redis_pool_in_use_connections gauge
bff_redis_pool_in_use_connections 2
# TYPE bff_redis_pool_max_connections gauge
bff_redis_pool_max_connections 8
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="request"} 1
watchdog_stalls_total{loop="jwks-refresh"} 0
# TYPE bff_rate_limit_failures_total counter
bff_rate_limit_failures_total 3
# TYPE bff_redis_pool_timeouts_total counter
bff_redis_pool_timeouts_total 2
# TYPE bff_redis_pool_waits_total counter
bff_redis_pool_waits_total 40
# TYPE bff_redis_pool_wait_seconds_total counter
bff_redis_pool_wait_seconds_total 0.75
# TYPE bff_open_requests_overloaded_total counter
bff_open_requests_overloaded_total 118
# TYPE bff_keycloak_connection_wait_seconds histogram
bff_keycloak_connection_wait_seconds_bucket{le="0.01"} 900
bff_keycloak_connection_wait_seconds_bucket{le="0.75"} 990
bff_keycloak_connection_wait_seconds_bucket{le="+Inf"} 1000
bff_keycloak_connection_wait_seconds_sum 80
bff_keycloak_connection_wait_seconds_count 1000
`
	got, err := parseBFFMetrics(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	want := bffScraped{
		RSSBytes: 31457280, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 25, RequestsInFlight: 4, WatchdogStalls: 1, RedisInUse: 2, RedisMax: 8,
		RateLimitFailures: 3, PoolTimeouts: 2, RedisWaits: 40, RedisWaitSeconds: 0.75, OpenOverloaded: 118,
		KeycloakWaits: []histogramBucket{{0.01, 900}, {0.75, 990}, {math.Inf(1), 1000}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseBFFMetrics = %+v, want %+v", got, want)
	}
	// A gauge, a counter or a histogram that is gone would pass its budget
	// or hide its row.
	for _, gone := range []string{
		"bff_redis_pool_max_connections 8", "bff_rate_limit_failures_total 3", "bff_redis_pool_timeouts_total 2",
		"bff_redis_pool_waits_total 40", "bff_redis_pool_wait_seconds_total 0.75",
		"bff_open_requests_overloaded_total 118", "# TYPE bff_keycloak_connection_wait_seconds histogram",
	} {
		if _, err := parseBFFMetrics(strings.NewReader(strings.Replace(text, gone, "", 1))); err == nil {
			t.Errorf("parseBFFMetrics without %q = nil error, want one", gone)
		}
	}
}

// A call of the staff that BFF refuses with 429 is tried again a moment
// later, as a client of the back-office does: the refusals it outlives are
// no unexpected 429, one that outlives the tries is.
func TestTheCallsOfTheStaffRepeatA429(t *testing.T) {
	for _, tt := range []struct {
		name       string
		limited    int
		wantStatus int
		unexpected int
	}{
		{"two refusals, then the answer", 2, http.StatusOK, 0},
		{"refused every time", staffTries, http.StatusTooManyRequests, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			bff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls <= tt.limited {
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				_, _ = w.Write([]byte(`{"bet":{}}`))
			}))
			defer bff.Close()
			wallet := &restWallet{client: bff.Client(), url: bff.URL, realm: &realm{}}
			status, _, err := wallet.sendAsStaff(context.Background(), http.MethodPost, "/admin/bets/b1/void", "finance", nil)
			if err != nil || status != tt.wantStatus {
				t.Fatalf("status %d, error %v; want %d", status, err, tt.wantStatus)
			}
			if wallet.rateLimitedUnexpected() != tt.unexpected {
				t.Errorf("unexpected 429s = %d, want %d", wallet.rateLimitedUnexpected(), tt.unexpected)
			}
		})
	}
}

// The end-to-end tests share a few staff users, so their BFF lets a user
// make more requests a second; the smoke and the soak keep the stand's
// limit, which their noisy player must run into. The last value of a
// variable is the one a child process sees.
func TestOnlyTheEndToEndTestsRaiseTheLimitOfAUser(t *testing.T) {
	for _, tt := range []struct {
		name   string
		p      profile
		raised bool
	}{
		{name: "e2e", p: profile{EndToEnd: true}, raised: true},
		{name: "smoke", p: profile{BetRate: 10}},
		{name: "demo", p: profile{Demo: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var last string
			for _, variable := range bffEnv(config{}, tt.p) {
				if value, found := strings.CutPrefix(variable, "BFF_RATE_LIMIT_PER_SECOND="); found {
					last = value
				}
			}
			if (last == "200") != tt.raised {
				t.Errorf("the limit of a user is %q; raised: %t, want %t", last, last == "200", tt.raised)
			}
		})
	}
}
