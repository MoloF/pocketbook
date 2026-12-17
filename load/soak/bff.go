package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// BFF in a run (RM-0007). With bets, every request of the scenario goes
// through it as a client sends one: the bets, the reads and the top-ups as
// REST with the token of a player of the run, and the requests of k6 to the
// catalog. The harness starts it once wallet-service takes bets and stops it
// after the load, and samples its process with the chain.

const (
	bffProcess = "bff"
	// bffStartTimeout is how long BFF may take to answer its first /healthz:
	// it reads the keys of the realm first.
	bffStartTimeout = 15 * time.Second
	// noisyBurst is how many requests the noisy player sends in a burst,
	// every noisyEvery: more than the limit of a second, so that some get
	// 429. noisyAtOnce of them run at a time: a client over its rate, not
	// one that opens thirty connections, which would take every connection
	// of BFF to Redis for that moment and say nothing of the limit.
	noisyBurst  = 30
	noisyAtOnce = 4
	noisyEvery  = 5 * time.Second
)

// The secrets of BFF, which reach it and nothing else: the password of its
// user of Redis and the key of the tickets of realtime-service. The secret
// of the service account of the realm stays with the harness.
const (
	bffRedisPasswordVariable  = "BFF_REDIS_PASSWORD"
	ticketKeyVariable         = "REALTIME_TICKET_KEY"
	keycloakSecretVariable    = "KEYCLOAK_LOAD_CLIENT_SECRET"
	catalogUsersVariable      = "CATALOG_USERS"
	catalogBrandVariable      = "CATALOG_BRAND"
	catalogRequestsPerUserSec = 10
)

// bffEnv is the environment of BFF: that of the harness without any secret
// but its own, and with its own variables set. BFF_TRUSTED_PROXIES comes from
// make with the address of the proxy of the stand on its platform.
func bffEnv(cfg config, p profile) []string {
	env := append(withoutVariables(os.Environ(), secretVariables...),
		"BFF_HTTP_ADDR="+cfg.BFFAddr,
		"BFF_ADMIN_ADDR="+cfg.BFFAdminAddr,
		"BFF_PROFILE=dev",
		"BFF_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		"BFF_WALLET_GRPC_ADDR="+cfg.ServiceGRPCAddr,
		"BFF_PLAYER_GRPC_ADDR="+cfg.PlayerGRPCAddr,
		"BFF_KEYCLOAK_ADMIN_URL="+cfg.KeycloakURL+"/admin/realms/"+realmName,
		"BFF_KEYCLOAK_TOKEN_URL="+cfg.KeycloakURL+"/realms/"+realmName+"/protocol/openid-connect/token",
		"BFF_REDIS_ADDR="+cfg.RedisAddr,
		"BFF_OIDC_ISSUER="+cfg.KeycloakURL+"/realms/"+realmName,
		"BFF_JWKS_URL="+cfg.KeycloakURL+"/realms/"+realmName+"/protocol/openid-connect/certs",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		bffRedisPasswordVariable+"="+cfg.BFFRedisPassword,
		ticketKeyVariable+"="+cfg.TicketKey,
		realmAdminSecretVariable+"="+cfg.RealmAdminSecret,
		realmSigninSecretVariable+"="+cfg.RealmSigninSecret,
		realmStaffSecretVariable+"="+cfg.RealmStaffSecret,
		// The harness, its players and k6 all sign in from 127.0.0.1: the
		// limit of an address, ten a second on the stand, would refuse the
		// sign-ups and the sign-ins of a run, which are not what a run
		// measures. The limit itself is tested in internal/bff.
		"BFF_IP_RATE_LIMIT_PER_SECOND="+strconv.Itoa(harnessAddressLimit),
	)
	if p.EndToEnd {
		env = append(env, "BFF_RATE_LIMIT_PER_SECOND="+strconv.Itoa(e2eUserLimit))
	}
	return env
}

// harnessAddressLimit is the limit of an address of BFF in a run: far above
// the sign-ins of the harness and of k6 in a second.
const harnessAddressLimit = 1000

// e2eUserLimit is the limit of a user of BFF under the end-to-end tests.
// They run in parallel as the stand's few staff users, and a screen reads a
// handful of routes at once, so the stand's 20 a second would refuse what
// they check. The smoke and the soak keep 20: their noisy player must get
// 429, and nobody else may (rate_limited_unexpected).
const e2eUserLimit = 200

// restWallet is the API of wallet-service as the bets of the harness call
// it, through BFF: each call is the REST request a player of the run sends,
// with its token, and its answer is turned back into the answer of the
// gRPC API, so that the scenario of the bets is the same either way.
//
// A 429 to a player of the scenario is counted apart: only the noisy player
// is meant to get one (rate_limited_unexpected).
type restWallet struct {
	url     string
	client  *http.Client
	realm   *realm
	support string // the id of the support user of the run
	finance string // the id of the finance user of the run
	admin   string // the id of the admin user of the run

	mu         sync.Mutex
	unexpected int // 429 to anyone but the noisy player
}

var _ walletv1.WalletServiceClient = (*restWallet)(nil)

// betBody is the body of POST /bets.
type betBody struct {
	Selections       []selectionBody `json:"selections"`
	Stake            string          `json:"stake"`
	Currency         string          `json:"currency"`
	RefuseHigherOdds bool            `json:"refuse_higher_odds,omitempty"`
}

type selectionBody struct {
	SelectionID string `json:"selection_id"`
	Odds        string `json:"odds"`
	OddsVersion int64  `json:"odds_version"`
}

// refusal is the body of 422 and of any other error of BFF.
type refusal struct {
	Code        string `json:"code"`
	CurrentOdds string `json:"current_odds"`
}

func (w *restWallet) PlaceBet(ctx context.Context, in *walletv1.PlaceBetRequest, _ ...grpc.CallOption) (*walletv1.PlaceBetResponse, error) {
	body := betBody{Stake: in.GetStake(), Currency: in.GetCurrency(), RefuseHigherOdds: in.GetRefuseHigherOdds()}
	for _, s := range in.GetSelections() {
		body.Selections = append(body.Selections, selectionBody{SelectionID: s.GetSelectionId(), Odds: s.GetOdds(), OddsVersion: s.GetOddsVersion()})
	}
	status, answer, err := w.send(ctx, http.MethodPost, "/bets", in.GetPlayerId(), in.GetIdempotencyKey(), body)
	if err != nil {
		return nil, err
	}
	switch status {
	case http.StatusCreated:
		accepted := &walletv1.PlaceBetAccepted{}
		if err := protojson.Unmarshal(answer, accepted); err != nil {
			return nil, fmt.Errorf("the answer of POST /bets: %w", err)
		}
		return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: accepted}}, nil
	case http.StatusUnprocessableEntity:
		var r refusal
		if err := json.Unmarshal(answer, &r); err != nil {
			return nil, fmt.Errorf("the answer of POST /bets: %w", err)
		}
		if r.Code == "IDEMPOTENCY_KEY_REUSED" {
			return nil, statusOf(status, answer)
		}
		code, known := walletv1.PlaceBetRejectionCode_value["PLACE_BET_REJECTION_CODE_"+r.Code]
		if !known {
			return nil, fmt.Errorf("POST /bets refused the bet with %q, no code of MEC-BET-PLACEMENT", r.Code)
		}
		return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: &walletv1.PlaceBetRejected{
			Code: walletv1.PlaceBetRejectionCode(code), CurrentOdds: r.CurrentOdds,
		}}}, nil
	default:
		return nil, statusOf(status, answer)
	}
}

func (w *restWallet) GetBet(ctx context.Context, in *walletv1.GetBetRequest, _ ...grpc.CallOption) (*walletv1.GetBetResponse, error) {
	// Any bet of the brand: the support user reads it, as the harness read
	// it as staff over gRPC.
	return answerOf(w, ctx, http.MethodGet, "/bets/"+in.GetBetId(), w.support, &walletv1.GetBetResponse{})
}

func (w *restWallet) GetBalance(ctx context.Context, in *walletv1.GetBalanceRequest, _ ...grpc.CallOption) (*walletv1.GetBalanceResponse, error) {
	return answerOf(w, ctx, http.MethodGet, "/balance?currency="+in.GetCurrency(), in.GetPlayerId(), &walletv1.GetBalanceResponse{})
}

func (w *restWallet) Deposit(ctx context.Context, in *walletv1.DepositRequest, _ ...grpc.CallOption) (*walletv1.DepositResponse, error) {
	status, answer, err := w.send(ctx, http.MethodPost, "/deposits", in.GetPlayerId(), in.GetIdempotencyKey(),
		map[string]string{"amount": in.GetAmount(), "currency": in.GetCurrency()})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusOf(status, answer)
	}
	response := &walletv1.DepositResponse{}
	return response, protojson.Unmarshal(answer, response)
}

func (w *restWallet) ListBets(context.Context, *walletv1.ListBetsRequest, ...grpc.CallOption) (*walletv1.ListBetsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "the scenario lists no bets")
}

func (w *restWallet) VoidBet(ctx context.Context, in *walletv1.VoidBetRequest, _ ...grpc.CallOption) (*walletv1.VoidBetResponse, error) {
	// A member of staff of the brand with the role finance voids it, as
	// the harness voided it as staff over gRPC.
	status, answer, err := w.sendAsStaff(ctx, http.MethodPost, "/admin/bets/"+in.GetBetId()+"/void", w.finance, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusOf(status, answer)
	}
	response := &walletv1.VoidBetResponse{}
	return response, protojson.Unmarshal(answer, response)
}

func (w *restWallet) SettleBetManually(ctx context.Context, in *walletv1.SettleBetManuallyRequest, _ ...grpc.CallOption) (*walletv1.SettleBetManuallyResponse, error) {
	// A member of staff of the brand with the role finance settles it by
	// hand, as it voids one (DEC-100168).
	outcome := strings.ToLower(strings.TrimPrefix(in.GetOutcome().String(), "OUTCOME_"))
	status, answer, err := w.sendAsStaff(ctx, http.MethodPost, "/admin/bets/"+in.GetBetId()+"/settle", w.finance, map[string]string{"outcome": outcome})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusOf(status, answer)
	}
	response := &walletv1.SettleBetManuallyResponse{}
	return response, protojson.Unmarshal(answer, response)
}

func (w *restWallet) GetBrand(ctx context.Context, _ *walletv1.GetBrandRequest, _ ...grpc.CallOption) (*walletv1.GetBrandResponse, error) {
	brand, err := answerOf(w, ctx, http.MethodGet, "/admin/brand", w.support, &walletv1.Brand{})
	if err != nil {
		return nil, err
	}
	return &walletv1.GetBrandResponse{Brand: brand}, nil
}

func (w *restWallet) GetPublicBrand(context.Context, *walletv1.GetPublicBrandRequest, ...grpc.CallOption) (*walletv1.GetPublicBrandResponse, error) {
	return nil, status.Error(codes.Unimplemented, "the scenario has no site to read its brand by a domain")
}

// brandBody is the body of PUT /admin/brand.
type brandBody struct {
	Name             string              `json:"name"`
	Domain           string              `json:"domain"`
	Region           string              `json:"region"`
	Locale           string              `json:"locale"`
	Theme            string              `json:"theme"`
	Operator         string              `json:"operator"`
	License          string              `json:"license"`
	AcceptHigherOdds bool                `json:"accept_higher_odds"`
	Currencies       []brandCurrencyBody `json:"currencies"`
	Version          int64               `json:"version"`
}

type brandCurrencyBody struct {
	Currency  string `json:"currency"`
	Decimals  int32  `json:"decimals"`
	StakeMin  string `json:"stake_min"`
	StakeMax  string `json:"stake_max"`
	Enabled   bool   `json:"enabled"`
	IsDefault bool   `json:"is_default"`
}

// UpdateBrand writes the settings of the brand of the run as its admin
// does, through PUT /admin/brand.
func (w *restWallet) UpdateBrand(ctx context.Context, in *walletv1.UpdateBrandRequest, _ ...grpc.CallOption) (*walletv1.UpdateBrandResponse, error) {
	b := in.GetBrand()
	body := brandBody{
		Name: b.GetName(), Domain: b.GetDomain(), Region: b.GetRegion(), Locale: b.GetLocale(), Theme: b.GetTheme(),
		Operator: b.GetOperator(), License: b.GetLicense(), AcceptHigherOdds: b.GetAcceptHigherOdds(), Version: in.GetVersion(),
	}
	for _, c := range b.GetCurrencies() {
		body.Currencies = append(body.Currencies, brandCurrencyBody{
			Currency: c.GetCurrency(), Decimals: c.GetDecimals(), StakeMin: c.GetStakeMin(), StakeMax: c.GetStakeMax(),
			Enabled: c.GetEnabled(), IsDefault: c.GetIsDefault(),
		})
	}
	status, answer, err := w.send(ctx, http.MethodPut, "/admin/brand", w.admin, "", body)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusOf(status, answer)
	}
	brand := &walletv1.Brand{}
	if err := protojson.Unmarshal(answer, brand); err != nil {
		return nil, err
	}
	return &walletv1.UpdateBrandResponse{Brand: brand}, nil
}

func (w *restWallet) ListEntries(context.Context, *walletv1.ListEntriesRequest, ...grpc.CallOption) (*walletv1.ListEntriesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "the scenario reads the ledger in the database")
}

func (w *restWallet) ListBrands(context.Context, *walletv1.ListBrandsRequest, ...grpc.CallOption) (*walletv1.ListBrandsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "the scenario acts in the brand of its run")
}

// answerOf sends a request without a body and reads its answer of 200.
func answerOf[T proto.Message](w *restWallet, ctx context.Context, method, path, user string, into T) (T, error) {
	var zero T
	status, answer, err := w.send(ctx, method, path, user, "", nil)
	if err != nil {
		return zero, err
	}
	if status != http.StatusOK {
		return zero, statusOf(status, answer)
	}
	return into, protojson.Unmarshal(answer, into)
}

// The repeats of a call of the staff that BFF refused with 429: the limit of
// a user counts its requests of a second (BFF_RATE_LIMIT_PER_SECOND), and
// the voids and settlements by hand of the run come in bursts at the end of
// the load. A client of the back-office tries again a moment later, and so
// does the harness: staffTries tries, staffPause apart and twice as long
// each time. Only a 429 that outlives them counts as unexpected.
const (
	staffTries = 4
	staffPause = 250 * time.Millisecond
)

func (w *restWallet) sendAsStaff(ctx context.Context, method, path, user string, body any) (int, []byte, error) {
	wait := staffPause
	for try := 1; ; try++ {
		status, answer, err := w.sendOnce(ctx, method, path, user, "", body, try == staffTries)
		if err != nil || status != http.StatusTooManyRequests || try == staffTries {
			return status, answer, err
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return status, answer, err
		}
		wait *= 2
	}
}

// send sends one request to BFF as the user, with its key and its body
// when they are given, and returns the status and the body of the answer.
// A 429 counts as unexpected (rate_limited_unexpected).
func (w *restWallet) send(ctx context.Context, method, path, user, key string, body any) (int, []byte, error) {
	return w.sendOnce(ctx, method, path, user, key, body, true)
}

func (w *restWallet) sendOnce(ctx context.Context, method, path, user, key string, body any, countLimited bool) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(payload)
	}
	request, err := http.NewRequestWithContext(ctx, method, w.url+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if token := w.realm.accessToken(user); token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := w.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	if err != nil {
		return 0, nil, err
	}
	if response.StatusCode == http.StatusTooManyRequests && countLimited {
		w.mu.Lock()
		w.unexpected++
		w.mu.Unlock()
	}
	return response.StatusCode, answer, nil
}

func (w *restWallet) rateLimitedUnexpected() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.unexpected
}

// statusOf turns an answer of BFF that is no success into the status the
// gRPC API gives for it, so that the tally of the bets tells the answers
// apart as it did: ABORTED for 409, FAILED_PRECONDITION for a key reused.
func statusOf(httpStatus int, answer []byte) error {
	var r refusal
	_ = json.Unmarshal(answer, &r)
	code := map[int]codes.Code{
		http.StatusBadRequest:          codes.InvalidArgument,
		http.StatusUnauthorized:        codes.Unauthenticated,
		http.StatusForbidden:           codes.PermissionDenied,
		http.StatusNotFound:            codes.NotFound,
		http.StatusConflict:            codes.Aborted,
		http.StatusUnprocessableEntity: codes.FailedPrecondition,
		http.StatusTooManyRequests:     codes.ResourceExhausted,
		http.StatusServiceUnavailable:  codes.Unavailable,
		http.StatusGatewayTimeout:      codes.DeadlineExceeded,
	}[httpStatus]
	if code == codes.OK {
		code = codes.Unknown
	}
	return status.Errorf(code, "BFF answered %d %s", httpStatus, r.Code)
}

// probes are the answers of access the scenario has to get beside the
// bets (RM-0007 AC-01): a request without a token gets 401, one of a role
// without the right 403, and the noisy player, who sends more than its
// limit in a second, 429. Any other answer to a probe is an error.
type probes struct {
	url    string
	client *http.Client
	realm  *realm
	// support is the user whose role may not read a balance; noisy the
	// player who sends its bursts.
	support, noisy string

	mu                               sync.Mutex
	unauthorized, forbidden, limited int
	errors                           int
	firstError                       string
	lastBurst                        time.Time
}

// tick sends one request without a token and two of the support user to
// routes of players — the balance and the profile, which staff may not read
// (RM-0010) — and a burst of the noisy player every noisyEvery, noisyAtOnce
// requests at a time.
func (p *probes) tick(ctx context.Context) {
	p.expect(ctx, "/balance", "", http.StatusUnauthorized, &p.unauthorized)
	p.expect(ctx, "/balance", p.support, http.StatusForbidden, &p.forbidden)
	p.expect(ctx, "/me", p.support, http.StatusForbidden, &p.forbidden)
	p.mu.Lock()
	burst := time.Since(p.lastBurst) >= noisyEvery
	if burst {
		p.lastBurst = time.Now()
	}
	p.mu.Unlock()
	if !burst {
		return
	}
	var group sync.WaitGroup
	turns := make(chan struct{}, noisyAtOnce)
	for range noisyBurst {
		turns <- struct{}{}
		group.Go(func() {
			defer func() { <-turns }()
			status, err := p.get(ctx, "/catalog/events", p.noisy)
			switch {
			case ctx.Err() != nil:
			case err != nil:
				p.fail(fmt.Errorf("a request of the noisy player: %w", err))
			case status == http.StatusTooManyRequests:
				p.count(&p.limited)
			case status != http.StatusOK:
				p.fail(fmt.Errorf("a request of the noisy player: status %d, want 200 or 429", status))
			}
		})
	}
	group.Wait()
}

func (p *probes) expect(ctx context.Context, path, user string, want int, counter *int) {
	status, err := p.get(ctx, path, user)
	switch {
	case ctx.Err() != nil:
	case err != nil:
		p.fail(err)
	case status != want:
		p.fail(fmt.Errorf("GET %s as %q: status %d, want %d", path, user, status, want))
	default:
		p.count(counter)
	}
}

func (p *probes) get(ctx context.Context, path, user string) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+path, nil)
	if err != nil {
		return 0, err
	}
	if token := p.realm.accessToken(user); token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxAnswerBytes))
	_ = response.Body.Close()
	return response.StatusCode, nil
}

func (p *probes) count(counter *int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	*counter++
}

func (p *probes) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.errors++
	if p.firstError == "" {
		p.firstError = fmt.Sprintf("%s: access probe: %v", time.Now().UTC().Format("15:04:05.000"), err)
	}
}

// catalogUsers is what k6 is given to sign its users in: user:password
// pairs separated by commas, in its environment and never on its command
// line.
func catalogUsers(r *realm, ids []string) string {
	pairs := make([]string, 0, len(ids))
	for _, id := range ids {
		username, password := r.credentials(id)
		pairs = append(pairs, username+":"+password)
	}
	return strings.Join(pairs, ",")
}

// bffIdleConnTimeout is how long the harness keeps a connection to BFF that
// no request uses. BFF holds a goroutine for every connection open to it,
// and the slope of its goroutines is judged: a connection a burst of the
// harness opened and then left idle would stay until BFF closes it after
// BFF_IDLE_TIMEOUT, a minute, and the goroutines of BFF would follow the
// busiest minute of the harness instead of BFF. Closed after two seconds,
// the connections follow the requests in flight (round 4 of T-0015, the
// soak of CI: 1.091 goroutines a minute against a budget of 1).
const bffIdleConnTimeout = 2 * time.Second

// newBFFClient is the one client of the harness for the API of BFF: the
// bets, the reads, the probes, the players and the renewals of their
// tokens. It keeps a connection for every request that may run at once, so
// that the requests do not open a connection each, and closes the ones left
// idle for bffIdleConnTimeout.
func newBFFClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 2*betWorkers + noisyBurst, IdleConnTimeout: bffIdleConnTimeout},
		Timeout:   hangAfter,
	}
}

// catalogUserCount is how many users k6 spreads its requests over: each of
// them stays at catalogRequestsPerUserSec, half the limit of BFF.
func catalogUserCount(rate int) int {
	return max(2, (rate+catalogRequestsPerUserSec-1)/catalogRequestsPerUserSec)
}

// bffScraped is what the harness follows of BFF: its process, the stalls of
// its watchdog and the pool of its user of Redis, with the two counters of
// the requests the limit let through uncounted: Redis did not answer, or no
// connection of the pool was free in time.
type bffScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	Goroutines     float64
	// RequestsInFlight is bff_requests_in_flight: the requests BFF is
	// serving, which the slope of its goroutines leaves out.
	RequestsInFlight  float64
	WatchdogStalls    float64
	RedisInUse        float64
	RedisMax          float64
	RateLimitFailures float64
	PoolTimeouts      float64
	// RedisWaits and RedisWaitSeconds count the requests that waited for a
	// Redis pool turn and got it, and their time in all.
	RedisWaits       float64
	RedisWaitSeconds float64
	// OpenOverloaded counts the token-free requests BFF answered 503 at once,
	// its BFF_OPEN_MAX_IN_FLIGHT full; KeycloakWaits is the histogram of its
	// calls' waits for a Keycloak connection. Both count from BFF's start.
	OpenOverloaded float64
	KeycloakWaits  []histogramBucket
}

// scrapeBFF reads the state of BFF from its /metrics.
func scrapeBFF(ctx context.Context, client *http.Client, metricsURL string) (bffScraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return bffScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseBFFMetrics(response.Body)
}

// parseBFFMetrics takes what the harness follows of BFF out of a response in
// the Prometheus text format. Every gauge must be there, as with the
// service.
func parseBFFMetrics(body io.Reader) (bffScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return bffScraped{}, err
	}
	var state bffScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"bff_requests_in_flight", &state.RequestsInFlight},
		{"bff_redis_pool_in_use_connections", &state.RedisInUse},
		{"bff_redis_pool_max_connections", &state.RedisMax},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return bffScraped{}, err
		}
	}
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"bff_rate_limit_failures_total", &state.RateLimitFailures},
		{"bff_redis_pool_timeouts_total", &state.PoolTimeouts},
		{"bff_redis_pool_waits_total", &state.RedisWaits},
		{"bff_redis_pool_wait_seconds_total", &state.RedisWaitSeconds},
		{"bff_open_requests_overloaded_total", &state.OpenOverloaded},
	} {
		if *read.into, err = counter(families, read.name); err != nil {
			return bffScraped{}, err
		}
	}
	if state.KeycloakWaits, err = histogramOf(families, "bff_keycloak_connection_wait_seconds"); err != nil {
		return bffScraped{}, err
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}

// counter returns the value of a counter without labels; one that is gone
// is an error, as a gone gauge is: its budget would pass on nothing.
func counter(families map[string]*dto.MetricFamily, name string) (float64, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetCounter() == nil {
		return 0, fmt.Errorf("/metrics has no counter %s", name)
	}
	return family.GetMetric()[0].GetCounter().GetValue(), nil
}
