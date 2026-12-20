package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/grpcclient"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// Every wallet-service answer to PlaceBet becomes the table's REST answer:
// an accepted bet 201, a refusal by a rule 422 with its code, and each gRPC
// status its code. The answers travel over gRPC through BFF's client, as
// they do in the service.
func TestPlaceBet(t *testing.T) {
	b := newBFF(t, options{})
	b.throughGRPC(t)
	accepted := &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{
		Bet:     &betv1.Bet{BetId: uuid.Must(uuid.NewV7()).String(), Stake: "10", Currency: "USD", Status: betv1.BetStatus_BET_STATUS_ACCEPTED},
		Balance: &walletv1.Balance{Currency: "USD", Available: "290", Held: "10"},
	}}}
	rejected := func(code walletv1.PlaceBetRejectionCode, odds string) *walletv1.PlaceBetResponse {
		return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: &walletv1.PlaceBetRejected{Code: code, CurrentOdds: odds}}}
	}
	tests := []struct {
		name       string
		response   proto.Message
		err        error
		wantStatus int
		wantCode   string
		wantInBody []string
	}{
		{name: "accepted", response: accepted, wantStatus: http.StatusCreated, wantInBody: []string{`"stake":"10"`, `"available":"290"`, `"held":"10"`}},
		{name: "odds changed", response: rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED, "1.90"), wantStatus: http.StatusUnprocessableEntity, wantCode: "ODDS_CHANGED", wantInBody: []string{`"current_odds":"1.90"`}},
		{name: "market suspended", response: rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_MARKET_SUSPENDED, ""), wantStatus: http.StatusUnprocessableEntity, wantCode: "MARKET_SUSPENDED"},
		{name: "line stale", response: rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LINE_STALE, ""), wantStatus: http.StatusUnprocessableEntity, wantCode: "LINE_STALE"},
		{name: "insufficient funds", response: rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS, ""), wantStatus: http.StatusUnprocessableEntity, wantCode: "INSUFFICIENT_FUNDS"},
		{name: "limit exceeded", response: rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED, ""), wantStatus: http.StatusUnprocessableEntity, wantCode: "LIMIT_EXCEEDED"},
		{name: "player blocked", response: rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED, ""), wantStatus: http.StatusUnprocessableEntity, wantCode: "PLAYER_BLOCKED"},
		{name: "a key reused", err: status.Error(codes.FailedPrecondition, "IDEMPOTENCY_KEY_REUSED"), wantStatus: http.StatusUnprocessableEntity, wantCode: codeKeyReused},
		{name: "a request with the key still running", err: status.Error(codes.Aborted, "try again"), wantStatus: http.StatusConflict, wantCode: codeInProgress},
		{name: "a request the service cannot read", err: status.Error(codes.InvalidArgument, "stake is no number"), wantStatus: http.StatusBadRequest, wantCode: codeBadRequest},
		{name: "a service still reading its line", err: status.Error(codes.Unavailable, "try again"), wantStatus: http.StatusServiceUnavailable, wantCode: codeUnavailable},
		{name: "a call over its deadline", err: status.Error(codes.DeadlineExceeded, "deadline"), wantStatus: http.StatusGatewayTimeout, wantCode: codeDeadlineExceeded},
		{name: "a failure of the service", err: status.Error(codes.Internal, "the request failed"), wantStatus: http.StatusInternalServerError, wantCode: codeInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b.wallet.answer("PlaceBet", tt.response, tt.err)
			got, body := b.do(t, request{method: http.MethodPost, path: "/bets", token: player(b.now).sign(t), body: betBody, headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}})
			if got != tt.wantStatus {
				t.Errorf("status %d, want %d; body %s", got, tt.wantStatus, body)
			}
			if tt.wantCode != "" {
				var answer struct {
					Code string `json:"code"`
				}
				if err := json.Unmarshal([]byte(body), &answer); err != nil || answer.Code != tt.wantCode {
					t.Errorf("body %s, want the code %s", body, tt.wantCode)
				}
			}
			for _, part := range tt.wantInBody {
				if !strings.Contains(body, part) {
					t.Errorf("body %s, want %s in it", body, part)
				}
			}
		})
	}

	// The request BFF made of the body: the token's player and brand, the
	// header's key, the numbers as the client wrote them.
	who := player(b.now)
	key := uuid.Must(uuid.NewV7()).String()
	b.wallet.answer("PlaceBet", accepted, nil)
	if got, body := b.do(t, request{method: http.MethodPost, path: "/bets", token: who.sign(t), body: betBody, headers: map[string]string{idempotencyKeyHeader: key}}); got != http.StatusCreated {
		t.Fatalf("status %d, want 201; body %s", got, body)
	}
	calls := b.wallet.calls()
	want := &walletv1.PlaceBetRequest{
		BrandId: brandA, PlayerId: who.subject, IdempotencyKey: key, Stake: "10", Currency: "USD",
		Selections: []*betv1.BetSelection{{SelectionId: "6f0c2a7e-3c1d-4b8a-9f5e-1d2c3b4a5f60", Odds: "1.85", OddsVersion: 3}},
	}
	if got := calls[len(calls)-1]; !proto.Equal(got, want) {
		t.Errorf("PlaceBet got %v, want %v", got, want)
	}
}

// The table's other answers come through the reads: a bet that is not there
// is 404. A status's text never reaches the client: a transport error names
// an address inside the cluster. The text of a 5xx goes to the log; that of
// a 4xx does not, because the service quotes there what the client sent, and
// no body reaches a log line.
func TestWriteCallError_statusText(t *testing.T) {
	b := newBFF(t, options{})
	b.throughGRPC(t)
	const (
		transport = "dial tcp 127.0.0.1:9081: connect: connection refused"
		marker    = "a-stake-the-client-sent"
	)
	tests := []struct {
		name       string
		method     string
		path       string
		err        error
		wantStatus int
		wantCode   string
		wantLogged string // the text the log must hold; "" for a 4xx
	}{
		{name: "a bet that is not there", method: "GetBet", path: "/bets/" + uuid.Must(uuid.NewV7()).String(), err: status.Errorf(codes.NotFound, "no such bet %q", marker), wantStatus: http.StatusNotFound, wantCode: codeNotFound},
		{name: "a request the service cannot read", method: "GetBalance", path: "/balance", err: status.Errorf(codes.InvalidArgument, "stake %q is not a decimal number", marker), wantStatus: http.StatusBadRequest, wantCode: codeBadRequest},
		{name: "the service away", method: "GetBalance", path: "/balance", err: status.Error(codes.Unavailable, transport), wantStatus: http.StatusServiceUnavailable, wantCode: codeUnavailable, wantLogged: transport},
		{name: "the service late", method: "GetBalance", path: "/balance", err: status.Error(codes.DeadlineExceeded, transport+" late"), wantStatus: http.StatusGatewayTimeout, wantCode: codeDeadlineExceeded, wantLogged: transport + " late"},
		{name: "a failure of the service", method: "GetBalance", path: "/balance", err: status.Error(codes.Internal, transport+" failed"), wantStatus: http.StatusInternalServerError, wantCode: codeInternal, wantLogged: transport + " failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b.wallet.answer(tt.method, nil, tt.err)
			got, body := b.do(t, request{method: http.MethodGet, path: tt.path, token: player(b.now).as("support", "player").sign(t)})
			if got != tt.wantStatus || !strings.Contains(body, `"code":"`+tt.wantCode+`"`) {
				t.Errorf("status %d, body %s, want %d %s", got, body, tt.wantStatus, tt.wantCode)
			}
			for _, leak := range []string{"dial tcp", "127.0.0.1", "connection refused", marker} {
				if strings.Contains(body, leak) {
					t.Errorf("the body %s holds %q of the status", body, leak)
				}
			}
			if tt.wantLogged != "" && !strings.Contains(b.logs.String(), tt.wantLogged) {
				t.Errorf("the log does not hold the text of the status %q: %s", tt.wantLogged, b.logs.String())
			}
		})
	}
	if strings.Contains(b.logs.String(), marker) {
		t.Errorf("the log holds what the client sent, quoted by a 4xx of the service: %s", b.logs.String())
	}
}

// A body BFF cannot pass on is refused with 400 before the service is
// called: a number where the contracts want a string, a field it does not
// know, a request without its idempotency key.
func TestReadBody(t *testing.T) {
	b := newBFF(t, options{})
	tests := []struct {
		name    string
		path    string
		body    string
		withKey bool
		want    int
	}{
		{name: "a stake as a number", path: "/bets", body: `{"selections":[{"selection_id":"x","odds":"1.85","odds_version":3}],"stake":10,"currency":"USD"}`, withKey: true, want: http.StatusBadRequest},
		{name: "odds as a number", path: "/bets", body: `{"selections":[{"selection_id":"x","odds":1.85,"odds_version":3}],"stake":"10","currency":"USD"}`, withKey: true, want: http.StatusBadRequest},
		{name: "an amount as a number", path: "/deposits", body: `{"amount":300,"currency":"USD"}`, withKey: true, want: http.StatusBadRequest},
		{name: "a field it does not know", path: "/bets", body: `{"stake":"10","currency":"USD","bonus":"5"}`, withKey: true, want: http.StatusBadRequest},
		{name: "two values", path: "/bets", body: `{"stake":"10"}{"stake":"20"}`, withKey: true, want: http.StatusBadRequest},
		{name: "no JSON", path: "/bets", body: `stake=10`, withKey: true, want: http.StatusBadRequest},
		{name: "a bet without its key", path: "/bets", body: betBody, want: http.StatusBadRequest},
		{name: "a deposit without its key", path: "/deposits", body: `{"amount":"300","currency":"USD"}`, want: http.StatusBadRequest},
		{name: "a body above 16 KiB", path: "/bets", body: `{"stake":"` + strings.Repeat("1", 16*1024) + `"}`, withKey: true, want: http.StatusRequestEntityTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(b.wallet.calls())
			req := request{method: http.MethodPost, path: tt.path, token: player(b.now).sign(t), body: tt.body}
			if tt.withKey {
				req.headers = map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}
			}
			if got, body := b.do(t, req); got != tt.want {
				t.Errorf("status %d, want %d; body %s", got, tt.want, body)
			}
			if after := len(b.wallet.calls()); after != before {
				t.Error("the service was called")
			}
		})
	}
}

// BFF serves BFF_MAX_IN_FLIGHT requests at once; one more gets 503 at once,
// without waiting for a place.
func TestLimitInFlight(t *testing.T) {
	b := newBFF(t, options{setup: func(c *setup) { c.MaxInFlight = 2 }})
	hold := make(chan struct{})
	entered := make(chan struct{}, 2)
	b.wallet.answer("GetBalance", &walletv1.GetBalanceResponse{}, nil)
	b.api.wallet = holdingWallet{fakeWallet: b.wallet, entered: entered, hold: hold}

	// The held requests are let go however the test ends, before it waits
	// for them.
	var group sync.WaitGroup
	defer group.Wait()
	defer sync.OnceFunc(func() { close(hold) })()
	for range 2 {
		group.Go(func() {
			if got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: player(b.now).sign(t), within: 10 * time.Second}); got != http.StatusOK {
				t.Errorf("a held request: status %d, want 200; body %s", got, body)
			}
		})
	}
	<-entered
	<-entered
	// A BFF without the limit would hold the third request too: the client
	// gives up on it, and the test fails instead of hanging.
	got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: player(b.now).sign(t), within: 5 * time.Second})
	if got != http.StatusServiceUnavailable || !strings.Contains(body, codeOverloaded) {
		t.Errorf("the third request: status %d, body %s, want 503 %s", got, body, codeOverloaded)
	}
}

// A request refused for the places in flight counts on its route with its
// 503, as every answer does: the alert on the error budget of the bets reads
// http_requests_total of POST /bets, and a refusal it did not see would hide
// a stand that sheds its bets. bff_requests_overloaded_total names the cause
// beside it.
func TestLimitInFlight_countedOnRoute(t *testing.T) {
	b := newBFF(t, options{setup: func(c *setup) { c.MaxInFlight = 1 }})
	hold := make(chan struct{})
	entered := make(chan struct{}, 1)
	b.wallet.answer("GetBalance", &walletv1.GetBalanceResponse{}, nil)
	b.api.wallet = holdingWallet{fakeWallet: b.wallet, entered: entered, hold: hold}

	var group sync.WaitGroup
	defer group.Wait()
	defer sync.OnceFunc(func() { close(hold) })()
	group.Go(func() {
		b.do(t, request{method: http.MethodGet, path: "/balance", token: player(b.now).sign(t), within: 10 * time.Second})
	})
	<-entered
	got, body := b.do(t, request{method: http.MethodPost, path: "/bets", token: player(b.now).sign(t), body: `{}`,
		headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}, within: 5 * time.Second})
	if got != http.StatusServiceUnavailable || !strings.Contains(body, codeOverloaded) {
		t.Fatalf("a bet while the place is taken: status %d, body %s; want 503 %s", got, body, codeOverloaded)
	}

	metrics := httptest.NewRecorder()
	b.telemetry.MetricsHandler().ServeHTTP(metrics, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))
	if want := `http_requests_total{route="POST /bets",status="503"} 1`; !strings.Contains(metrics.Body.String(), want) {
		t.Errorf("the metrics of the routes lack %s:\n%s", want, metrics.Body.String())
	}
	if refused := testutil.ToFloat64(b.api.overloaded); refused != 1 {
		t.Errorf("bff_requests_overloaded_total = %v, want 1", refused)
	}
}

// holdingWallet holds every GetBalance until hold is closed or its call
// ends.
type holdingWallet struct {
	*fakeWallet
	entered chan<- struct{}
	hold    <-chan struct{}
}

func (h holdingWallet) GetBalance(ctx context.Context, in *walletv1.GetBalanceRequest, opts ...grpc.CallOption) (*walletv1.GetBalanceResponse, error) {
	select {
	case h.entered <- struct{}{}:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	select {
	case <-h.hold:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return h.fakeWallet.GetBalance(ctx, in, opts...)
}

// An answer is always written within WriteTimeout: the request runs under a
// deadline AnswerMargin shorter, so a wallet call that hangs ends in time
// for its 504 to reach the client, even with a call deadline longer than the
// answer has.
func TestGuard_answerWithinWriteTimeout(t *testing.T) {
	const writeTimeout = time.Second
	b := newBFF(t, options{setup: func(c *setup) { c.WriteTimeout = writeTimeout }})
	stuck := &stuckWallet{deadlines: make(chan time.Duration, 1)}
	server := grpc.NewServer()
	walletv1.RegisterWalletServiceServer(server, stuck)
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		<-served
	})
	conn, err := grpcclient.New(listener.Addr().String(), 5*time.Second, noop.NewTracerProvider().Tracer(""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	b.api.wallet = walletv1.NewWalletServiceClient(conn)

	// The server of BFF with its WriteTimeout, as serve starts it.
	front := httptest.NewUnstartedServer(b.api.Handler(obs.New(io.Discard, noop.NewTracerProvider())))
	front.Config.WriteTimeout = writeTimeout
	front.Start()
	t.Cleanup(front.Close)

	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, front.URL+"/balance", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+player(b.now).sign(t))
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("the answer did not reach the client: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("the answer was cut off: %v", err)
	}
	if response.StatusCode != http.StatusGatewayTimeout || !strings.Contains(string(body), codeDeadlineExceeded) {
		t.Errorf("status %d, body %s, want 504 %s", response.StatusCode, body, codeDeadlineExceeded)
	}
}
