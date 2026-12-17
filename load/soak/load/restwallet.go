package load

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
)

// restWallet is the API of wallet-service as the bets of the harness call
// it, through BFF: each call is the REST request a player of the run sends,
// with its token, and its answer is turned back into the gRPC API's answer,
// so that the bet scenario is the same either way.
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

// refusal is the body BFF answers a 422, and any other error, with.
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
		return refusedBet(status, answer)
	default:
		return nil, statusOf(status, answer)
	}
}

// refusedBet turns the 422 of POST /bets into the refusal the tally knows. A
// key the service refuses to reuse is an error, not a refusal by a rule.
func refusedBet(httpStatus int, answer []byte) (*walletv1.PlaceBetResponse, error) {
	var r refusal
	if err := json.Unmarshal(answer, &r); err != nil {
		return nil, fmt.Errorf("the answer of POST /bets: %w", err)
	}
	if r.Code == "IDEMPOTENCY_KEY_REUSED" {
		return nil, statusOf(httpStatus, answer)
	}
	code, known := walletv1.PlaceBetRejectionCode_value["PLACE_BET_REJECTION_CODE_"+r.Code]
	if !known {
		return nil, fmt.Errorf("POST /bets refused the bet with %q, no code of MEC-BET-PLACEMENT", r.Code)
	}
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: &walletv1.PlaceBetRejected{
		Code: walletv1.PlaceBetRejectionCode(code), CurrentOdds: r.CurrentOdds,
	}}}, nil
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

func (w *restWallet) SettleBetManually(
	ctx context.Context, in *walletv1.SettleBetManuallyRequest, _ ...grpc.CallOption,
) (*walletv1.SettleBetManuallyResponse, error) {
	// A member of staff of the brand with the role finance settles it by
	// hand, as it voids one.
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

// The repeats of a staff call BFF refused with 429: a user's limit counts
// its requests a second (BFF_RATE_LIMIT_PER_SECOND), and the run's voids and
// settlements by hand come in bursts at the end of the load. A client of the back-office tries again a moment later, and so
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
	answer, err := io.ReadAll(io.LimitReader(response.Body, harness.MaxAnswerBytes))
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
