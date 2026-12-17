package httpapi

import (
	"net/http"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/access"
)

// placeBetBody is the body of POST /bets. Amounts and odds are decimal
// strings, as the contracts write them: a JSON number is 400, since it may
// have lost digits on its way already.
type placeBetBody struct {
	Selections []struct {
		SelectionID string `json:"selection_id"`
		Odds        string `json:"odds"`
		OddsVersion int64  `json:"odds_version"`
	} `json:"selections"`
	Stake    string `json:"stake"`
	Currency string `json:"currency"`
	// RefuseHigherOdds refuses the bet when the odds rose above the
	// requested ones too; false by default.
	RefuseHigherOdds bool `json:"refuse_higher_odds"`
}

type depositBody struct {
	Amount   string `json:"amount"`
	Currency string `json:"currency"`
}

// rejection is the answer to a bet a rule refused: 422 with the rule's code,
// and the line's odds when they have changed.
type rejection struct {
	Code        string `json:"code"`
	Message     string `json:"message"`
	CurrentOdds string `json:"current_odds,omitempty"`
}

// betStatuses are the statuses GET /bets filters by, as the query names
// them.
var betStatuses = map[string]betv1.BetStatus{
	"accepted": betv1.BetStatus_BET_STATUS_ACCEPTED,
	"settled":  betv1.BetStatus_BET_STATUS_SETTLED,
	"voided":   betv1.BetStatus_BET_STATUS_VOIDED,
}

func (a *API) placeBet(w http.ResponseWriter, r *http.Request, who access.Identity) {
	key := r.Header.Get(idempotencyKeyHeader)
	if key == "" {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the header Idempotency-Key is required")
		return
	}
	var body placeBetBody
	if !a.readBody(w, r, &body) {
		return
	}
	request := &walletv1.PlaceBetRequest{
		BrandId:          who.BrandID,
		PlayerId:         who.PlayerID,
		IdempotencyKey:   key,
		Stake:            body.Stake,
		Currency:         body.Currency,
		RefuseHigherOdds: body.RefuseHigherOdds,
	}
	for _, s := range body.Selections {
		request.Selections = append(request.Selections, &betv1.BetSelection{SelectionId: s.SelectionID, Odds: s.Odds, OddsVersion: s.OddsVersion})
	}
	response, err := a.wallet.PlaceBet(r.Context(), request)
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "PlaceBet", err)
		return
	}
	if rejected := response.GetRejected(); rejected != nil {
		code := strings.TrimPrefix(rejected.GetCode().String(), "PLACE_BET_REJECTION_CODE_")
		writeJSON(w, http.StatusUnprocessableEntity, rejection{
			Code:        code,
			Message:     "the bet is refused: " + code,
			CurrentOdds: rejected.GetCurrentOdds(),
		})
		return
	}
	writeProto(w, http.StatusCreated, response.GetAccepted())
}

// listBets is GET /bets: the player's bets, or the brand's for the staff,
// of one ?status=, accepted from ?from= and before ?to=, both RFC 3339
// times.
func (a *API) listBets(w http.ResponseWriter, r *http.Request, who access.Identity) {
	query := r.URL.Query()
	request := &walletv1.ListBetsRequest{BrandId: who.BrandID, PageToken: query.Get("page_token")}
	// The staff reads the brand's bets: the service takes an empty player
	// for that.
	if who.ReadsOwnOnly() {
		request.PlayerId = who.PlayerID
	}
	size, ok := pageSize(w, query.Get("page_size"))
	if !ok {
		return
	}
	request.PageSize = size
	if value := query.Get("status"); value != "" {
		status, known := betStatuses[value]
		if !known {
			writeProblem(w, http.StatusBadRequest, codeBadRequest, "status must be accepted, settled or voided")
			return
		}
		request.Status = status
	}
	for _, bound := range []struct {
		name string
		into **timestamppb.Timestamp
	}{{"from", &request.AcceptedFrom}, {"to", &request.AcceptedTo}} {
		value := query.Get(bound.name)
		if value == "" {
			continue
		}
		at, err := time.Parse(time.RFC3339, value)
		if err != nil {
			writeProblem(w, http.StatusBadRequest, codeBadRequest, bound.name+" is not an RFC 3339 time")
			return
		}
		*bound.into = timestamppb.New(at)
	}
	response, err := a.wallet.ListBets(r.Context(), request)
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "ListBets", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *API) getBet(w http.ResponseWriter, r *http.Request, who access.Identity) {
	request := &walletv1.GetBetRequest{BrandId: who.BrandID, BetId: r.PathValue("id")}
	if who.ReadsOwnOnly() {
		request.PlayerId = who.PlayerID
	}
	response, err := a.wallet.GetBet(r.Context(), request)
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "GetBet", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// voidBet returns a bet of the staff member's brand: the service takes an
// empty player for that. It needs no idempotency key: the latch voided_at is
// set once, and a repeat gets the bet as the first void left it.
func (a *API) voidBet(w http.ResponseWriter, r *http.Request, who access.Identity) {
	response, err := a.wallet.VoidBet(r.Context(), &walletv1.VoidBetRequest{BrandId: who.BrandID, BetId: r.PathValue("id")})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "VoidBet", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *API) getBalance(w http.ResponseWriter, r *http.Request, who access.Identity) {
	response, err := a.wallet.GetBalance(r.Context(), &walletv1.GetBalanceRequest{
		BrandId:  who.BrandID,
		PlayerId: who.PlayerID,
		Currency: r.URL.Query().Get("currency"),
	})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "GetBalance", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *API) deposit(w http.ResponseWriter, r *http.Request, who access.Identity) {
	key := r.Header.Get(idempotencyKeyHeader)
	if key == "" {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the header Idempotency-Key is required")
		return
	}
	var body depositBody
	if !a.readBody(w, r, &body) {
		return
	}
	response, err := a.wallet.Deposit(r.Context(), &walletv1.DepositRequest{
		BrandId:        who.BrandID,
		PlayerId:       who.PlayerID,
		IdempotencyKey: key,
		Amount:         body.Amount,
		Currency:       body.Currency,
	})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "Deposit", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}
