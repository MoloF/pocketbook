package bff

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// idempotencyKeyHeader names the key of a request that moves money: a
// repeat with the same key gets the answer of the first (MEC-IDEMPOTENCY).
const idempotencyKeyHeader = "Idempotency-Key"

// placeBetBody is the body of POST /bets. Amounts and odds are strings with
// a decimal number in them, as the contracts write them: a JSON number is
// refused with 400, since it may already have lost digits on its way.
type placeBetBody struct {
	Selections []struct {
		SelectionID string `json:"selection_id"`
		Odds        string `json:"odds"`
		OddsVersion int64  `json:"odds_version"`
	} `json:"selections"`
	Stake    string `json:"stake"`
	Currency string `json:"currency"`
	// RefuseHigherOdds refuses the bet when the odds rose above the
	// requested ones too (DEC-100167); false by default.
	RefuseHigherOdds bool `json:"refuse_higher_odds"`
}

// depositBody is the body of POST /deposits.
type depositBody struct {
	Amount   string `json:"amount"`
	Currency string `json:"currency"`
}

// rejection is the answer to a bet refused by a rule: 422 with the code of
// MEC-BET-PLACEMENT, and the odds of the line when they have changed.
type rejection struct {
	Code        string `json:"code"`
	Message     string `json:"message"`
	CurrentOdds string `json:"current_odds,omitempty"`
}

// ticketAnswer is the answer of POST /realtime/ticket and of POST
// /realtime/guest-ticket.
type ticketAnswer struct {
	Ticket    string `json:"ticket"`
	ExpiresAt string `json:"expires_at"`
}

// guestTicketBody is the body of POST /realtime/guest-ticket: the brand of
// the page the guest reads.
type guestTicketBody struct {
	BrandID string `json:"brand_id"`
}

func (a *api) placeBet(w http.ResponseWriter, r *http.Request, who identity) {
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
		BrandId:          who.brandID,
		PlayerId:         who.playerID,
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
		writeCallError(r.Context(), w, a.logger, "PlaceBet", err)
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

// betStatuses are the statuses GET /bets filters by, as the query names
// them.
var betStatuses = map[string]betv1.BetStatus{
	"accepted": betv1.BetStatus_BET_STATUS_ACCEPTED,
	"settled":  betv1.BetStatus_BET_STATUS_SETTLED,
	"voided":   betv1.BetStatus_BET_STATUS_VOIDED,
}

// listBets is GET /bets: the bets of the player, or of the brand for a
// member of staff, of one status with ?status=, accepted within ?from= and
// before ?to=, both RFC 3339 times (DEC-100169).
func (a *api) listBets(w http.ResponseWriter, r *http.Request, who identity) {
	query := r.URL.Query()
	request := &walletv1.ListBetsRequest{BrandId: who.brandID, PageToken: query.Get("page_token")}
	// A member of staff reads the bets of the brand: the service takes an
	// empty player for that (MEC-CONTRACTS).
	if readsOwnOnly(who) {
		request.PlayerId = who.playerID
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
		writeCallError(r.Context(), w, a.logger, "ListBets", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *api) getBet(w http.ResponseWriter, r *http.Request, who identity) {
	request := &walletv1.GetBetRequest{BrandId: who.brandID, BetId: r.PathValue("id")}
	if readsOwnOnly(who) {
		request.PlayerId = who.playerID
	}
	response, err := a.wallet.GetBet(r.Context(), request)
	if err != nil {
		writeCallError(r.Context(), w, a.logger, "GetBet", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// voidBet returns a bet of the brand of the member of staff: the service
// takes an empty player for that (MEC-CONTRACTS). It needs no key of
// idempotency: the latch voided_at is set once, and a repeat gets the bet
// as the first void left it.
func (a *api) voidBet(w http.ResponseWriter, r *http.Request, who identity) {
	response, err := a.wallet.VoidBet(r.Context(), &walletv1.VoidBetRequest{BrandId: who.brandID, BetId: r.PathValue("id")})
	if err != nil {
		writeCallError(r.Context(), w, a.logger, "VoidBet", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *api) getBalance(w http.ResponseWriter, r *http.Request, who identity) {
	response, err := a.wallet.GetBalance(r.Context(), &walletv1.GetBalanceRequest{
		BrandId:  who.brandID,
		PlayerId: who.playerID,
		Currency: r.URL.Query().Get("currency"),
	})
	if err != nil {
		writeCallError(r.Context(), w, a.logger, "GetBalance", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *api) deposit(w http.ResponseWriter, r *http.Request, who identity) {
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
		BrandId:        who.brandID,
		PlayerId:       who.playerID,
		IdempotencyKey: key,
		Amount:         body.Amount,
		Currency:       body.Currency,
	})
	if err != nil {
		writeCallError(r.Context(), w, a.logger, "Deposit", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *api) issueTicket(w http.ResponseWriter, r *http.Request, who identity) {
	now := a.now()
	signed, err := a.tickets.Sign(who.playerID, who.brandID, who.expires, now)
	if err != nil {
		a.logger.ErrorContext(r.Context(), "a ticket was not signed", "error", err.Error())
		writeProblem(w, http.StatusInternalServerError, codeInternal, "the ticket could not be issued")
		return
	}
	writeJSON(w, http.StatusOK, ticketAnswer{Ticket: signed, ExpiresAt: now.Add(ticket.Lifetime).UTC().Format(time.RFC3339Nano)})
}

// issueGuestTicket is POST /realtime/guest-ticket (DEC-100164): the ticket
// of a guest of the brand, with no player, whose session ends after
// BFF_GUEST_SESSION. realtime-service shows such a ticket the line and no
// personal event. The brand is a UUID and no more is checked: the ticket
// gives nothing a brand keeps, and no service is called (DEC-100172).
func (a *api) issueGuestTicket(w http.ResponseWriter, r *http.Request, _ identity) {
	var body guestTicketBody
	if !a.readBody(w, r, &body) {
		return
	}
	brand, err := uuid.Parse(body.BrandID)
	if err != nil || brand == uuid.Nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "brand_id is not a UUID")
		return
	}
	now := a.now()
	signed, err := a.tickets.Sign("", brand.String(), now.Add(a.cfg.GuestSession), now)
	if err != nil {
		a.logger.ErrorContext(r.Context(), "a ticket of a guest was not signed", "error", err.Error())
		writeProblem(w, http.StatusInternalServerError, codeInternal, "the ticket could not be issued")
		return
	}
	writeJSON(w, http.StatusOK, ticketAnswer{Ticket: signed, ExpiresAt: now.Add(ticket.Lifetime).UTC().Format(time.RFC3339Nano)})
}

func (a *api) listEvents(w http.ResponseWriter, r *http.Request, _ identity) {
	events, err := a.catalog.events(r.Context())
	if err != nil {
		a.logger.ErrorContext(r.Context(), "the catalog is not read", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the catalog cannot be read now, try again")
		return
	}
	body := struct {
		Events []json.RawMessage `json:"events"`
	}{Events: make([]json.RawMessage, 0, len(events))}
	for _, event := range events {
		value, err := protoJSON.Marshal(event)
		if err != nil {
			writeProblem(w, http.StatusInternalServerError, codeInternal, "the answer could not be written")
			return
		}
		body.Events = append(body.Events, value)
	}
	writeJSON(w, http.StatusOK, body)
}

func (a *api) getEvent(w http.ResponseWriter, r *http.Request, _ identity) {
	id := r.PathValue("id")
	// Only an id of an event makes a key of the catalog.
	if _, err := uuid.Parse(id); err != nil {
		writeProblem(w, http.StatusNotFound, codeNotFound, "no such event")
		return
	}
	event, err := a.catalog.event(r.Context(), id)
	if err != nil {
		a.logger.ErrorContext(r.Context(), "the catalog is not read", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the catalog cannot be read now, try again")
		return
	}
	if event == nil {
		writeProblem(w, http.StatusNotFound, codeNotFound, "no such event")
		return
	}
	writeProto(w, http.StatusOK, event)
}

// selectionNames answers the names of the selections of the query ids, for
// the history of bets: up to maxSelectionNames UUIDs, separated by commas,
// in one ids or in several. The answer maps every selection that has a
// name to it, and every match those name to its own; a selection without
// one is left out (DEC-100165, DEC-100174).
func (a *api) selectionNames(w http.ResponseWriter, r *http.Request, _ identity) {
	var ids []string
	for _, values := range r.URL.Query()["ids"] {
		for value := range strings.SplitSeq(values, ",") {
			id, err := uuid.Parse(value)
			if err != nil {
				writeProblem(w, http.StatusBadRequest, codeBadRequest, "ids are the ids of selections, UUIDs separated by commas")
				return
			}
			// The keys are written with the ids as line-service writes
			// them; a selection asked for twice is read once.
			if !slices.Contains(ids, id.String()) {
				ids = append(ids, id.String())
			}
		}
	}
	switch {
	case len(ids) == 0:
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "ids names no selection")
		return
	case len(ids) > maxSelectionNames:
		writeProblem(w, http.StatusBadRequest, codeBadRequest, fmt.Sprintf("ids names %d selections, at most %d are answered at once", len(ids), maxSelectionNames))
		return
	}
	selections, matches, err := a.catalog.names(r.Context(), ids)
	if err != nil {
		a.logger.ErrorContext(r.Context(), "the names of the selections are not read", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the names cannot be read now, try again")
		return
	}
	body := struct {
		Selections map[string]json.RawMessage `json:"selections"`
		Events     map[string]json.RawMessage `json:"events"`
	}{Selections: make(map[string]json.RawMessage, len(selections)), Events: make(map[string]json.RawMessage, len(matches))}
	for id, name := range selections {
		value, err := protoJSON.Marshal(name)
		if err != nil {
			writeProblem(w, http.StatusInternalServerError, codeInternal, "the answer could not be written")
			return
		}
		body.Selections[id] = value
	}
	for id, name := range matches {
		value, err := protoJSON.Marshal(name)
		if err != nil {
			writeProblem(w, http.StatusInternalServerError, codeInternal, "the answer could not be written")
			return
		}
		body.Events[id] = value
	}
	writeJSON(w, http.StatusOK, body)
}

// readBody reads the JSON body of the request into into, which must hold
// all of it: an unknown field, a value of another type or a second value is
// refused with 400, a body above MaxBodyBytes with 413. It reports whether
// the body was read; else the answer is written.
func (a *api) readBody(w http.ResponseWriter, r *http.Request, into any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(into)
	if err == nil && decoder.More() {
		err = errors.New("the body holds more than one value")
	}
	if err == nil {
		// The rest of the body, so that an oversized one is told apart.
		_, err = io.Copy(io.Discard, r.Body)
	}
	switch {
	case err == nil:
		return true
	case isTooLarge(err):
		writeProblem(w, http.StatusRequestEntityTooLarge, codeTooLarge, fmt.Sprintf("the body is larger than %d bytes", a.cfg.MaxBodyBytes))
	default:
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the body is not the JSON this route takes: "+err.Error())
	}
	return false
}
