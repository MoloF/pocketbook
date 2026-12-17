package httpapi

import (
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/internal/bff/access"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// ticketAnswer is the answer of POST /realtime/ticket and of POST
// /realtime/guest-ticket.
type ticketAnswer struct {
	Ticket    string `json:"ticket"`
	ExpiresAt string `json:"expires_at"`
}

// guestTicketBody names the brand of the page a guest reads.
type guestTicketBody struct {
	BrandID string `json:"brand_id"`
}

// issueTicket signs a realtime-service ticket for the token's player and
// brand, whose session ends with the token.
func (a *API) issueTicket(w http.ResponseWriter, r *http.Request, who access.Identity) {
	now := a.now()
	signed, err := a.tickets.Sign(who.PlayerID, who.BrandID, who.Expires, now)
	if err != nil {
		a.logger.ErrorContext(r.Context(), "a ticket was not signed", "error", err.Error())
		writeProblem(w, http.StatusInternalServerError, codeInternal, "the ticket could not be issued")
		return
	}
	writeJSON(w, http.StatusOK, ticketAnswer{Ticket: signed, ExpiresAt: now.Add(ticket.Lifetime).UTC().Format(time.RFC3339Nano)})
}

// issueGuestTicket signs a brand's guest ticket: no player, a session of
// GuestSession. realtime-service shows such a ticket the line and no
// personal event. The brand is a UUID and no more is checked: the ticket
// opens nothing a brand keeps, and no service is called.
func (a *API) issueGuestTicket(w http.ResponseWriter, r *http.Request, _ access.Identity) {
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
