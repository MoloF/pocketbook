package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"
)

// The messages the two translators of refused calls wrote before they became
// one table.
const (
	msgFailed        = "the request failed, try again"
	msgUnreadable    = "the request cannot be read"
	msgUnavailable   = "the service is not available now, try again"
	msgKeyReused     = "the idempotency key was used for another request"
	msgInProgress    = "a request with this idempotency key is still running, try again"
	msgNoResource    = "no such resource"
	msgNoProfile     = "no profile of this player"
	msgWalletLate    = "the service did not answer in time, try again with the same key"
	msgPlayerLate    = "the service did not answer in time, try again"
	msgNotRegistered = "the profile cannot be registered"
	msgConflict      = "the request conflicts with the state of what it changes"
	msgStaleVersion  = "the settings were changed since they were read: read them again"
	msgDomainTaken   = "another brand has this domain"
	msgBetVoided     = "the bet is voided"
	msgSettledByHand = "the bet is settled by hand with another outcome"
	msgPlayerExists  = "the player is registered already"
	msgEmailTaken    = "another player of the brand has this email"
	msgPlayerErased  = "the player was erased"
)

// readAnswer is what a client reads of a refused call.
type readAnswer struct {
	status        int
	code, message string
}

// refusalRows are every gRPC code but OK with no reason, a wallet-service
// reason, a player-service one and one nobody knows, and the other known
// reasons on the codes that carry a conflict: what writeCallError answered for
// wallet-service and writePlayerError for player-service, worked out from those
// two functions as they were.
var refusalRows = []struct {
	code           codes.Code
	reason         string
	wallet, player readAnswer
}{
	{codes.Canceled, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Canceled, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Canceled, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Canceled, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unknown, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unknown, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unknown, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unknown, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.InvalidArgument, "", readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}, readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}},
	{codes.InvalidArgument, "STALE_VERSION", readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}, readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}},
	{codes.InvalidArgument, "EMAIL_TAKEN", readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}, readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}},
	{codes.InvalidArgument, "NEW_REASON", readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}, readAnswer{http.StatusBadRequest, "BAD_REQUEST", msgUnreadable}},
	{codes.DeadlineExceeded, "", readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgWalletLate}, readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgPlayerLate}},
	{codes.DeadlineExceeded, "STALE_VERSION", readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgWalletLate}, readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgPlayerLate}},
	{codes.DeadlineExceeded, "EMAIL_TAKEN", readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgWalletLate}, readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgPlayerLate}},
	{codes.DeadlineExceeded, "NEW_REASON", readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgWalletLate}, readAnswer{http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", msgPlayerLate}},
	{codes.NotFound, "", readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoResource}, readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoProfile}},
	{codes.NotFound, "STALE_VERSION", readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoResource}, readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoProfile}},
	{codes.NotFound, "EMAIL_TAKEN", readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoResource}, readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoProfile}},
	{codes.NotFound, "NEW_REASON", readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoResource}, readAnswer{http.StatusNotFound, "NOT_FOUND", msgNoProfile}},
	{codes.AlreadyExists, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.AlreadyExists, "STALE_VERSION", readAnswer{http.StatusConflict, "STALE_VERSION", msgStaleVersion}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.AlreadyExists, "EMAIL_TAKEN", readAnswer{http.StatusConflict, "EMAIL_TAKEN", msgConflict}, readAnswer{http.StatusConflict, "EMAIL_TAKEN", msgEmailTaken}},
	{codes.AlreadyExists, "NEW_REASON", readAnswer{http.StatusConflict, "NEW_REASON", msgConflict}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.PermissionDenied, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.PermissionDenied, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.PermissionDenied, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.PermissionDenied, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.ResourceExhausted, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.ResourceExhausted, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.ResourceExhausted, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.ResourceExhausted, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.FailedPrecondition, "", readAnswer{http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED", msgKeyReused}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.FailedPrecondition, "STALE_VERSION", readAnswer{http.StatusConflict, "STALE_VERSION", msgStaleVersion}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.FailedPrecondition, "EMAIL_TAKEN", readAnswer{http.StatusConflict, "EMAIL_TAKEN", msgConflict}, readAnswer{http.StatusConflict, "EMAIL_TAKEN", msgEmailTaken}},
	{codes.FailedPrecondition, "NEW_REASON", readAnswer{http.StatusConflict, "NEW_REASON", msgConflict}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.Aborted, "", readAnswer{http.StatusConflict, "IN_PROGRESS", msgInProgress}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Aborted, "STALE_VERSION", readAnswer{http.StatusConflict, "STALE_VERSION", msgStaleVersion}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Aborted, "EMAIL_TAKEN", readAnswer{http.StatusConflict, "EMAIL_TAKEN", msgConflict}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Aborted, "NEW_REASON", readAnswer{http.StatusConflict, "NEW_REASON", msgConflict}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.OutOfRange, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.OutOfRange, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.OutOfRange, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.OutOfRange, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unimplemented, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unimplemented, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unimplemented, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unimplemented, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Internal, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Internal, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Internal, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Internal, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unavailable, "", readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}, readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}},
	{codes.Unavailable, "STALE_VERSION", readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}, readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}},
	{codes.Unavailable, "EMAIL_TAKEN", readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}, readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}},
	{codes.Unavailable, "NEW_REASON", readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}, readAnswer{http.StatusServiceUnavailable, "UNAVAILABLE", msgUnavailable}},
	{codes.DataLoss, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.DataLoss, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.DataLoss, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.DataLoss, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unauthenticated, "", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unauthenticated, "STALE_VERSION", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unauthenticated, "EMAIL_TAKEN", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.Unauthenticated, "NEW_REASON", readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.AlreadyExists, "DOMAIN_TAKEN", readAnswer{http.StatusConflict, "DOMAIN_TAKEN", msgDomainTaken}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.FailedPrecondition, "DOMAIN_TAKEN", readAnswer{http.StatusConflict, "DOMAIN_TAKEN", msgDomainTaken}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.Aborted, "DOMAIN_TAKEN", readAnswer{http.StatusConflict, "DOMAIN_TAKEN", msgDomainTaken}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.AlreadyExists, "BET_VOIDED", readAnswer{http.StatusConflict, "BET_VOIDED", msgBetVoided}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.FailedPrecondition, "BET_VOIDED", readAnswer{http.StatusConflict, "BET_VOIDED", msgBetVoided}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.Aborted, "BET_VOIDED", readAnswer{http.StatusConflict, "BET_VOIDED", msgBetVoided}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.AlreadyExists, "ALREADY_SETTLED_MANUALLY", readAnswer{http.StatusConflict, "ALREADY_SETTLED_MANUALLY", msgSettledByHand}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.FailedPrecondition, "ALREADY_SETTLED_MANUALLY", readAnswer{http.StatusConflict, "ALREADY_SETTLED_MANUALLY", msgSettledByHand}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgNotRegistered}},
	{codes.Aborted, "ALREADY_SETTLED_MANUALLY", readAnswer{http.StatusConflict, "ALREADY_SETTLED_MANUALLY", msgSettledByHand}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.AlreadyExists, "PLAYER_EXISTS", readAnswer{http.StatusConflict, "PLAYER_EXISTS", msgConflict}, readAnswer{http.StatusConflict, "PLAYER_EXISTS", msgPlayerExists}},
	{codes.FailedPrecondition, "PLAYER_EXISTS", readAnswer{http.StatusConflict, "PLAYER_EXISTS", msgConflict}, readAnswer{http.StatusConflict, "PLAYER_EXISTS", msgPlayerExists}},
	{codes.Aborted, "PLAYER_EXISTS", readAnswer{http.StatusConflict, "PLAYER_EXISTS", msgConflict}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
	{codes.AlreadyExists, "PLAYER_ERASED", readAnswer{http.StatusConflict, "PLAYER_ERASED", msgConflict}, readAnswer{http.StatusConflict, "PLAYER_ERASED", msgPlayerErased}},
	{codes.FailedPrecondition, "PLAYER_ERASED", readAnswer{http.StatusConflict, "PLAYER_ERASED", msgConflict}, readAnswer{http.StatusConflict, "PLAYER_ERASED", msgPlayerErased}},
	{codes.Aborted, "PLAYER_ERASED", readAnswer{http.StatusConflict, "PLAYER_ERASED", msgConflict}, readAnswer{http.StatusInternalServerError, "INTERNAL", msgFailed}},
}

// The one table answers every code and reason, for each service, as the two
// translators it replaced did: the status, the body's code and its message.
func TestRefusalOf(t *testing.T) {
	api := &API{logger: slog.New(slog.DiscardHandler)}
	for _, tt := range refusalRows {
		for s, want := range [services]readAnswer{walletService: tt.wallet, playerService: tt.player} {
			t.Run(fmt.Sprintf("%s %s %s", service(s), tt.code, tt.reason), func(t *testing.T) {
				w := httptest.NewRecorder()
				api.writeCallError(context.Background(), w, service(s), "Method", refusedBy(t, service(s), tt.code, tt.reason))
				var got problem
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
					t.Fatalf("body %s: %v", w.Body, err)
				}
				if w.Code != want.status || got.Code != want.code || got.Message != want.message {
					t.Errorf("%d %s %q, want %d %s %q", w.Code, got.Code, got.Message, want.status, want.code, want.message)
				}
			})
		}
	}
}
