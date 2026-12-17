package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/pkg/grpcx"
)

// The codes of the answers BFF gives itself, in an error's body.
const (
	codeUnauthenticated  = "UNAUTHENTICATED"
	codeForbidden        = "FORBIDDEN"
	codeRateLimited      = "RATE_LIMITED"
	codeOverloaded       = "OVERLOADED"
	codeBadRequest       = "BAD_REQUEST"
	codeTooLarge         = "REQUEST_TOO_LARGE"
	codeNotFound         = "NOT_FOUND"
	codeKeyReused        = "IDEMPOTENCY_KEY_REUSED"
	codeInProgress       = "IN_PROGRESS"
	codeUnavailable      = "UNAVAILABLE"
	codeDeadlineExceeded = "DEADLINE_EXCEEDED"
	codeInternal         = "INTERNAL"
)

// problem is the body of every answer that is not a success: a code a client
// can branch on and a message for a person.
type problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// service is a domain service BFF calls: the column it reads in the tables
// below.
type service int

const (
	walletService service = iota
	playerService
	services
)

func (s service) String() string {
	return [services]string{walletService: "wallet-service", playerService: "player-service"}[s]
}

// refusal is the REST answer to a refused call.
type refusal struct {
	status        int
	code, message string
}

var (
	badRequest    = refusal{http.StatusBadRequest, codeBadRequest, "the request cannot be read"}
	unavailable   = refusal{http.StatusServiceUnavailable, codeUnavailable, "the service is not available now, try again"}
	failed        = refusal{http.StatusInternalServerError, codeInternal, "the request failed, try again"}
	notRegistered = refusal{http.StatusInternalServerError, codeInternal, "the profile cannot be registered"}
)

// refusals is the one table of refused calls: a row per gRPC code, a column
// per service; a code without a row is failed. The message is fixed per
// cell: a status's text may be the transport's, with an address inside the
// cluster, and reaches only the log. A PlaceBet refused by a rule is an
// answer, not an error, and is not here.
var refusals = map[codes.Code][services]refusal{
	codes.InvalidArgument: {walletService: badRequest, playerService: badRequest},
	codes.NotFound: {
		walletService: {http.StatusNotFound, codeNotFound, "no such resource"},
		playerService: {http.StatusNotFound, codeNotFound, "no profile of this player"},
	},
	codes.Unavailable: {walletService: unavailable, playerService: unavailable},
	codes.DeadlineExceeded: {
		walletService: {http.StatusGatewayTimeout, codeDeadlineExceeded, "the service did not answer in time, try again with the same key"},
		playerService: {http.StatusGatewayTimeout, codeDeadlineExceeded, "the service did not answer in time, try again"},
	},
	// Without a reason, these two are about wallet-service's idempotency
	// key, which player-service never refuses.
	codes.FailedPrecondition: {
		walletService: {http.StatusUnprocessableEntity, codeKeyReused, "the idempotency key was used for another request"},
		playerService: notRegistered,
	},
	codes.Aborted: {
		walletService: {http.StatusConflict, codeInProgress, "a request with this idempotency key is still running, try again"},
		playerService: failed,
	},
	codes.AlreadyExists: {walletService: failed, playerService: notRegistered},
}

// conflict is how a service marks a conflict with the state the request
// would change: a reason in the ErrorInfo of a status whose code is in codes.
// Such a refusal is 409 with the reason as its code, and a repeat of the
// request would get it again.
type conflict struct {
	codes []codes.Code
	// reasons are the reasons the service gives, with their messages.
	reasons map[string]string
	// otherReason is the message of a reason missing from reasons. Empty, such
	// a reason leaves the code's answer as it is.
	otherReason string
}

var conflicts = [services]conflict{
	walletService: {
		codes: []codes.Code{codes.Aborted, codes.FailedPrecondition, codes.AlreadyExists},
		reasons: map[string]string{
			"STALE_VERSION":            "the settings were changed since they were read: read them again",
			"DOMAIN_TAKEN":             "another brand has this domain",
			"BET_VOIDED":               "the bet is voided",
			"ALREADY_SETTLED_MANUALLY": "the bet is settled by hand with another outcome",
		},
		// A reason BFF does not know yet is still a conflict, never a key to
		// try again.
		otherReason: "the request conflicts with the state of what it changes",
	},
	playerService: {
		codes: []codes.Code{codes.AlreadyExists, codes.FailedPrecondition},
		reasons: map[string]string{
			"PLAYER_EXISTS": "the player is registered already",
			"EMAIL_TAKEN":   "another player of the brand has this email",
			"PLAYER_ERASED": "the player was erased",
		},
	},
}

// refusalOf is the answer to a call of s that ended with err.
func refusalOf(s service, err error) refusal {
	st := status.Convert(err)
	answer := failed
	if row, found := refusals[st.Code()]; found {
		answer = row[s]
	}
	c := conflicts[s]
	reason := grpcx.Reason(st.Err())
	if reason == "" || !slices.Contains(c.codes, st.Code()) {
		return answer
	}
	if message, known := c.reasons[reason]; known {
		return refusal{http.StatusConflict, reason, message}
	}
	if c.otherReason != "" {
		return refusal{http.StatusConflict, reason, c.otherReason}
	}
	return answer
}

// writeCallError answers a refused call of s and logs it. The line of a 5xx
// holds the status's text, which tells what failed; that of a 4xx leaves it
// out: wallet-service quotes there what the client sent, and no body
// reaches a log line.
func (a *API) writeCallError(ctx context.Context, w http.ResponseWriter, s service, method string, err error) {
	answer := refusalOf(s, err)
	code := status.Code(err).String()
	if answer.status >= http.StatusInternalServerError {
		a.logger.WarnContext(ctx, "the call of "+s.String()+" failed", "method", method, "code", code, "error", status.Convert(err).Message())
	} else {
		a.logger.InfoContext(ctx, "the call of "+s.String()+" failed", "method", method, "code", code)
	}
	writeProblem(w, answer.status, answer.code, answer.message)
}

func writeProblem(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, problem{Code: code, Message: message})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// protoJSON writes messages in Protobuf's JSON mapping with the contracts'
// field names: amounts and odds are strings there, never numbers.
var protoJSON = protojson.MarshalOptions{UseProtoNames: true}

// writeProto answers with a message of the contracts.
func writeProto(w http.ResponseWriter, status int, message proto.Message) {
	body, err := protoJSON.Marshal(message)
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, codeInternal, "the answer could not be written")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
