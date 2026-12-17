package bff

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/MoloF/pocketbook/pkg/grpcx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// The codes of the answers BFF gives itself, in the body of an error.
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

// restOfStatus is the table of the errors of wallet-service: the status of
// a call, the status of the REST answer, its code and its message. A refusal
// by a rule of PlaceBet is not an error but an answer, 422 with its code,
// and is not here (MEC-CONTRACTS, MEC-BET-PLACEMENT).
//
// The message is the same for every answer of a status: the text of the
// status may be that of the transport, with an address inside the cluster,
// and no part of the canon makes it something a client reads. The text of a
// 5xx goes to the log.
var restOfStatus = map[codes.Code]struct {
	status        int
	code, message string
}{
	codes.FailedPrecondition: {http.StatusUnprocessableEntity, codeKeyReused, "the idempotency key was used for another request"},
	codes.Aborted:            {http.StatusConflict, codeInProgress, "a request with this idempotency key is still running, try again"},
	codes.InvalidArgument:    {http.StatusBadRequest, codeBadRequest, "the request cannot be read"},
	codes.NotFound:           {http.StatusNotFound, codeNotFound, "no such resource"},
	codes.Unavailable:        {http.StatusServiceUnavailable, codeUnavailable, "the service is not available now, try again"},
	codes.DeadlineExceeded:   {http.StatusGatewayTimeout, codeDeadlineExceeded, "the service did not answer in time, try again with the same key"},
}

// conflicts are the codes of the statuses that carry the reason of a
// conflict, and conflictMessages the message of each reason.
var (
	conflicts = map[codes.Code]bool{codes.Aborted: true, codes.FailedPrecondition: true, codes.AlreadyExists: true}

	conflictMessages = map[string]string{
		"STALE_VERSION":            "the settings were changed since they were read: read them again",
		"DOMAIN_TAKEN":             "another brand has this domain",
		"BET_VOIDED":               "the bet is voided",
		"ALREADY_SETTLED_MANUALLY": "the bet is settled by hand with another outcome",
	}
)

// writeCallError answers the error of a call of wallet-service and logs it.
// A status the table does not name is a failure of BFF or of the service:
// 500. The line of a 5xx holds the text of the status, which tells what
// failed. The text of a 4xx is left out: the service quotes there what the
// client sent, a body of 16 KiB included, and no body reaches a log line.
//
// A refusal the wallet gives a reason, in the ErrorInfo of its status, is a
// conflict with the state of what the request changes: 409 with the reason
// as the code (STALE_VERSION, DOMAIN_TAKEN, BET_VOIDED,
// ALREADY_SETTLED_MANUALLY).
func writeCallError(ctx context.Context, w http.ResponseWriter, logger *slog.Logger, method string, err error) {
	s := status.Convert(err)
	rest, found := restOfStatus[s.Code()]
	if !found {
		rest.status, rest.code, rest.message = http.StatusInternalServerError, codeInternal, "the request failed, try again"
	}
	if reason := grpcx.Reason(s.Err()); reason != "" && conflicts[s.Code()] {
		rest.status, rest.code, rest.message = http.StatusConflict, reason, conflictMessages[reason]
		if rest.message == "" {
			rest.message = "the request conflicts with the state of what it changes"
		}
	}
	if rest.status >= http.StatusInternalServerError {
		logger.WarnContext(ctx, "the call of wallet-service failed", "method", method, "code", s.Code().String(), "error", s.Message())
	} else {
		logger.InfoContext(ctx, "the call of wallet-service failed", "method", method, "code", s.Code().String())
	}
	writeProblem(w, rest.status, rest.code, rest.message)
}

func writeProblem(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, problem{Code: code, Message: message})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// protoJSON writes messages in the JSON mapping of Protobuf with the names of
// the contracts: amounts and odds are strings there, as the contracts write
// them, and never numbers.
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
