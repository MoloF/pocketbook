package obs

import (
	"strconv"

	"google.golang.org/grpc/codes"
)

// GRPCServerFailed reports whether code means the server failed the call:
// such a code marks the span as an error, as a 5xx does over HTTP, and the
// Collector keeps the trace. The other codes answer a request the client
// got wrong or sent at a bad time, a busy or reused key among them, and are
// no server error under OpenTelemetry's gRPC server conventions.
func GRPCServerFailed(code codes.Code) bool {
	switch code {
	case codes.Unknown, codes.DeadlineExceeded, codes.Unimplemented, codes.Internal, codes.Unavailable, codes.DataLoss:
		return true
	default:
		return false
	}
}

// grpcCodeNames holds the gRPC spec's code names, which rpc.status_code
// carries; grpc-go's Code.String spells them its own way.
var grpcCodeNames = map[codes.Code]string{
	codes.OK:                 "OK",
	codes.Canceled:           "CANCELLED",
	codes.Unknown:            "UNKNOWN",
	codes.InvalidArgument:    "INVALID_ARGUMENT",
	codes.DeadlineExceeded:   "DEADLINE_EXCEEDED",
	codes.NotFound:           "NOT_FOUND",
	codes.AlreadyExists:      "ALREADY_EXISTS",
	codes.PermissionDenied:   "PERMISSION_DENIED",
	codes.ResourceExhausted:  "RESOURCE_EXHAUSTED",
	codes.FailedPrecondition: "FAILED_PRECONDITION",
	codes.Aborted:            "ABORTED",
	codes.OutOfRange:         "OUT_OF_RANGE",
	codes.Unimplemented:      "UNIMPLEMENTED",
	codes.Internal:           "INTERNAL",
	codes.Unavailable:        "UNAVAILABLE",
	codes.DataLoss:           "DATA_LOSS",
	codes.Unauthenticated:    "UNAUTHENTICATED",
}

// GRPCCodeName returns code's name as rpc.status_code carries it, or its
// number for a code gRPC does not name.
func GRPCCodeName(code codes.Code) string {
	if name, found := grpcCodeNames[code]; found {
		return name
	}
	return strconv.Itoa(int(code))
}
