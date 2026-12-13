package bff

import (
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// No token, no header Authorization and no body reaches the log, whatever
// the answer: accepted, refused by the service, failed in the service,
// refused for the token, too large.
func TestTheLogHasNoTokenAndNoBody(t *testing.T) {
	b := newBFF(t, options{})
	token := player(b.now).sign(t)
	expired := player(b.now)
	expired.expires = b.now.Add(-60_000_000_000)
	expiredToken := expired.sign(t)
	const marker = "a-body-that-must-not-be-logged"
	body := strings.Replace(betBody, `"currency":"USD"`, `"currency":"`+marker+`"`, 1)

	for _, answer := range []struct {
		response *walletv1.PlaceBetResponse
		err      error
	}{
		{response: &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{}}}},
		{err: status.Error(codes.InvalidArgument, "the currency is not taken")},
		{err: status.Error(codes.Internal, "the request failed, try again")},
	} {
		b.wallet.answer("PlaceBet", answer.response, answer.err)
		b.do(t, request{method: http.MethodPost, path: "/bets", token: token, body: body, headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}})
	}
	b.do(t, request{method: http.MethodPost, path: "/bets", token: expiredToken, body: body, headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}})
	b.do(t, request{method: http.MethodPost, path: "/bets", token: token, body: `{"currency":"` + marker + strings.Repeat("x", 20_000) + `"}`, headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}})

	logs := b.logs.String()
	if strings.Count(logs, `"msg":"http request"`) != 5 {
		t.Fatalf("the log holds %d lines of requests, want 5: %s", strings.Count(logs, `"msg":"http request"`), logs)
	}
	if !strings.Contains(logs, "the call of wallet-service failed") {
		t.Errorf("the failure of the service left no line: %s", logs)
	}
	for _, secret := range []string{token, expiredToken, token[strings.LastIndex(token, ".")+1:], "Authorization", "Bearer", marker, "6f0c2a7e"} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log holds %.40q: %s", secret, logs)
		}
	}
}

// BFF faces the clients: a request starts a trace of its own, whatever
// traceparent it carries, so that a client cannot choose the trace_id of
// BFF and of the services behind it.
func TestARequestStartsATraceOfItsOwn(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	b := newBFF(t, options{provider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))})
	const clientTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: player(b.now).sign(t), headers: map[string]string{
		"traceparent": "00-" + clientTrace + "-00f067aa0ba902b7-01",
		"tracestate":  "client=chosen",
	}})
	if got != http.StatusOK {
		t.Fatalf("status %d, body %s", got, body)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "GET /balance" {
		t.Fatalf("the request left %d spans, want the one of GET /balance", len(spans))
	}
	span := spans[0]
	if span.Parent().IsValid() || span.SpanContext().TraceID().String() == clientTrace {
		t.Errorf("the span of the request is in the trace %s with the parent %s, want a trace of its own",
			span.SpanContext().TraceID(), span.Parent().SpanID())
	}
	if span.SpanContext().TraceState().Len() != 0 {
		t.Errorf("the span carries the tracestate %q of the client", span.SpanContext().TraceState())
	}
}
