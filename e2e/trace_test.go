package e2e

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// POST /bets reaches the ledger in one trace. BFF and wallet-service share
// one tracer provider here: BFF's request span, its client span, the server
// span in wallet-service and the ledger's hold span have one trace_id, and
// each has its parent in the trace, from the ledger up to the request.
func TestPlaceBet_traceToLedger(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	walletAddr, _ := startWallet(ctx, t, provider, logger, brand, player, selection)
	key := realmKey(t)
	jwks := jwksServer(t, key)
	bffURL := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	gambler := caller{t: t, ctx: ctx, url: bffURL, token: signToken(t, key, player.String(), brand.String())}

	if status, body := gambler.send(http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`); status != http.StatusOK {
		t.Fatalf("POST /deposits: status %d, body %s", status, body)
	}
	recorder.Reset()
	status, body := gambler.send(http.MethodPost, "/bets", betBody(selection, "10", "USD"))
	if status != http.StatusCreated {
		t.Fatalf("POST /bets: status %d, body %s", status, body)
	}

	spans := recorder.Ended()
	find := func(name string, kind trace.SpanKind) sdktrace.ReadOnlySpan {
		t.Helper()
		for _, span := range spans {
			if span.Name() == name && span.SpanKind() == kind {
				return span
			}
		}
		t.Fatalf("no %s span %q among %d spans: %v", kind, name, len(spans), names(spans))
		return nil
	}
	const placeBet = "/pocketbook.wallet.v1.WalletService/PlaceBet"
	request := find("POST /bets", trace.SpanKindServer)
	client := find(placeBet, trace.SpanKindClient)
	server := find(placeBet, trace.SpanKindServer)
	ledger := find("ledger.hold", trace.SpanKindInternal)

	traceID := request.SpanContext().TraceID()
	for _, span := range []sdktrace.ReadOnlySpan{client, server, ledger} {
		if span.SpanContext().TraceID() != traceID {
			t.Errorf("the span %s %q is in the trace %s, want the trace of the request, %s", span.SpanKind(), span.Name(), span.SpanContext().TraceID(), traceID)
		}
	}
	// Walk the parents from the ledger up: none may be missing.
	byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}
	for _, span := range spans {
		byID[span.SpanContext().SpanID()] = span
	}
	var chain []string
	for span := ledger; span != nil; {
		chain = append(chain, span.SpanKind().String()+" "+span.Name())
		if span.SpanContext().SpanID() == request.SpanContext().SpanID() {
			break
		}
		parent, found := byID[span.Parent().SpanID()]
		if !found {
			t.Fatalf("the chain from the ledger breaks after %v: the parent of %q is no span of the request", chain, span.Name())
		}
		span = parent
	}
	if client.Parent().SpanID() != request.SpanContext().SpanID() || server.Parent().SpanID() != client.SpanContext().SpanID() {
		t.Errorf("the chain from the ledger is %v, want the client span a child of the request and the server span a child of the client span", chain)
	}
	t.Logf("the chain from the ledger: %v", chain)
}

func names(spans []sdktrace.ReadOnlySpan) []string {
	var all []string
	for _, span := range spans {
		all = append(all, span.SpanKind().String()+" "+span.Name())
	}
	return all
}
