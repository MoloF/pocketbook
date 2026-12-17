package player

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// T-0015 AC-04, AC-05: the calls of player-service leave no personal value
// in its log, in its spans or in the text of a refusal. Every method runs
// through the gRPC server of the service, with the logger of the project
// and a tracer that keeps its spans, on values with markers: a success, a
// refusal of the email, requests refused for their name, email or number of
// a document, and the reads after the erasure. Every call leaves its line,
// and no marker is found in it as it is, in hex or in base64.
func TestNoLogLineOrSpanOfACallHoldsPersonalData(t *testing.T) {
	f := newFixture(t)
	var lines bytes.Buffer
	spans := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	telemetry := obs.New(&lines, provider)
	listener, err := (&net.ListenConfig{}).Listen(f.ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewGRPCServer(listener, f.service, telemetry.Logger, telemetry.Tracer(), 5*time.Second, 64, 16<<10)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve()
	}()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	client := playerv1.NewPlayerServiceClient(conn)

	name, email, document := marker("name"), marker("email")+"@example.test", marker("doc")
	badEmail, longDocument := marker("bademail"), marker("longdoc")+strings.Repeat("9", 60)
	player, brand := uuid.Must(uuid.NewV7()).String(), f.brand.String()
	var refusals []string
	calls := []struct {
		name string
		call func() error
		want codes.Code
	}{
		{"Register", func() error {
			_, err := client.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: player, FullName: name, Email: email, Currency: "USD"})
			return err
		}, codes.OK},
		{"Register with the email of the brand", func() error {
			_, err := client.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: name, Email: strings.ToUpper(email), Currency: "USD"})
			return err
		}, codes.AlreadyExists},
		{"Register with an email that is no address", func() error {
			_, err := client.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: name, Email: badEmail, Currency: "USD"})
			return err
		}, codes.InvalidArgument},
		{"Register with a name of 201 bytes", func() error {
			_, err := client.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: name + strings.Repeat("n", 201), Email: email, Currency: "USD"})
			return err
		}, codes.InvalidArgument},
		{"GetProfile", func() error {
			_, err := client.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: brand, PlayerId: player})
			return err
		}, codes.OK},
		{"SetLimits", func() error {
			_, err := client.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: brand, PlayerId: player, Limits: &playerv1.Limits{DailyStake: "25"}})
			return err
		}, codes.OK},
		{"SubmitKyc", func() error {
			_, err := client.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: brand, PlayerId: player, DocumentNumber: document})
			return err
		}, codes.OK},
		{"SubmitKyc with a document of more than 64 bytes", func() error {
			_, err := client.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: brand, PlayerId: player, DocumentNumber: longDocument})
			return err
		}, codes.InvalidArgument},
		{"Erase", func() error {
			_, err := client.Erase(f.ctx, &playerv1.EraseRequest{BrandId: brand, PlayerId: player})
			return err
		}, codes.OK},
		{"GetProfile after the erasure", func() error {
			_, err := client.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: brand, PlayerId: player})
			return err
		}, codes.NotFound},
		{"Register after the erasure", func() error {
			_, err := client.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: player, FullName: name, Email: email, Currency: "USD"})
			return err
		}, codes.FailedPrecondition},
	}
	for _, c := range calls {
		err := c.call()
		if status.Code(err) != c.want {
			t.Fatalf("%s = %v, want %s", c.name, err, c.want)
		}
		if err != nil {
			refusals = append(refusals, status.Convert(err).Message())
		}
	}
	_ = conn.Close()
	_ = server.Shutdown(f.ctx)
	<-served

	if got := strings.Count(lines.String(), `"msg":"grpc request"`); got != len(calls) {
		t.Fatalf("the log has %d lines of calls, want %d: %s", got, len(calls), lines.String())
	}
	recorded, err := json.Marshal(spans.GetSpans())
	if err != nil {
		t.Fatal(err)
	}
	if len(spans.GetSpans()) != len(calls) {
		t.Fatalf("%d spans, want one a call, %d", len(spans.GetSpans()), len(calls))
	}
	for _, place := range []struct {
		name string
		data string
	}{
		{"the log", lines.String()},
		{"the spans", string(recorded) + fmt.Sprintf("%+v", spans.GetSpans())},
		{"the refusals", strings.Join(refusals, "\n")},
	} {
		for _, value := range []string{name, email, document, badEmail, longDocument} {
			for _, form := range []string{value, hex.EncodeToString([]byte(value)), base64.StdEncoding.EncodeToString([]byte(value))[:16]} {
				if strings.Contains(place.data, form) {
					t.Errorf("%s holds a personal value of %d bytes, in the form %q", place.name, len(value), form[:4]+"…")
				}
			}
		}
	}
}
