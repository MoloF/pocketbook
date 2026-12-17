package player

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// T-0015 AC-02, round 2 (tester), PR-100303: FindPlayer finds a player by
// the blind index alone, so it needs no key that opens the data. A service
// with the same key of the index and another master key cannot open the
// profile, and still finds the player. A search that unwraps a data key or
// opens a field, by s.open or by pii.Open directly, fails here; the counter
// of TestFindPlayerAnswersByTheIndexOnly sees s.open only.
func TestFindPlayerNeedsNoKeyOfTheData(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	email := ""
	if profile, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatal(err)
	} else {
		email = profile.GetProfile().GetEmail()
	}

	keys, err := pii.NewKeys([]byte(strings.Repeat("n", 32)), []byte(strings.Repeat("i", 32)))
	if err != nil {
		t.Fatal(err)
	}
	blind := NewService(f.pool, keys, playersTopic, []string{"USD", "EUR", "USDT"}, 2)
	if _, err := blind.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); status.Code(err) != codes.Internal {
		t.Fatalf("GetProfile with another master key = %v, want INTERNAL: the test needs a service that cannot open the data", err)
	}
	got, err := blind.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: strings.ToUpper(email)})
	if err != nil || got.GetPlayerId() != id.String() {
		t.Fatalf("FindPlayer with another master key = %v, %v, want %s by the index alone", got, err, id)
	}
}

// T-0015 AC-04, AC-05, round 2 (tester): FindPlayer, the one method that
// takes an email without a player, leaves no personal value in the log of
// the service, in its spans or in the text of its refusal, through the gRPC
// server of the service: a player found, an email of nobody, an erased
// player, an email that is no address and a brand that is no UUID.
// TestNoLogLineOrSpanOfACallHoldsPersonalData does not call FindPlayer.
func TestFindPlayerLeavesNoPersonalValueInItsLineOrSpan(t *testing.T) {
	f := newFixture(t)
	found, unknown, gone, notAnAddress := marker("found")+"@example.test", marker("unknown")+"@example.test", marker("gone")+"@example.test", marker("noaddress")
	f.register(found)
	erased := f.register(gone)
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: erased.String()}); err != nil {
		t.Fatal(err)
	}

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

	calls := []struct {
		brand, email string
		want         codes.Code
	}{
		{f.brand.String(), found, codes.OK},
		{f.brand.String(), unknown, codes.NotFound},
		{f.brand.String(), gone, codes.NotFound},
		{f.brand.String(), notAnAddress, codes.NotFound},
		{"brand", found, codes.NotFound},
	}
	var refusals []string
	for _, c := range calls {
		_, err := client.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: c.brand, Email: c.email})
		if status.Code(err) != c.want {
			t.Fatalf("FindPlayer = %v, want %s", err, c.want)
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
	if len(spans.GetSpans()) != len(calls) {
		t.Fatalf("%d spans, want one a call, %d", len(spans.GetSpans()), len(calls))
	}
	recorded, err := json.Marshal(spans.GetSpans())
	if err != nil {
		t.Fatal(err)
	}
	for _, place := range []struct{ name, data string }{
		{"the log", lines.String()},
		{"the spans", string(recorded) + fmt.Sprintf("%+v", spans.GetSpans())},
		{"the refusals", strings.Join(refusals, "\n")},
	} {
		for _, value := range []string{found, unknown, gone, notAnAddress} {
			for _, form := range []string{value, hex.EncodeToString([]byte(value)), base64.StdEncoding.EncodeToString([]byte(value))[:16]} {
				if strings.Contains(place.data, form) {
					t.Errorf("%s holds a personal value of %d bytes, in the form %q", place.name, len(value), form[:4]+"…")
				}
			}
		}
	}
}

// T-0015 AC-02, round 2 (tester): every field the service opens goes
// through s.open, the one place a test counts the decryptions; pii.Open is
// named once in the code of the service, where NewService sets s.open. A
// method that called pii.Open itself would open fields no counter sees: a
// FindPlayer that decrypts that way and ignores a failure passes every
// other test.
func TestEveryFieldIsOpenedThroughOpen(t *testing.T) {
	sources, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	files := token.NewFileSet()
	var named []string
	for _, path := range sources {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		piiName := ""
		for _, spec := range file.Imports {
			if importPath, _ := strconv.Unquote(spec.Path.Value); importPath == "github.com/MoloF/pocketbook/pkg/pii" {
				piiName = "pii"
				if spec.Name != nil {
					piiName = spec.Name.Name
				}
			}
		}
		if piiName == "" {
			continue
		}
		ast.Inspect(file, func(node ast.Node) bool {
			if selector, ok := node.(*ast.SelectorExpr); ok {
				if pkg, ok := selector.X.(*ast.Ident); ok && pkg.Name == piiName && selector.Sel.Name == "Open" {
					named = append(named, files.Position(selector.Pos()).String())
				}
			}
			return true
		})
	}
	if len(named) != 1 || !strings.HasPrefix(named[0], "service.go:") {
		t.Fatalf("pii.Open is named at %v, want once, in NewService of service.go", named)
	}
}
