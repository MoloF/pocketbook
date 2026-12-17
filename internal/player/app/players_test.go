package app_test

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
	"io/fs"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
	"github.com/MoloF/pocketbook/internal/player/grpcapi"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// The operations that work on the database at once are MaxInFlight at the
// most: one above them waits for its turn within its deadline and takes no
// connection. With one turn, a read held in its transaction keeps a second
// read out of the database until the second's deadline ends it; the first
// one then finishes.
func TestPlayers_waitsForTurn(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	cfg := testConfig()
	cfg.MaxInFlight = 1
	players, api := f.serve(cfg, f.keys)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	var released sync.Once
	letGo := func() { released.Do(func() { close(release) }) }
	// A failure lets the first call go too, or the pool would wait for it.
	defer letGo()
	players.SetBeforeAccess(func(ctx context.Context) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	request := &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}
	first := make(chan error, 1)
	go func() {
		_, err := api.GetProfile(f.ctx, request)
		first <- err
	}()
	<-entered

	// The second call has a deadline of a second, which it spends waiting
	// for its turn: however long it is, the turn is never free before it.
	ctx, cancel := context.WithTimeout(f.ctx, time.Second)
	defer cancel()
	if _, err := api.GetProfile(ctx, request); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("a second call while the one turn is taken = %v, want DEADLINE_EXCEEDED", err)
	}
	select {
	case <-entered:
		t.Fatal("a second call reached the database while the one turn was taken")
	default:
	}
	letGo()
	if err := <-first; err != nil {
		t.Fatalf("the first call: %v", err)
	}
}

// recorder is the fixture's API behind the service's gRPC server, with the
// log lines and the spans the server writes.
type recorder struct {
	client playerv1.PlayerServiceClient
	lines  bytes.Buffer
	spans  *tracetest.InMemoryExporter
	// stop stops the server and waits for its last line.
	stop func()
}

// record serves the fixture's API through the service's gRPC server, with
// the project's logger and a tracer that keeps its spans.
func (f *fixture) record() *recorder {
	f.t.Helper()
	r := &recorder{spans: tracetest.NewInMemoryExporter()}
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(r.spans))
	f.t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	telemetry := obs.New(&r.lines, provider)
	listener, err := (&net.ListenConfig{}).Listen(f.ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		f.t.Fatal(err)
	}
	server, err := grpcapi.NewGRPCServer(listener, f.api, telemetry.Logger, telemetry.Tracer(), 5*time.Second, 64, 16<<10)
	if err != nil {
		f.t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve()
	}()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		f.t.Fatal(err)
	}
	r.client = playerv1.NewPlayerServiceClient(conn)
	r.stop = func() {
		_ = conn.Close()
		_ = server.Shutdown(f.ctx)
		<-served
	}
	return r
}

// checkNoPersonalValue stops the server and checks that every call left
// its log line and its span, and that no value is in the log, the spans or
// the refusals' texts as it is, in hex or in base64.
func (r *recorder) checkNoPersonalValue(t *testing.T, calls int, refusals []string, values ...string) {
	t.Helper()
	r.stop()
	if got := strings.Count(r.lines.String(), `"msg":"grpc request"`); got != calls {
		t.Fatalf("the log has %d lines of calls, want %d: %s", got, calls, r.lines.String())
	}
	if len(r.spans.GetSpans()) != calls {
		t.Fatalf("%d spans, want one a call, %d", len(r.spans.GetSpans()), calls)
	}
	recorded, err := json.Marshal(r.spans.GetSpans())
	if err != nil {
		t.Fatal(err)
	}
	for _, place := range []struct{ name, data string }{
		{"the log", r.lines.String()},
		{"the spans", string(recorded) + fmt.Sprintf("%+v", r.spans.GetSpans())},
		{"the refusals", strings.Join(refusals, "\n")},
	} {
		for _, value := range values {
			for _, form := range []string{value, hex.EncodeToString([]byte(value)), base64.StdEncoding.EncodeToString([]byte(value))[:16]} {
				if strings.Contains(place.data, form) {
					t.Errorf("%s holds a personal value of %d bytes, in the form %q", place.name, len(value), form[:4]+"…")
				}
			}
		}
	}
}

// A call leaves no personal value in the service's log, in its spans or in
// a refusal's text. Every method runs through the service's gRPC server on
// marked values: a success, a refusal of the email, requests refused for
// their name, email or document, and the reads after the erasure. Every
// call leaves its line, and no marker is in it as it is, in hex or in
// base64.
func TestPlayers_noPersonalDataInLogs(t *testing.T) {
	f := newFixture(t)
	r := f.record()
	name, email, document := marker("name"), marker("email")+"@example.test", marker("doc")
	badEmail, longDocument := marker("bademail"), marker("longdoc")+strings.Repeat("9", 60)
	newID := func() string { return uuid.Must(uuid.NewV7()).String() }
	client, player, brand := r.client, newID(), f.brand.String()
	register := func(player, name, email string) error {
		_, err := client.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: player, FullName: name, Email: email, Currency: "USD"})
		return err
	}
	getProfile := func() error {
		_, err := client.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: brand, PlayerId: player})
		return err
	}
	submitKyc := func(document string) error {
		_, err := client.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: brand, PlayerId: player, DocumentNumber: document})
		return err
	}
	calls := []struct {
		name string
		call func() error
		want codes.Code
	}{
		{"Register", func() error { return register(player, name, email) }, codes.OK},
		{"Register with the email of the brand", func() error { return register(newID(), name, strings.ToUpper(email)) }, codes.AlreadyExists},
		{"Register with an email that is no address", func() error { return register(newID(), name, badEmail) }, codes.InvalidArgument},
		{"Register with a name of 201 bytes", func() error { return register(newID(), name+strings.Repeat("n", 201), email) }, codes.InvalidArgument},
		{"GetProfile", getProfile, codes.OK},
		{"SetLimits", func() error {
			_, err := client.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: brand, PlayerId: player, Limits: &playerv1.Limits{DailyStake: "25"}})
			return err
		}, codes.OK},
		{"SubmitKyc", func() error { return submitKyc(document) }, codes.OK},
		{"SubmitKyc with a document of more than 64 bytes", func() error { return submitKyc(longDocument) }, codes.InvalidArgument},
		{"Erase", func() error {
			_, err := client.Erase(f.ctx, &playerv1.EraseRequest{BrandId: brand, PlayerId: player})
			return err
		}, codes.OK},
		{"GetProfile after the erasure", getProfile, codes.NotFound},
		{"Register after the erasure", func() error { return register(player, name, email) }, codes.FailedPrecondition},
	}
	var refusals []string
	for _, c := range calls {
		err := c.call()
		if status.Code(err) != c.want {
			t.Fatalf("%s = %v, want %s", c.name, err, c.want)
		}
		if err != nil {
			refusals = append(refusals, status.Convert(err).Message())
		}
	}
	r.checkNoPersonalValue(t, len(calls), refusals, name, email, document, badEmail, longDocument)
}

// FindPlayer, the one method that takes an email without a player, leaves
// no personal value in the service's log, in its spans or in its refusal's
// text, through the service's gRPC server: a player found, an email of
// nobody, an erased player, an email that is no address and a brand that
// is no UUID.
func TestFindByEmail_noPersonalDataInLogs(t *testing.T) {
	f := newFixture(t)
	found, unknown, gone, notAnAddress := marker("found")+"@example.test", marker("unknown")+"@example.test", marker("gone")+"@example.test", marker("noaddress")
	f.register(found)
	f.erase(f.register(gone))

	r := f.record()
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
		_, err := r.client.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: c.brand, Email: c.email})
		if status.Code(err) != c.want {
			t.Fatalf("FindPlayer = %v, want %s", err, c.want)
		}
		if err != nil {
			refusals = append(refusals, status.Convert(err).Message())
		}
	}
	r.checkNoPersonalValue(t, len(calls), refusals, found, unknown, gone, notAnAddress)
}

// Every field the service opens goes through the opener NewPlayers sets,
// the one place a test counts the decryptions: pii.Open is named once in
// the whole service's code, in app/players.go. Code that called pii.Open
// itself would open fields no counter sees: a FindPlayer that decrypts that
// way and ignores a failure passes every other test.
func TestNewPlayers_oneOpener(t *testing.T) {
	files := token.NewFileSet()
	var named []string
	err := filepath.WalkDir("..", func(path string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case entry.IsDir() && entry.Name() == "testdata":
			return filepath.SkipDir
		case entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go"):
			return nil
		}
		file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		named = append(named, piiOpens(files, file)...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(named) != 1 || !strings.HasPrefix(named[0], filepath.Join("..", "app", "players.go")+":") {
		t.Fatalf("pii.Open is named at %v, want once, in NewPlayers of app/players.go", named)
	}
}

// piiOpens lists where file names pii.Open, under whatever name it imports
// pkg/pii.
func piiOpens(files *token.FileSet, file *ast.File) []string {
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
		return nil
	}
	var named []string
	ast.Inspect(file, func(node ast.Node) bool {
		if selector, ok := node.(*ast.SelectorExpr); ok {
			if pkg, ok := selector.X.(*ast.Ident); ok && pkg.Name == piiName && selector.Sel.Name == "Open" {
				named = append(named, files.Position(selector.Pos()).String())
			}
		}
		return true
	})
	return named
}
