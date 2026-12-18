package app_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/app"
	"github.com/MoloF/pocketbook/internal/player/grpcapi"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pii"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The scenarios are tested as BFF calls them: through the methods of the
// gRPC API, called in the test's goroutine, on a stand database built by the
// service's whole migration history and reached through PgBouncer under the
// service's role. The events are read from the outbox, where the change's
// transaction puts them.

// repoRoot is the repository's root from this package's directory.
const repoRoot = "../../.."

// testTimeout bounds the context every test works under.
const testTimeout = 2 * time.Minute

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "player",
			Histories: standtest.ServiceHistories("player", "outbox"),
		},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// testConfig is what the fixture's scenarios run by.
func testConfig() app.Config {
	var currencies []money.Currency
	for _, code := range []string{"USD", "EUR", "USDT"} {
		currency, err := money.ParseCurrency(code)
		if err != nil {
			panic(err)
		}
		currencies = append(currencies, currency)
	}
	return app.Config{
		Topic:       "player.events",
		Currencies:  currencies,
		MaxInFlight: 2,
		SignupTTL:   24 * time.Hour,
	}
}

// fixture is one database with the scenarios and their API on it.
type fixture struct {
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	keys    *pii.Keys
	players *app.Players
	api     *grpcapi.Server
	brand   uuid.UUID
	// opened counts the fields the scenarios decrypted.
	opened atomic.Int64
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	f := &fixture{t: t, ctx: ctx, pool: theStand.NewPool(ctx, t, 5), keys: testKeys(t, "m"), brand: uuid.Must(uuid.NewV7())}
	f.players, f.api = f.serve(testConfig(), f.keys)
	return f
}

// testKeys derives the keys from a master secret of one repeated letter and
// the fixture's index secret.
func testKeys(t *testing.T, master string) *pii.Keys {
	t.Helper()
	keys, err := pii.NewKeys([]byte(strings.Repeat(master, 32)), []byte(strings.Repeat("i", 32)))
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// serve returns scenarios and their API on the fixture's pool, by cfg and
// keys, counting their decryptions in f.opened.
func (f *fixture) serve(cfg app.Config, keys *pii.Keys) (*app.Players, *grpcapi.Server) {
	players := app.NewPlayers(cfg, f.pool, keys)
	players.SetOpen(func(dataKey []byte, playerID, field string, sealed []byte) ([]byte, error) {
		f.opened.Add(1)
		return pii.Open(dataKey, playerID, field, sealed)
	})
	return players, grpcapi.NewServer(players)
}

// inBrand is the fixture over the same database and API for another brand.
func (f *fixture) inBrand(brand uuid.UUID) *fixture {
	return &fixture{t: f.t, ctx: f.ctx, pool: f.pool, keys: f.keys, players: f.players, api: f.api, brand: brand}
}

// marker is a value no table, event or log may hold in the clear.
func marker(kind string) string {
	return "marker" + kind + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "")[:12]
}

// newKey is the Idempotency-Key of a sign-up of its own.
func newKey() string {
	return uuid.Must(uuid.NewV7()).String()
}

// register registers and finishes a new player of the brand with the email
// and a marked name, as a sign-up through BFF does, and returns its id.
func (f *fixture) register(email string) uuid.UUID {
	f.t.Helper()
	id := uuid.Must(uuid.NewV7())
	_, err := f.api.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(),
		BrandId:        f.brand.String(), PlayerId: id.String(), FullName: marker("name"), Email: email, Currency: "USD",
	})
	if err != nil {
		f.t.Fatalf("Register: %v", err)
	}
	if _, err := f.api.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		f.t.Fatalf("FinishRegistration: %v", err)
	}
	return id
}

// signUp registers a player of the brand with the key, as BFF does before
// it makes the login, and leaves the registration unfinished.
func (f *fixture) signUp(key, name, email string) (*playerv1.RegisterResponse, error) {
	f.t.Helper()
	return f.api.Register(f.ctx, &playerv1.RegisterRequest{
		BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(),
		FullName: name, Email: email, Currency: "USD", IdempotencyKey: key,
	})
}

// erase erases the player of the brand and fails the test on an error.
func (f *fixture) erase(player uuid.UUID) *playerv1.EraseResponse {
	f.t.Helper()
	erased, err := f.api.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: player.String()})
	if err != nil {
		f.t.Fatalf("Erase: %v", err)
	}
	return erased
}

// found is the player FindPlayer finds by the email, uuid.Nil for none.
func (f *fixture) found(email string) uuid.UUID {
	f.t.Helper()
	got, err := f.api.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email})
	if status.Code(err) == codes.NotFound {
		return uuid.Nil
	}
	if err != nil {
		f.t.Fatalf("FindPlayer: %v", err)
	}
	return uuid.MustParse(got.GetPlayerId())
}

// events returns the PlayerUpdated the outbox holds for the player, in the
// order they were written.
func (f *fixture) events(playerID uuid.UUID) []*playerv1.PlayerUpdated {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT payload FROM outbox_events WHERE partition_key = $1 ORDER BY seq`, playerID.String())
	if err != nil {
		f.t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		f.t.Fatal(err)
	}
	events := make([]*playerv1.PlayerUpdated, len(payloads))
	for i, payload := range payloads {
		events[i] = &playerv1.PlayerUpdated{}
		if err := proto.Unmarshal(payload, events[i]); err != nil {
			f.t.Fatal(err)
		}
	}
	return events
}

// count runs a query of one number.
func (f *fixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, query, args...).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// dump returns every row of every table of the schema player, as COPY
// writes them in the text form: bytea as hex.
func (f *fixture) dump() []byte {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT tablename FROM pg_tables WHERE schemaname = 'player' ORDER BY 1`)
	if err != nil {
		f.t.Fatal(err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		f.t.Fatal(err)
	}
	if len(tables) < 5 {
		f.t.Fatalf("the schema player has the tables %v", tables)
	}
	conn, err := f.pool.Acquire(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	defer conn.Release()
	var out bytes.Buffer
	for _, table := range tables {
		if _, err := conn.Conn().PgConn().CopyTo(f.ctx, &out, "COPY player."+table+" TO STDOUT"); err != nil {
			f.t.Fatal(err)
		}
	}
	return out.Bytes()
}

// codeAndReason are a status's code and its ErrorInfo's reason.
func codeAndReason(err error) (codes.Code, string) {
	s := status.Convert(err)
	return s.Code(), reasonOf(err)
}

// reasonOf is the reason of the error's ErrorInfo, empty without one.
func reasonOf(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(interface{ GetReason() string }); ok {
			return info.GetReason()
		}
	}
	return ""
}

// noForms fails the test when data holds a value as it is or in hex.
func noForms(t *testing.T, where string, data []byte, values ...string) {
	t.Helper()
	for _, value := range values {
		for _, form := range []string{value, hex.EncodeToString([]byte(value)), strings.ToUpper(hex.EncodeToString([]byte(value)))} {
			if bytes.Contains(data, []byte(form)) {
				t.Errorf("%s holds a personal value (%d bytes) in the clear or in hex", where, len(value))
			}
		}
	}
}
