package player

import (
	"bytes"
	"context"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/pii"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of player-service run the service on a database of the stand
// built by the whole history of the service and reached through PgBouncer,
// under the role of the service. Most tests read the events from the
// outbox, where the transaction of the change puts them; the test of the
// whole service reads them from a Kafka topic of its own.

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

// testTimeout is the deadline of the context every test works under.
const testTimeout = 2 * time.Minute

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "player",
			Histories: standtest.ServiceHistories("player", "outbox"),
		},
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// fixture is one database with the service on it.
type fixture struct {
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	keys    *pii.Keys
	service *Service
	brand   uuid.UUID
	// opened counts the fields the service decrypted.
	opened atomic.Int64
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 5
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	keys, err := pii.NewKeys([]byte(strings.Repeat("m", 32)), []byte(strings.Repeat("i", 32)))
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{t: t, ctx: ctx, pool: pool, keys: keys, brand: uuid.Must(uuid.NewV7())}
	f.service = NewService(pool, keys, playersTopic, []string{"USD", "EUR", "USDT"}, 2)
	f.service.open = func(dataKey []byte, playerID, field string, sealed []byte) ([]byte, error) {
		f.opened.Add(1)
		return pii.Open(dataKey, playerID, field, sealed)
	}
	return f
}

// marker is a value no table, event or log may hold in the clear.
func marker(kind string) string {
	return "marker" + kind + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "")[:12]
}

// register registers a new player of the brand with the given email and a
// marked name, and returns its id.
func (f *fixture) register(email string) uuid.UUID {
	f.t.Helper()
	id := uuid.Must(uuid.NewV7())
	_, err := f.service.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(),
		BrandId:        f.brand.String(), PlayerId: id.String(), FullName: marker("name"), Email: email, Currency: "USD",
	})
	if err != nil {
		f.t.Fatalf("Register: %v", err)
	}
	// BFF has made the login: the registration is finished, as a sign-up
	// through BFF finishes it.
	if _, err := f.service.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		f.t.Fatalf("FinishRegistration: %v", err)
	}
	return id
}

// newKey is the Idempotency-Key of a sign-up of its own.
func newKey() string {
	return uuid.Must(uuid.NewV7()).String()
}

// events returns the PlayerUpdated the outbox holds for the player, in the
// order they were written.
func (f *fixture) events(playerID uuid.UUID) []*playerv1.PlayerUpdated {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT payload FROM outbox_events WHERE partition_key = $1 ORDER BY seq`, playerID.String())
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var events []*playerv1.PlayerUpdated
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			f.t.Fatal(err)
		}
		event := &playerv1.PlayerUpdated{}
		if err := proto.Unmarshal(payload, event); err != nil {
			f.t.Fatal(err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return events
}

// dump returns every row of every table of the schema player, as COPY
// writes them in the text form: bytea as hex.
func (f *fixture) dump() []byte {
	f.t.Helper()
	var tables []string
	rows, err := f.pool.Query(f.ctx, `SELECT tablename FROM pg_tables WHERE schemaname = 'player' ORDER BY 1`)
	if err != nil {
		f.t.Fatal(err)
	}
	tables, err = pgx.CollectRows(rows, pgx.RowTo[string])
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
