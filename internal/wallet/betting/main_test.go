package betting

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of the bets run the gRPC API of the module over an in-memory
// connection, on a database of the stand built by the whole history of
// wallet-service and reached through PgBouncer in transaction mode, as the
// service reaches it. The copy of the line is fed by the test; the copy of
// the player is the table, written by the same function the consumer of
// player.events calls.

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../../.."

// testTimeout is the deadline of the context every test works under.
const testTimeout = 2 * time.Minute

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "idem", "inbox", "outbox"),
		},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// clock is the clock the copy of the line counts its lag by.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// fixture is one database, the API on it and a client of the API, with a
// brand, a player and a selection ready to bet on.
type fixture struct {
	t      *testing.T
	ctx    context.Context
	pool   *pgxpool.Pool
	server *Server
	client walletv1.WalletServiceClient
	clock  *clock
	line   *Line

	brand, player, selection uuid.UUID
	// offset is the next offset of partition 0 of the line.
	offset int64
}

// staleAfter is how far behind the copy of the line may be.
const staleAfter = 5 * time.Second

// newFixture makes the fixture: the player active, without a daily limit,
// with 1000 USD; the selection open at 1.85; the line read up to date.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)

	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 20
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	f := &fixture{
		t: t, ctx: ctx, pool: pool,
		clock: &clock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)},
		brand: uuid.Must(uuid.NewV7()), player: uuid.Must(uuid.NewV7()), selection: uuid.Must(uuid.NewV7()),
	}
	f.line = NewLine(staleAfter, f.clock.Now)
	f.line.StartFrom(map[int32]int64{})

	f.server, err = NewServer(Config{
		Currencies: []string{"USD", "EUR", "USDT"},
		StakeMin:   mustAmount("1"),
		StakeMax:   mustAmount("1000"),
		Keys:       idem.DefaultConfig(),
		Topics:     DefaultTopics(),
	}, pool, f.line, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	f.client = serveOverBufconn(t, f.server)

	f.setPlayer(f.player, 1, playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE, "", false)
	f.setLine(f.selection, "1.85", linev1.MarketStatus_MARKET_STATUS_OPEN, 1)
	f.deposit(f.player, "USD", "1000")
	return f
}

// serveOverBufconn serves the API on an in-memory listener and returns a
// client of it. Both are stopped when the test ends.
func serveOverBufconn(t *testing.T, api walletv1.WalletServiceServer) walletv1.WalletServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	walletv1.RegisterWalletServiceServer(server, api)
	go func() { _ = server.Serve(listener) }()

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
	})
	return walletv1.NewWalletServiceClient(conn)
}

// setPlayer applies a state of a player, as the consumer of player.events
// does.
func (f *fixture) setPlayer(player uuid.UUID, version int64, status playerv1.PlayerStatus, dailyStake string, deleted bool) {
	f.t.Helper()
	f.setPlayerOfBrand(f.brand, player, version, status, dailyStake, deleted)
}

func (f *fixture) setPlayerOfBrand(brand, player uuid.UUID, version int64, status playerv1.PlayerStatus, dailyStake string, deleted bool) {
	f.t.Helper()
	_, err := ApplyPlayer(f.ctx, f.pool, playerUpdated(brand, player, version, status, dailyStake, deleted))
	if err != nil {
		f.t.Fatal(err)
	}
}

func playerUpdated(brand, player uuid.UUID, version int64, status playerv1.PlayerStatus, dailyStake string, deleted bool) *playerv1.PlayerUpdated {
	return &playerv1.PlayerUpdated{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, BrandId: brand.String(), OccurredAt: timestamppb.Now()},
		PlayerId: player.String(),
		Status:   status,
		Currency: "USD",
		Limits:   &playerv1.Limits{DailyStake: dailyStake},
		Deleted:  deleted,
	}
}

// setLine applies a state of a selection on partition 0, as its reader
// does, with the reader at the end of the partition.
func (f *fixture) setLine(selection uuid.UUID, odds string, status linev1.MarketStatus, version int64) {
	f.t.Helper()
	at := Position{Partition: 0, Offset: f.offset, Written: f.clock.Now(), End: f.offset + 1}
	f.offset++
	if err := f.line.Apply(lineUpdated(selection, odds, status, version), at); err != nil {
		f.t.Fatal(err)
	}
}

func lineUpdated(selection uuid.UUID, odds string, status linev1.MarketStatus, version int64) *linev1.LineUpdated {
	return &linev1.LineUpdated{
		Envelope:     &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version},
		SelectionId:  selection.String(),
		Odds:         odds,
		MarketStatus: status,
	}
}

func (f *fixture) deposit(player uuid.UUID, currency, amount string) {
	f.t.Helper()
	_, err := f.client.Deposit(f.ctx, &walletv1.DepositRequest{
		BrandId: f.brand.String(), PlayerId: player.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(), Amount: amount, Currency: currency,
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

// request is a PlaceBet of the player on the selection: 10 USD at 1.85,
// version 1, under a new key.
func (f *fixture) request() *walletv1.PlaceBetRequest {
	return &walletv1.PlaceBetRequest{
		BrandId:        f.brand.String(),
		PlayerId:       f.player.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(),
		Selections:     []*betv1.BetSelection{{SelectionId: f.selection.String(), Odds: "1.85", OddsVersion: 1}},
		Stake:          "10",
		Currency:       "USD",
	}
}

func (f *fixture) place(req *walletv1.PlaceBetRequest) (*walletv1.PlaceBetResponse, error) {
	return f.client.PlaceBet(f.ctx, req)
}

// count runs a query that counts rows.
func (f *fixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, query, args...).Scan(&n); err != nil {
		f.t.Fatalf("%s: %v", query, err)
	}
	return n
}

// written is everything a bet writes, counted: the rows of the keys, the
// bets and their selections, the holds, the events, and what the player has
// staked today in USD.
type written struct {
	keys, answers, bets, selections, holds, events int
	staked                                         string
}

func (f *fixture) written() written {
	f.t.Helper()
	var staked string
	err := f.pool.QueryRow(f.ctx, `SELECT coalesce((SELECT staked::text FROM bet.player_daily_stakes WHERE player_id = $1 AND currency = 'USD'), 'none')`, f.player).Scan(&staked)
	if err != nil {
		f.t.Fatal(err)
	}
	return written{
		keys:       f.count(`SELECT count(*) FROM idempotency_keys`),
		answers:    f.count(`SELECT count(*) FROM idempotency_keys WHERE completed_at IS NOT NULL`),
		bets:       f.count(`SELECT count(*) FROM bet.bets`),
		selections: f.count(`SELECT count(*) FROM bet.bet_selections`),
		holds:      f.count(`SELECT count(*) FROM wallet.ledger_tx WHERE kind = 'hold'`),
		events:     f.count(`SELECT count(*) FROM outbox_events`),
		staked:     staked,
	}
}

// cash returns the cash of the player in USD.
func (f *fixture) cash() string {
	f.t.Helper()
	balance, err := f.client.GetBalance(f.ctx, &walletv1.GetBalanceRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), Currency: "USD"})
	if err != nil {
		f.t.Fatal(err)
	}
	return balance.GetBalance().GetAvailable()
}
