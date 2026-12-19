package app_test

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
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/grpcapi"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The scenarios are tested as BFF calls them: through the gRPC API over an
// in-memory connection, on a stand database built by wallet-service's whole
// migration history and reached through PgBouncer in transaction mode. The
// test feeds the line's copy; the players' copy is its table, written as
// the consumer of player.events writes it.

// repoRoot is the repository's root from this package's directory.
const repoRoot = "../../.."

// testTimeout bounds the context every test works under.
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

// clock is the clock the line's copy counts its lag by.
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
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	cfg     app.Config
	wallet  *app.Wallet
	server  *grpcapi.Server
	client  walletv1.WalletServiceClient
	players *app.Players
	clock   *clock
	line    *betting.Line
	// ledger counts the ledger's operations of the API and of the
	// settlements' applier alike, as in the service.
	ledger *app.LedgerMetrics

	brand, player, selection uuid.UUID
	// offset is partition 0's next offset in the line.
	offset int64
}

// staleAfter is how far behind the line's copy may be.
const staleAfter = 5 * time.Second

// discard is the logger of the API under test.
var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// testConfig is the configuration the fixture's API runs by.
func testConfig() app.Config {
	return app.Config{
		Currencies: []money.Currency{mustCurrency("USD"), mustCurrency("EUR"), mustCurrency("USDT")},
		StakeMin:   mustAmount("1"),
		StakeMax:   mustAmount("1000"),
		Keys:       idem.DefaultConfig(),
		Topics:     app.DefaultTopics(),
	}
}

// newFixture makes the fixture: the player active, without a daily limit,
// with 1000 USD; the selection open at 1.85; the line read up to date.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)

	pool := theStand.NewPool(ctx, t, 20)
	f := &fixture{
		t: t, ctx: ctx, pool: pool, cfg: testConfig(),
		players: app.NewPlayers(pool),
		clock:   &clock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)},
		ledger:  app.NewLedgerMetrics(),
		brand:   uuid.Must(uuid.NewV7()), player: uuid.Must(uuid.NewV7()), selection: uuid.Must(uuid.NewV7()),
	}
	f.line = betting.NewLine(staleAfter, f.clock.Now)
	f.line.StartFrom(map[int32]int64{})
	f.wallet, f.server, f.client = serve(t, f.cfg, pool, f.line, f.ledger)

	f.setPlayer(f.player, 1, playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE, "", false)
	f.setLine(f.selection, "1.85", linev1.MarketStatus_MARKET_STATUS_OPEN, 1)
	f.deposit(f.player, "USD", "1000")
	return f
}

// reconfigure serves the API again, on the same pool and line, by a changed
// copy of the configuration.
func (f *fixture) reconfigure(change func(*app.Config)) {
	f.t.Helper()
	change(&f.cfg)
	f.wallet, f.server, f.client = serve(f.t, f.cfg, f.pool, f.line, f.ledger)
}

// useLine serves the API again, on the same pool, with another line's copy.
func (f *fixture) useLine(line *betting.Line) {
	f.t.Helper()
	f.line = line
	f.wallet, f.server, f.client = serve(f.t, f.cfg, f.pool, f.line, f.ledger)
}

// serve makes the scenarios and the API on the pool and serves the API on an
// in-memory listener. Both ends stop when the test ends.
func serve(
	t *testing.T, cfg app.Config, pool *pgxpool.Pool, line *betting.Line, ledger *app.LedgerMetrics,
) (*app.Wallet, *grpcapi.Server, walletv1.WalletServiceClient) {
	t.Helper()
	wallet, err := app.NewWallet(cfg, pool, line, ledger)
	if err != nil {
		t.Fatal(err)
	}
	api := grpcapi.NewServer(wallet, discard)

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
	return wallet, api, walletv1.NewWalletServiceClient(conn)
}

// newSettler returns the settlements' applier on the fixture's pool.
func (f *fixture) newSettler() *app.Settler {
	f.t.Helper()
	settler, err := app.NewSettler(app.DefaultTopics(), f.pool, f.ledger, discard)
	if err != nil {
		f.t.Fatal(err)
	}
	return settler
}

// setPlayer applies a player's state, as the consumer of player.events does.
func (f *fixture) setPlayer(player uuid.UUID, version int64, status playerv1.PlayerStatus, dailyStake string, deleted bool) {
	f.t.Helper()
	f.setPlayerOfBrand(f.brand, player, version, status, dailyStake, deleted)
}

func (f *fixture) setPlayerOfBrand(brand, player uuid.UUID, version int64, status playerv1.PlayerStatus, dailyStake string, deleted bool) {
	f.t.Helper()
	if _, err := f.players.Apply(f.ctx, playerUpdated(brand, player, version, status, dailyStake, deleted)); err != nil {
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

// setLine applies a selection's state on partition 0, as its reader does,
// with the reader at the partition's end.
func (f *fixture) setLine(selection uuid.UUID, odds string, status linev1.MarketStatus, version int64) {
	f.t.Helper()
	at := betting.Position{Partition: 0, Offset: f.offset, Written: f.clock.Now(), End: f.offset + 1}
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

// written counts everything a bet writes: the keys' rows, the bets and their
// selections, the holds, the events, and what the player has staked today
// in USD.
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

// cash returns the player's cash in USD.
func (f *fixture) cash() string {
	f.t.Helper()
	balance, err := f.client.GetBalance(f.ctx, &walletv1.GetBalanceRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), Currency: "USD"})
	if err != nil {
		f.t.Fatal(err)
	}
	return balance.GetBalance().GetAvailable()
}

// mustAmount reads an amount written in a test.
func mustAmount(s string) money.Amount {
	amount, err := money.Parse(s)
	if err != nil {
		panic(err)
	}
	return amount
}

// mustCurrency reads a currency written in a test.
func mustCurrency(code string) money.Currency {
	currency, err := money.ParseCurrency(code)
	if err != nil {
		panic(err)
	}
	return currency
}

// mustOdds reads odds written in a test.
func mustOdds(s string) money.Odds {
	odds, err := money.ParseOdds(s)
	if err != nil {
		panic(err)
	}
	return odds
}

// mustMoney reads an amount in a currency written in a test.
func mustMoney(amount, currency string) money.Money {
	m, err := money.New(mustAmount(amount), mustCurrency(currency))
	if err != nil {
		panic(err)
	}
	return m
}
