package app

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The bets as the service takes them: its copy of the line read from
// line.odds, its projection of the players from player.events, its gRPC API
// and its relay, which carries the events of a bet to Kafka after the
// answer. The tests publish the events of line-service and player-service
// themselves, and call the gRPC API in place of the BFF (DEC-100112).

// market is what the tests publish to the topics the service reads.
type market struct {
	brand, player, selection uuid.UUID
}

func newMarket() market {
	return market{brand: uuid.Must(uuid.NewV7()), player: uuid.Must(uuid.NewV7()), selection: uuid.Must(uuid.NewV7())}
}

// open publishes the selection open at 1.85 and the player active.
func (m market) open(t *testing.T, topics topics) {
	t.Helper()
	publish(t, topics.line, m.selection.String(), &linev1.LineUpdated{
		Envelope:     envelopeOf(1, ""),
		SelectionId:  m.selection.String(),
		Odds:         "1.85",
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
	})
	publish(t, topics.players, m.player.String(), &playerv1.PlayerUpdated{
		Envelope: envelopeOf(1, m.brand.String()),
		PlayerId: m.player.String(),
		Status:   playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE,
		Currency: "USD",
		Limits:   &playerv1.Limits{},
	})
}

func (m market) bet(stake string) *walletv1.PlaceBetRequest {
	return &walletv1.PlaceBetRequest{
		BrandId:        m.brand.String(),
		PlayerId:       m.player.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(),
		Selections:     []*betv1.BetSelection{{SelectionId: m.selection.String(), Odds: "1.85", OddsVersion: 1}},
		Stake:          stake,
		Currency:       "USD",
	}
}

func envelopeOf(version int64, brand string) *commonv1.Envelope {
	return &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, BrandId: brand, OccurredAt: timestamppb.Now()}
}

// publish writes one event to a topic, as the owner of the topic does.
func publish(t *testing.T, topic, key string, event proto.Message) {
	t.Helper()
	payload, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	publishRaw(t, topic, key, string(event.ProtoReflect().Descriptor().FullName()), payload)
}

func publishRaw(t *testing.T, topic, key, eventType string, payload []byte) {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := producer.Send(ctx, []kafkax.Message{{Topic: topic, Key: key, EventType: eventType, Payload: payload}}); err != nil {
		t.Fatalf("publish to %s: %v", topic, err)
	}
}

// readTopic reads a topic from its start until it has want messages, for 30
// seconds at most.
func readTopic(t *testing.T, topic string, want int) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < want {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%s has %d messages after 30 s, want %d", topic, len(records), want)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

// clients dials the gRPC API of the service; the connection is closed when
// the test ends.
func clients(t *testing.T, service *runningService) (walletv1.WalletServiceClient, healthpb.HealthClient) {
	t.Helper()
	conn, err := grpc.NewClient(service.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return walletv1.NewWalletServiceClient(conn), healthpb.NewHealthClient(conn)
}

func servingStatus(t *testing.T, health healthpb.HealthClient) healthpb.HealthCheckResponse_ServingStatus {
	t.Helper()
	response, err := health.Check(context.Background(), &healthpb.HealthCheckRequest{Service: walletv1.WalletService_ServiceDesc.ServiceName})
	if err != nil {
		t.Fatalf("health check: %v", err)
	}
	return response.GetStatus()
}

// waitFor asks until the answer is true, for 30 seconds at most.
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("not within 30 s: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// playerApplied waits until the projection of the service has the player.
func playerApplied(t *testing.T, pool *pgxpool.Pool, player uuid.UUID) {
	t.Helper()
	waitFor(t, "the player in the projection", func() bool { return applied(t, pool, player) })
}

// RM-0005, DEC-100112: the service reads the line and the players from their
// topics, takes a bet over gRPC once the line is read, and its relay brings
// BetAccepted and BalanceChanged to Kafka with the trace of the call. A
// state that cannot be kept goes to the dead-letter topic of its topic.
func TestServiceTakesABetAndPublishesItsEvents(t *testing.T) {
	topics := newTopics(t)
	m := newMarket()
	m.open(t, topics)
	// One state of each topic that can never be kept.
	publish(t, topics.line, "odd", &linev1.LineUpdated{Envelope: envelopeOf(1, ""), SelectionId: uuid.Must(uuid.NewV7()).String(), Odds: "evens"})
	publish(t, topics.players, "odd", &playerv1.PlayerUpdated{Envelope: envelopeOf(0, m.brand.String()), PlayerId: uuid.Must(uuid.NewV7()).String()})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	pool := testPool(ctx, t, dsn)
	service := startService(t, Config{
		TracesEndpoint:  "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout: 10 * time.Second,
		PostgresDSN:     dsn,
		topics:          topics,
	})
	wallet, health := clients(t, service)

	waitFor(t, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })
	playerApplied(t, pool, m.player)
	if _, err := wallet.Deposit(ctx, &walletv1.DepositRequest{
		BrandId: m.brand.String(), PlayerId: m.player.String(), IdempotencyKey: "top-up", Amount: "100", Currency: "USD",
	}); err != nil {
		t.Fatal(err)
	}

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	callCtx := metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	placed, err := wallet.PlaceBet(callCtx, m.bet("10"))
	if err != nil || placed.GetAccepted() == nil {
		t.Fatalf("PlaceBet = %v, %v; want it accepted", placed, err)
	}
	if got := placed.GetAccepted().GetBalance(); got.GetAvailable() != "90" || got.GetHeld() != "10" {
		t.Errorf("the balance after the bet = %v, want 90 available and 10 held", got)
	}

	betEvents := readTopic(t, topics.bets, 1)
	accepted := &betv1.BetAccepted{}
	if err := proto.Unmarshal(betEvents[0].Value, accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.GetBetId() != placed.GetAccepted().GetBet().GetBetId() || string(betEvents[0].Key) != m.player.String() {
		t.Errorf("bet.events has %v under the key %s, want the bet under the player", accepted, betEvents[0].Key)
	}
	if traceParent := headerOf(betEvents[0], kafkax.HeaderTraceParent); !strings.Contains(traceParent, traceID) {
		t.Errorf("BetAccepted carries the traceparent %q, want the trace %s of the call", traceParent, traceID)
	}
	if balances := readTopic(t, topics.wallet, 2); len(balances) != 2 {
		t.Errorf("wallet.events has %d messages, want the deposit and the hold", len(balances))
	}

	for _, topic := range []string{topics.line, topics.players} {
		dead := readTopic(t, topic+kafkax.DLQSuffix, 1)
		if reason := headerOf(dead[0], kafkax.HeaderDLQReason); reason == "" {
			t.Errorf("the message in %s.dlq has no reason", topic)
		}
	}
	if lag, found := service.labeledGauge(t, "projection_lag_seconds", "projection", "line"); !found || lag != 0 {
		t.Errorf("projection_lag_seconds{projection=line} = %v (served: %v), want 0 for a line read to its end", lag, found)
	}
	// The name MEC-OBSERVABILITY gives it.
	if placedBets, found := service.labeledCounter(t, "bets_total", "result", "accepted"); !found || placedBets != 1 {
		t.Errorf(`bets_total{result="accepted"} = %v (served: %v), want 1`, placedBets, found)
	}
}

// DEC-100112: until the copy of the line has read its topic the service takes
// no bets: the health service says NOT_SERVING, PlaceBet UNAVAILABLE.
func TestServiceTakesNoBetsBeforeItHasReadTheLine(t *testing.T) {
	topics := newTopics(t)
	// A topic the broker does not have: the reader never learns its ends.
	topics.line = "no-such-topic-" + uuid.Must(uuid.NewV7()).String()
	m := newMarket()
	service := startService(t, Config{
		TracesEndpoint:  "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout: 10 * time.Second,
		topics:          topics,
	})
	wallet, health := clients(t, service)

	// The answer stays the same for a while: the service does not open
	// without its line.
	for range 10 {
		if got := servingStatus(t, health); got != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("health = %s, want NOT_SERVING", got)
		}
		if _, err := wallet.PlaceBet(context.Background(), m.bet("10")); status.Code(err) != codes.Unavailable {
			t.Fatalf("PlaceBet = %v, want UNAVAILABLE", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if status, _ := service.do(t, "GET", "/healthz"); status != 200 {
		t.Errorf("GET /healthz = %d, want 200: the process is alive, it only takes no bets", status)
	}
}

// DEC-100110: the background of the service goes through its own alias of
// PgBouncer, and cannot take the connections bets are placed with. The test
// holds all four server connections of wallet_worker in open transactions,
// and a bet still passes at once, without a wait in the pool of the
// requests, while every background user of the database waits: the relay
// sends no event, the handler of player.events applies no player, the check
// of the ledger does not end and the cleanup deletes no key. Once the four
// are let go, each of them does its work.
func TestBackgroundCannotTakeTheConnectionsOfBets(t *testing.T) {
	topics := newTopics(t)
	m := newMarket()
	m.open(t, topics)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	database, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	bouncer := theStand.NewStandPgBouncer(ctx, t, database.Database)
	pool := testPool(ctx, t, dsn)

	// The check of the ledger and the cleanup of the keys every 100 ms: a
	// pass that waits shows within the hold.
	service := startService(t, Config{
		TracesEndpoint:        "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:       10 * time.Second,
		PostgresDSN:           bouncer.DSN("wallet"),
		WorkerPostgresDSN:     bouncer.DSN("wallet_worker"),
		SettlementPostgresDSN: bouncer.DSN("wallet_settlement"),
		ReconcileInterval:     100 * time.Millisecond,
		topics:                topics,
		keyCleanup:            100 * time.Millisecond,
	})
	wallet, health := clients(t, service)
	waitFor(t, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })
	playerApplied(t, pool, m.player)
	if _, err := wallet.Deposit(ctx, &walletv1.DepositRequest{
		BrandId: m.brand.String(), PlayerId: m.player.String(), IdempotencyKey: "top-up", Amount: "100", Currency: "USD",
	}); err != nil {
		t.Fatal(err)
	}
	// A bet before: the pool of the requests has its server connection.
	if _, err := wallet.PlaceBet(ctx, m.bet("1")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the outbox empty", func() bool { return pending(t, pool) == 0 })

	console, err := pgx.Connect(ctx, bouncer.Stats())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = console.Close(context.Background()) }()

	// Four transactions hold the four server connections of the alias.
	var holders []*pgx.Conn
	defer func() {
		for _, holder := range holders {
			_ = holder.Close(context.Background())
		}
	}()
	for range 4 {
		holder, err := pgx.Connect(ctx, bouncer.DSN("wallet_worker"))
		if err == nil {
			_, err = holder.Exec(ctx, "BEGIN")
		}
		if err == nil {
			_, err = holder.Exec(ctx, "SELECT 1")
		}
		if err != nil {
			t.Fatalf("hold a server connection of wallet_worker: %v", err)
		}
		holders = append(holders, holder)
	}
	waitFor(t, "a client of the background waiting in PgBouncer", func() bool {
		return poolOf(t, console, "wallet_worker").waiting > 0
	})

	// Work for every background user of the database: a key past its
	// time, a state of a new player, and the check of the ledger as it
	// stands.
	const lastCheck = "ledger_reconcile_last_success_timestamp_seconds"
	checkedBefore, _ := service.gauge(t, lastCheck)
	execute(ctx, t, pool, `INSERT INTO idempotency_keys (scope, key, request_hash, created_at, expires_at)
		VALUES ('pinned', 'expired', '\x`+strings.Repeat("00", 32)+`', now() - interval '2 hours', now() - interval '1 hour')`)
	newcomer := newMarket()
	newcomer.brand = m.brand
	newcomer.open(t, topics)

	waitedBefore := poolOf(t, console, "wallet").waited
	started := time.Now()
	placed, err := wallet.PlaceBet(ctx, m.bet("2"))
	took := time.Since(started)
	if err != nil || placed.GetAccepted() == nil {
		t.Fatalf("PlaceBet while the background is held = %v, %v; want it accepted", placed, err)
	}
	if took >= 200*time.Millisecond {
		t.Errorf("PlaceBet took %s while the background was held, want under 200ms", took)
	}
	if waited := poolOf(t, console, "wallet").waited - waitedBefore; waited != 0 {
		t.Errorf("the requests waited %s for a server connection, want no wait", waited)
	}
	t.Logf("PlaceBet took %s with the background held", took)

	// Nothing of the background can happen while the four are held; the
	// test gives it a second and a half to show that it does not, well
	// under the 5 s PgBouncer lets a client wait.
	time.Sleep(1500 * time.Millisecond)
	if got := pending(t, pool); got == 0 {
		t.Error("the events of the bet left the outbox while the background was held: the relay does not go through wallet_worker")
	}
	if applied(t, pool, newcomer.player) {
		t.Error("the new player reached the projection while the background was held: the handler of player.events does not go through wallet_worker")
	}
	if keyLeft(t, pool) == 0 {
		t.Error("the key past its time was deleted while the background was held: the cleanup does not go through wallet_worker")
	}
	if checked, _ := service.gauge(t, lastCheck); checked != checkedBefore {
		t.Error("a check of the ledger ended while the background was held: the check does not go through wallet_worker")
	}

	for _, holder := range holders {
		_ = holder.Close(ctx)
	}
	holders = nil
	waitFor(t, "the outbox empty once the background is let go", func() bool { return pending(t, pool) == 0 })
	waitFor(t, "the new player in the projection", func() bool { return applied(t, pool, newcomer.player) })
	waitFor(t, "the key past its time deleted", func() bool { return keyLeft(t, pool) == 0 })
	service.waitForGauge(t, lastCheck, func(value float64) bool { return value > checkedBefore })
}

// applied tells whether the projection has the player.
func applied(t *testing.T, pool *pgxpool.Pool, player uuid.UUID) bool {
	t.Helper()
	var found bool
	err := pool.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM bet.player_projection WHERE player_id = $1)`, player).Scan(&found)
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// keyLeft counts the key past its time the test inserted.
func keyLeft(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM idempotency_keys WHERE scope = 'pinned'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func pending(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE status = 'pending'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// poolState is one alias of PgBouncer: the clients waiting for a server
// connection now, and how long its clients have waited in all.
type poolState struct {
	waiting int
	waited  time.Duration
}

func poolOf(t *testing.T, console *pgx.Conn, alias string) poolState {
	t.Helper()
	ctx := context.Background()
	var state poolState
	rows, err := console.Query(ctx, "SHOW POOLS", pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatal(err)
	}
	pools, err := pgx.CollectRows(rows, pgx.RowToMap)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range pools {
		if row["database"] == alias {
			state.waiting = int(row["cl_waiting"].(int32))
		}
	}
	rows, err = console.Query(ctx, "SHOW STATS", pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := pgx.CollectRows(rows, pgx.RowToMap)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range stats {
		if row["database"] == alias {
			total := row["total_wait_time"].(pgtype.Numeric)
			micros, err := total.Int64Value()
			if err != nil {
				t.Fatal(err)
			}
			state.waited = time.Duration(micros.Int64) * time.Microsecond
			return state
		}
	}
	t.Fatalf("SHOW STATS has no row of the alias %s", alias)
	return state
}

func headerOf(record *kgo.Record, name string) string {
	for _, h := range record.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}
