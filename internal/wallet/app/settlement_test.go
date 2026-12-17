package app

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// RM-0009 AC-02 and AC-04 on wallet-service: the consumer of
// settlement.events applies the settlements of a bet on its own pool and
// publishes BetSettlementApplied; a settlement of a bet the service does not
// have goes to settlement.events.dlq with its reason and its group, and the
// next settlement of the same key is applied.
func TestServiceAppliesSettlementsFromKafka(t *testing.T) {
	topics := newTopics(t)
	m := newMarket()
	m.open(t, topics)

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
	standtest.Eventually(t, 30*time.Second, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })
	playerApplied(t, pool, m.player)
	if _, err := wallet.Deposit(ctx, &walletv1.DepositRequest{
		BrandId: m.brand.String(), PlayerId: m.player.String(), IdempotencyKey: "top-up", Amount: "100", Currency: "USD",
	}); err != nil {
		t.Fatal(err)
	}
	placed, err := wallet.PlaceBet(ctx, m.bet("10"))
	if err != nil || placed.GetAccepted() == nil {
		t.Fatalf("PlaceBet = %v, %v; want it accepted", placed, err)
	}
	bet := placed.GetAccepted().GetBet().GetBetId()

	settled := func(betID string, version int64, outcome commonv1.Outcome, payout string) *settlementv1.BetSettled {
		return &settlementv1.BetSettled{
			Envelope: envelopeOf(version, m.brand.String()),
			BetId:    betID, PlayerId: m.player.String(),
			Outcome: outcome, TargetPayout: payout, ResultVersion: version,
		}
	}
	// One key, the player: the three are taken in this order.
	publish(t, topics.settlements, m.player.String(), settled(uuid.Must(uuid.NewV7()).String(), 1, commonv1.Outcome_OUTCOME_WIN, "18.5"))
	publish(t, topics.settlements, m.player.String(), settled(bet, 1, commonv1.Outcome_OUTCOME_WIN, "18.5"))
	publish(t, topics.settlements, m.player.String(), settled(bet, 2, commonv1.Outcome_OUTCOME_LOSE, "0"))

	standtest.Eventually(t, 30*time.Second, "the bet settled by version 2", func() bool { return betAt(t, pool, bet, 2) })
	balance, err := wallet.GetBalance(ctx, &walletv1.GetBalanceRequest{BrandId: m.brand.String(), PlayerId: m.player.String(), Currency: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	if got := balance.GetBalance(); got.GetAvailable() != "90" || got.GetHeld() != "0" {
		t.Errorf("the balance after a win and its correction to a loss = %v, want 90 available and nothing held", got)
	}

	dead := readTopic(t, topics.settlements+kafkax.DLQSuffix, 1)
	if reason := headerOf(dead[0], kafkax.HeaderDLQReason); !strings.Contains(reason, "there is no bet") {
		t.Errorf("the dead letter has the reason %q, want one that names the missing bet", reason)
	}
	if group := headerOf(dead[0], kafkax.HeaderDLQGroup); group != topics.settlementsGroup {
		t.Errorf("the dead letter names the group %q, want %q", group, topics.settlementsGroup)
	}

	// BetSettlementApplied of both versions, keyed by the player, after
	// BetAccepted: the bet has versions 2 and 3.
	var versions []int64
	for _, record := range readTopic(t, topics.bets, 3) {
		if headerOf(record, kafkax.HeaderEventType) != "pocketbook.bet.v1.BetSettlementApplied" {
			continue
		}
		applied := &betv1.BetSettlementApplied{}
		if err := proto.Unmarshal(record.Value, applied); err != nil {
			t.Fatal(err)
		}
		versions = append(versions, applied.GetEnvelope().GetEntityVersion()*10+applied.GetResultVersion())
	}
	if len(versions) != 2 || versions[0] != 21 || versions[1] != 32 {
		t.Errorf("BetSettlementApplied as bet version*10 + result version: %v, want [21 32]", versions)
	}
	if skipped, found := service.labeledCounter(t, "settlement_skipped_total", "reason", "stale"); found && skipped != 0 {
		t.Errorf(`settlement_skipped_total{reason="stale"} = %v, want 0`, skipped)
	}
}

// AC-04 on wallet-service: a failure that may pass is tried again in place,
// not sent to the dead-letter topic. The handler of a settlement waits for
// the row of its bet, which another transaction holds, and its query is
// cancelled there: an error of the database. The settlement is applied once
// the row is let go, and settlement.events.dlq stays empty.
func TestServiceTriesASettlementAgainAfterATemporaryFailure(t *testing.T) {
	topics := newTopics(t)
	m := newMarket()
	m.open(t, topics)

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
	standtest.Eventually(t, 30*time.Second, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })
	playerApplied(t, pool, m.player)
	if _, err := wallet.Deposit(ctx, &walletv1.DepositRequest{
		BrandId: m.brand.String(), PlayerId: m.player.String(), IdempotencyKey: "top-up", Amount: "100", Currency: "USD",
	}); err != nil {
		t.Fatal(err)
	}
	placed, err := wallet.PlaceBet(ctx, m.bet("10"))
	if err != nil || placed.GetAccepted() == nil {
		t.Fatalf("PlaceBet = %v, %v; want it accepted", placed, err)
	}
	bet := placed.GetAccepted().GetBet().GetBetId()

	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	var holderPID int
	if err := holder.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, `SELECT 1 FROM bet.bets WHERE id = $1 FOR UPDATE`, bet); err != nil {
		t.Fatal(err)
	}
	publish(t, topics.settlements, m.player.String(), &settlementv1.BetSettled{
		Envelope: envelopeOf(1, m.brand.String()),
		BetId:    bet, PlayerId: m.player.String(),
		Outcome: commonv1.Outcome_OUTCOME_WIN, TargetPayout: "18.5", ResultVersion: 1,
	})
	standtest.Eventually(t, 30*time.Second, "the handler of the settlement waiting for the row of the bet, and its query cancelled", func() bool {
		var cancelled bool
		err := pool.QueryRow(ctx, `
			SELECT coalesce(bool_or(pg_cancel_backend(pid)), false) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))`, holderPID).Scan(&cancelled)
		if err != nil {
			t.Fatal(err)
		}
		return cancelled
	})
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	standtest.Eventually(t, 30*time.Second, "the bet settled by version 1", func() bool { return betAt(t, pool, bet, 1) })
	balance, err := wallet.GetBalance(ctx, &walletv1.GetBalanceRequest{BrandId: m.brand.String(), PlayerId: m.player.String(), Currency: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	if got := balance.GetBalance(); got.GetAvailable() != "108.5" || got.GetHeld() != "0" {
		t.Errorf("the balance after the win = %v, want 108.5 available and nothing held", got)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, topics.settlements+kafkax.DLQSuffix)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	ends.Each(func(end kadm.ListedOffset) {
		if end.Offset != 0 {
			t.Errorf("partition %d of the dead-letter topic of the settlements holds %d messages, want none", end.Partition, end.Offset)
		}
	})
}

// PR-100278, item 5: the handlers of settlement.events leave one connection
// of their pool free, so that the budget pool_in_use_share still catches a
// connection held beyond its handler.
func TestSettlementHandlersLeaveAConnectionFree(t *testing.T) {
	for _, tt := range []struct {
		pool int32
		want int
	}{{pool: 4, want: 3}, {pool: 2, want: 1}} {
		if got := settlementHandlers(tt.pool); got != tt.want {
			t.Errorf("settlementHandlers(%d) = %d, want %d", tt.pool, got, tt.want)
		}
	}
}

// betAt reports whether the bet has the version of the result applied.
func betAt(t *testing.T, pool *pgxpool.Pool, bet string, version int64) bool {
	t.Helper()
	var applied int64
	err := pool.QueryRow(context.Background(), `SELECT coalesce(result_version, 0) FROM bet.bets WHERE id = $1`, bet).Scan(&applied)
	if err != nil {
		t.Fatal(err)
	}
	return applied == version
}
