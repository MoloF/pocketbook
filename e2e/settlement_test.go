package e2e

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	walletapp "github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// startSettlement starts settlement-service on the test database, as its
// own role, and waits for its /healthz.
func startSettlement(t *testing.T, dsn string) *exec.Cmd {
	t.Helper()
	admin := freeAddr(t)
	cmd, _ := startService(t, "settlement-service", runSettlementEnv, admin, []string{
		"SETTLEMENT_ADMIN_ADDR=" + admin,
		"SETTLEMENT_POSTGRES_DSN=" + dsn,
		"SETTLEMENT_KAFKA_BROKERS=" + strings.Join(theStand.KafkaBrokers(t), ","),
	}, io.Discard)
	return cmd
}

// startSettler runs wallet-service's settlement.events consumer on the pool
// until the test ends.
func startSettler(t *testing.T, pool *pgxpool.Pool, logger *slog.Logger) {
	t.Helper()
	settler, err := walletapp.NewSettler(walletapp.DefaultTopics(), pool, walletapp.NewLedgerMetrics(), logger)
	if err != nil {
		t.Fatal(err)
	}
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.Group, cfg.Topics = theStand.KafkaBrokers(t), walletapp.InboxSettlements, []string{"settlement.events"}
	consumer, err := kafkax.NewConsumer(cfg, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	err = kafkax.Handle(consumer, func(ctx context.Context, event *settlementv1.BetSettled) error {
		err := settler.Apply(ctx, event)
		if errors.Is(err, walletapp.ErrInvalidSettlement) {
			return kafkax.Permanent(err)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// A bet's path ends in its payout, and the core takes bets while
// settlement-service is down. A bet through BFF is settled by the feed's
// result: wallet-service applies BetSettled, publishes BetSettlementApplied
// and the balance moves. Then settlement-service is killed with SIGKILL; a
// second bet is accepted all the same, and a result correction comes
// meanwhile. After the restart the correction resettles the first bet, and
// settles the second, late to its result, on arrival.
func TestSettlement_serviceKilled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	match, market := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	walletTopics.create(ctx, t)
	settlementTopics.create(ctx, t)

	walletAddr, pool := startWallet(ctx, t, provider, logger, brand, player, selection)
	startRelay(t, pool, logger)
	startSettler(t, pool, logger)
	settlementDSN, settlementPool := connectAs(ctx, t, pool, "settlement")
	key := realmKey(t)
	jwks := jwksServer(t, key)
	bffURL := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	gambler := caller{t: t, ctx: ctx, url: bffURL, token: signToken(t, key, player.String(), brand.String())}
	publishResult := func(version int64, outcome commonv1.Outcome) {
		t.Helper()
		produceEvent(ctx, t, "feed.results", match.String(), &feedv1.ResultReported{
			Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version},
			EventId:  match.String(), MarketId: market.String(),
			Results: []*feedv1.ResultReported_SelectionResult{{SelectionId: selection.String(), Outcome: outcome}},
		})
	}

	gambler.expect(http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`, http.StatusOK)
	first := startSettlement(t, settlementDSN)
	won := gambler.placeBet(selection)
	// Kafka keeps no order between bet.events and feed.results: the result
	// goes out once the bet is kept, so that its job finds the bet.
	waitForRows(ctx, t, settlementPool, 30*time.Second, 1, "the bet kept by settlement-service", `SELECT count(*) FROM settlement.bets WHERE bet_id = $1`, won)
	publishResult(1, commonv1.Outcome_OUTCOME_WIN)
	waitForRows(ctx, t, pool, 30*time.Second, 1, "the bet settled by version 1",
		`SELECT count(*) FROM bet.bets WHERE id = $1 AND status = 'settled' AND result_version = 1 AND payout = 18.5`, won)
	if available, _ := gambler.balance(); available != "308.5" {
		t.Errorf("GET /balance after the win: %s available, want 308.5", available)
	}

	if err := first.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	late := gambler.placeBet(selection)
	publishResult(2, commonv1.Outcome_OUTCOME_LOSE)

	// The broker lets the killed group member go when its session runs out;
	// only then does the new process get the partitions.
	startSettlement(t, settlementDSN)
	waitForRows(ctx, t, pool, 90*time.Second, 2, "the two bets settled by version 2",
		`SELECT count(*) FROM bet.bets WHERE id = ANY($1) AND status = 'settled' AND result_version = 2 AND payout = 0`,
		[]uuid.UUID{uuid.MustParse(won), uuid.MustParse(late)})
	if available, held := gambler.balance(); available != "280" || held != "0" {
		t.Errorf("GET /balance after the correction: %s available and %s held, want 280 and 0", available, held)
	}

	// wallet-service publishes one BetSettlementApplied per version it
	// applies to a bet. After the restart the late bet and the correction
	// come from two topics in no order, so the late bet may be settled by
	// version 1 first and resettled by version 2 after.
	required := map[string]bool{won + " v1": true, won + " v2": true, late + " v2": true}
	allowed := map[string]bool{late + " v1": true}
	for _, got := range readApplied(ctx, t, player.String(), required) {
		if !required[got] && !allowed[got] {
			t.Errorf("BetSettlementApplied %s, want only %v and maybe %v", got, required, allowed)
		}
	}
}

// readApplied reads bet.events from its start until it has seen every
// BetSettlementApplied that required names, as "bet vN", and returns all the
// player's it has seen.
func readApplied(ctx context.Context, t *testing.T, player string, required map[string]bool) []string {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...), kgo.ConsumeTopics("bet.events"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	eventType := string((&betv1.BetSettlementApplied{}).ProtoReflect().Descriptor().FullName())
	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var applied []string
	missing := len(required)
	for missing > 0 {
		fetches := client.PollFetches(readCtx)
		if readCtx.Err() != nil {
			t.Fatalf("BetSettlementApplied of the player in bet.events within 30 s: %v, want all of %v", applied, required)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			for _, h := range record.Headers {
				if h.Key != kafkax.HeaderEventType || string(h.Value) != eventType {
					continue
				}
				event := &betv1.BetSettlementApplied{}
				if proto.Unmarshal(record.Value, event) == nil && event.GetPlayerId() == player {
					got := event.GetBetId() + " v" + strconv.FormatInt(event.GetResultVersion(), 10)
					applied = append(applied, got)
					if required[got] {
						missing--
					}
				}
			}
		})
	}
	return applied
}
