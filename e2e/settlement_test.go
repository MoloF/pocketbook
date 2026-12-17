package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/internal/settlement"
	walletapp "github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// runSettlementEnv makes the test binary run settlement-service and nothing
// else: the test starts it as a process of its own, to kill it.
const runSettlementEnv = "E2E_RUN_SETTLEMENT"

// runSettlement runs settlement-service with the configuration in the
// environment until SIGTERM, as cmd/settlement does, and returns the exit
// code.
func runSettlement() int {
	var cfg settlement.Config
	if err := env.Parse(&cfg); err != nil {
		slog.Error("settlement failed", "error", err.Error())
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	if err := settlement.Run(ctx, cfg); err != nil {
		slog.Error("settlement failed", "error", err.Error())
		return 1
	}
	return 0
}

// startSettlement starts settlement-service on the database of the test, as
// its own role, against the Kafka of the package, and waits for its
// /healthz.
func startSettlement(t *testing.T, dsn string) *exec.Cmd {
	t.Helper()
	admin := freeAddr(t)
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(),
		runSettlementEnv+"=1",
		"SETTLEMENT_ADMIN_ADDR="+admin,
		"SETTLEMENT_POSTGRES_DSN="+dsn,
		"SETTLEMENT_KAFKA_BROKERS="+strings.Join(theStand.KafkaBrokers(t), ","),
		// Nothing listens there: the spans of the process go nowhere.
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:1/v1/traces",
	)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
	})
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+admin+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return cmd
			}
		}
		select {
		case <-exited:
			t.Fatal("settlement-service exited before it was ready")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("settlement-service does not answer /healthz 30 s after its start")
		}
	}
}

// startSettler runs the consumer of settlement.events of wallet-service on
// the pool of the test until the test ends.
func startSettler(t *testing.T, pool *pgxpool.Pool, logger *slog.Logger) {
	t.Helper()
	settler, err := walletapp.NewSettler(walletapp.DefaultTopics(), pool, logger)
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

// settlementTopics makes the topics of the path of a settlement, once for
// the package: the processes read the topics of the stand by their names.
var settlementTopics sync.Once

// RM-0009: the path of a bet ends in its payout, and the core takes bets
// while settlement-service is down. A bet through BFF is settled by the
// result of the feed: wallet-service applies BetSettled, publishes
// BetSettlementApplied and the balance moves. settlement-service is killed
// with SIGKILL; a second bet is accepted all the same, and a correction of
// the result comes meanwhile. After the restart the first bet is resettled
// by the correction and the second one, late to its result, is settled by
// it on arrival.
func TestBetsAreSettledAcrossAKilledSettlementService(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	match, market := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	topicsCreated.Do(func() {
		for _, topic := range []string{"line.odds", "bet.events", "wallet.events"} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
	settlementTopics.Do(func() {
		for _, topic := range []string{"feed.results", "settlement.events", "feed.results.dlq", "bet.events.dlq", "settlement.events.dlq"} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})

	walletAddr, pool := startWallet(ctx, t, provider, logger, brand, player, selection)
	startRelay(t, pool, logger)
	startSettler(t, pool, logger)
	settlementDSN := theStand.DSNAs(t, pool.Config().ConnString(), "settlement")
	settlementPool, err := pgxpool.New(ctx, settlementDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(settlementPool.Close)
	key := realmKey(t)
	jwks := jwksServer(t, key)
	bffURL := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	token := signToken(t, key, player.String(), brand.String())
	call := func(method, path, body string) (int, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, method, bffURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Idempotency-Key", uuid.Must(uuid.NewV7()).String())
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		answer, _ := io.ReadAll(response.Body)
		return response.StatusCode, string(answer)
	}
	placeBet := func() string {
		t.Helper()
		status, body := call(http.MethodPost, "/bets", `{"selections":[{"selection_id":"`+selection.String()+`","odds":"1.85","odds_version":1}],"stake":"10","currency":"USD"}`)
		if status != http.StatusCreated {
			t.Fatalf("POST /bets: status %d, body %s", status, body)
		}
		var placed struct {
			Bet struct {
				BetID string `json:"bet_id"`
			} `json:"bet"`
		}
		if err := json.Unmarshal([]byte(body), &placed); err != nil || placed.Bet.BetID == "" {
			t.Fatalf("POST /bets answered %s: %v", body, err)
		}
		return placed.Bet.BetID
	}
	// balance reads the balance in USD through BFF. The JSON of the
	// contracts is parsed, not compared as text: its spacing is not stable.
	balance := func() (available, held string) {
		t.Helper()
		status, body := call(http.MethodGet, "/balance?currency=USD", "")
		if status != http.StatusOK {
			t.Fatalf("GET /balance: status %d, body %s", status, body)
		}
		var answer struct {
			Balance struct {
				Available string `json:"available"`
				Held      string `json:"held"`
			} `json:"balance"`
		}
		if err := json.Unmarshal([]byte(body), &answer); err != nil {
			t.Fatalf("GET /balance answered %s: %v", body, err)
		}
		return answer.Balance.Available, answer.Balance.Held
	}
	publishResult := func(version int64, outcome commonv1.Outcome) {
		t.Helper()
		result := &feedv1.ResultReported{
			Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version},
			EventId:  match.String(), MarketId: market.String(),
			Results: []*feedv1.ResultReported_SelectionResult{{SelectionId: selection.String(), Outcome: outcome}},
		}
		produceEvent(ctx, t, "feed.results", match.String(), result)
	}
	// waitFor polls the database of a service until the query counts want
	// rows: the end is read from the tables, with a deadline in seconds.
	waitFor := func(db *pgxpool.Pool, within time.Duration, want int, what, query string, args ...any) {
		t.Helper()
		var got int
		for deadline := time.Now().Add(within); ; time.Sleep(100 * time.Millisecond) {
			if err := db.QueryRow(ctx, query, args...).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d rows after %s, want %d", what, got, within, want)
			}
		}
	}

	if status, body := call(http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`); status != http.StatusOK {
		t.Fatalf("POST /deposits: status %d, body %s", status, body)
	}
	first := startSettlement(t, settlementDSN)
	won := placeBet()
	// Kafka keeps no order between bet.events and feed.results: the result
	// is written once the bet is kept, so that its job finds it.
	waitFor(settlementPool, 30*time.Second, 1, "the bet kept by settlement-service", `SELECT count(*) FROM settlement.bets WHERE bet_id = $1`, won)
	publishResult(1, commonv1.Outcome_OUTCOME_WIN)
	waitFor(pool, 30*time.Second, 1, "the bet settled by version 1",
		`SELECT count(*) FROM bet.bets WHERE id = $1 AND status = 'settled' AND result_version = 1 AND payout = 18.5`, won)
	if available, _ := balance(); available != "308.5" {
		t.Errorf("GET /balance after the win: %s available, want 308.5", available)
	}

	if err := first.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	late := placeBet()
	publishResult(2, commonv1.Outcome_OUTCOME_LOSE)

	// The killed member of the groups is let go by the broker when its
	// session runs out: the new process gets the partitions after that.
	startSettlement(t, settlementDSN)
	waitFor(pool, 90*time.Second, 2, "the two bets settled by version 2",
		`SELECT count(*) FROM bet.bets WHERE id = ANY($1) AND status = 'settled' AND result_version = 2 AND payout = 0`,
		[]uuid.UUID{uuid.MustParse(won), uuid.MustParse(late)})
	if available, held := balance(); available != "280" || held != "0" {
		t.Errorf("GET /balance after the correction: %s available and %s held, want 280 and 0", available, held)
	}

	// What wallet-service published: one BetSettlementApplied for every
	// version it applied to a bet. After the restart the late bet and the
	// correction come from two topics in no order: the late bet may be
	// settled by version 1 first and resettled by version 2 after.
	required := map[string]bool{won + " v1": true, won + " v2": true, late + " v2": true}
	allowed := map[string]bool{late + " v1": true}
	for _, got := range readApplied(ctx, t, player.String(), required) {
		if !required[got] && !allowed[got] {
			t.Errorf("BetSettlementApplied %s, want only %v and maybe %v", got, required, allowed)
		}
	}
}

// produceEvent writes an event of the contracts with its type in the header.
func produceEvent(ctx context.Context, t *testing.T, topic, key string, event proto.Message) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Topic: topic, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{
		{Key: kafkax.HeaderEventType, Value: []byte(event.ProtoReflect().Descriptor().FullName())},
	}}
	if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// readApplied reads bet.events from its start until it has seen every
// BetSettlementApplied of the player that required names, as "bet vN", and
// returns all it has seen of the player.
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
