package e2e

import (
	"context"
	"crypto/rsa"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/coder/websocket"
	"github.com/go-jose/go-jose/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/realtime"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// runRealtimeEnv makes the test binary run realtime-service and nothing
// else: the test starts it as a process of its own, to kill it.
const runRealtimeEnv = "E2E_RUN_REALTIME"

// runRealtime runs realtime-service with the configuration in the
// environment until SIGTERM, as cmd/realtime does, and returns the exit
// code.
func runRealtime() int {
	var cfg realtime.Config
	if err := env.Parse(&cfg); err != nil {
		slog.Error("realtime failed", "error", err.Error())
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	if err := realtime.Run(ctx, cfg); err != nil {
		slog.Error("realtime failed", "error", err.Error())
		return 1
	}
	return 0
}

// realtimeProcess is realtime-service running in a process of its own.
type realtimeProcess struct {
	cmd       *exec.Cmd
	wsURL     string
	adminAddr string
}

// startRealtime starts realtime-service on the addresses against the Kafka of
// the package and waits for it to read its line back.
func startRealtime(t *testing.T, api, admin string) *realtimeProcess {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(),
		runRealtimeEnv+"=1",
		"REALTIME_HTTP_ADDR="+api,
		"REALTIME_ADMIN_ADDR="+admin,
		"REALTIME_KAFKA_BROKERS="+strings.Join(theStand.KafkaBrokers(t), ","),
		"REALTIME_TICKET_KEY="+ticketKey,
		"REALTIME_ALLOWED_ORIGINS=https://app.pocketbook.test",
		// Nothing listens there: the spans of the process go nowhere.
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:1/v1/traces",
	)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &realtimeProcess{cmd: cmd, wsURL: "ws://" + api + "/ws", adminAddr: admin}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
	})
	deadline := time.Now().Add(30 * time.Second)
	for {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+admin+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return p
			}
		}
		select {
		case <-exited:
			t.Fatal("realtime-service exited before it was ready")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("realtime-service does not answer /healthz 30 s after its start")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// freeAddr is an address on the loopback nothing listens on now.
func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	return addr
}

// topicsCreated makes the topics realtime-service reads, once for the
// package: the process reads the topics of the stand by their names.
var topicsCreated sync.Once

// ticketKey is the key of the tickets BFF of the e2e tests signs with.
const ticketKey = "0123456789abcdef0123456789abcdef"

// RM-0008 AC-04: the core does not depend on realtime-service. A player is
// connected to it when it is killed; a bet through BFF is accepted all the
// same, and the relay of the outbox of wallet-service carries its
// BetAccepted to bet.events. When the service is back, the client takes a
// new ticket, connects and gets a fresh snapshot.
func TestBetsAreTakenWhileRealtimeIsDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()

	topicsCreated.Do(func() {
		for _, topic := range []string{"line.odds", "bet.events", "wallet.events"} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
	publishSelection(ctx, t, selection.String(), event, market)

	walletAddr, pool := startWallet(ctx, t, provider, logger, brand, player, selection)
	startRelay(t, pool, logger)
	key := realmKey(t)
	jwks := jwksServer(t, key)
	bffURL := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	token := signToken(t, key, player.String(), brand.String())
	call := func(path, body string) (int, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, bffURL+path, strings.NewReader(body))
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
	connect := func(p *realtimeProcess) *websocket.Conn {
		t.Helper()
		status, answer := call("/realtime/ticket", "")
		if status != http.StatusOK {
			t.Fatalf("POST /realtime/ticket: status %d", status)
		}
		var issued struct {
			Ticket string `json:"ticket"`
		}
		if err := json.Unmarshal([]byte(answer), &issued); err != nil {
			t.Fatal(err)
		}
		conn, response, err := websocket.Dial(ctx, p.wsURL+"?ticket="+issued.Ticket, nil)
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		if err != nil {
			t.Fatalf("connect to realtime-service: %v", err)
		}
		t.Cleanup(func() { _ = conn.CloseNow() })
		write(ctx, t, conn, `{"id":1,"op":"subscribe","topics":["market:`+market+`"]}`)
		// A personal event, the balance of the deposit, may come at any
		// moment: the answers to the subscription are the frames besides.
		if m := readAnswer(ctx, t, conn); !strings.Contains(m, `"type":"ack"`) {
			t.Fatalf("%s, want ack", m)
		}
		if m := readAnswer(ctx, t, conn); !strings.Contains(m, `"type":"snapshot"`) || !strings.Contains(m, selection.String()) {
			t.Fatalf("%s, want a snapshot with the selection", m)
		}
		return conn
	}

	if status, body := call("/deposits", `{"amount":"300","currency":"USD"}`); status != http.StatusOK {
		t.Fatalf("POST /deposits: status %d, body %s", status, body)
	}
	api, admin := freeAddr(t), freeAddr(t)
	first := startRealtime(t, api, admin)
	conn := connect(first)

	if err := first.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	readCtx, cancelRead := context.WithTimeout(ctx, 10*time.Second)
	_, _, err := conn.Read(readCtx)
	outlived := readCtx.Err() != nil
	cancelRead()
	if err == nil || outlived {
		t.Fatalf("the connection outlived the killed service: %v", err)
	}

	status, body := call("/bets", `{"selections":[{"selection_id":"`+selection.String()+`","odds":"1.85","odds_version":1}],"stake":"10","currency":"USD"}`)
	if status != http.StatusCreated {
		t.Fatalf("POST /bets while realtime-service is down: status %d, body %s", status, body)
	}
	waitForBetAccepted(ctx, t, player.String())

	connect(startRealtime(t, api, admin))
}

// startRelay runs the relay of the outbox of wallet-service on the pool of
// the test, to the Kafka of the package, until the test ends.
func startRelay(t *testing.T, pool *pgxpool.Pool, logger *slog.Logger) {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.NewRelay(outbox.DefaultRelayConfig(), pool, producer, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay.Run(ctx)
	}()
	t.Cleanup(func() {
		stop()
		<-done
		producer.Close()
	})
}

// waitForBetAccepted reads bet.events from its start until it finds a
// BetAccepted of the player.
func waitForBetAccepted(ctx context.Context, t *testing.T, player string) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...), kgo.ConsumeTopics("bet.events"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	betAccepted := string((&betv1.BetAccepted{}).ProtoReflect().Descriptor().FullName())
	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		fetches := client.PollFetches(readCtx)
		if readCtx.Err() != nil {
			t.Fatalf("no BetAccepted of the player in bet.events within 30 s")
		}
		found := false
		fetches.EachRecord(func(record *kgo.Record) {
			for _, h := range record.Headers {
				if h.Key != kafkax.HeaderEventType || string(h.Value) != betAccepted {
					continue
				}
				accepted := &betv1.BetAccepted{}
				if proto.Unmarshal(record.Value, accepted) == nil && accepted.GetPlayerId() == player {
					found = true
				}
			}
		})
		if found {
			return
		}
	}
}

// jwksServer serves the public key of the realm of the test.
func jwksServer(t *testing.T, key *rsa.PrivateKey) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: keyID, Algorithm: string(jose.RS256), Use: "sig"}}})
	}))
	t.Cleanup(server.Close)
	return server
}

// publishSelection writes an open state of the selection to line.odds.
func publishSelection(ctx context.Context, t *testing.T, selection, event, market string) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	update := &linev1.LineUpdated{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1},
		SelectionId: selection, EventId: event, MarketId: market, Odds: "1.85",
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
	}
	value, err := proto.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Topic: "line.odds", Key: []byte(selection), Value: value, Headers: []kgo.RecordHeader{
		{Key: kafkax.HeaderEventType, Value: []byte(string(update.ProtoReflect().Descriptor().FullName()))},
	}}
	if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func write(ctx context.Context, t *testing.T, conn *websocket.Conn, text string) {
	t.Helper()
	if err := conn.Write(ctx, websocket.MessageText, []byte(text)); err != nil {
		t.Fatal(err)
	}
}

// readAnswer reads the next frame that is not a personal event.
func readAnswer(ctx context.Context, t *testing.T, conn *websocket.Conn) string {
	t.Helper()
	for {
		if m := read(ctx, t, conn); !strings.Contains(m, `"type":"event"`) {
			return m
		}
	}
}

func read(ctx context.Context, t *testing.T, conn *websocket.Conn) string {
	t.Helper()
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, data, err := conn.Read(readCtx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(data)
}
