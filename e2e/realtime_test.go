package e2e

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// realtimeProcess is realtime-service in a process of its own.
type realtimeProcess struct {
	cmd   *exec.Cmd
	wsURL string
}

// startRealtime starts realtime-service on the addresses and waits until it
// has read its line back.
func startRealtime(t *testing.T, api, admin string) *realtimeProcess {
	t.Helper()
	cmd, _ := startService(t, "realtime-service", runRealtimeEnv, admin, []string{
		"REALTIME_HTTP_ADDR=" + api,
		"REALTIME_ADMIN_ADDR=" + admin,
		"REALTIME_KAFKA_BROKERS=" + strings.Join(theStand.KafkaBrokers(t), ","),
		"REALTIME_TICKET_KEY=" + ticketKey,
		"REALTIME_ALLOWED_ORIGINS=https://app.pocketbook.test",
	}, io.Discard)
	return &realtimeProcess{cmd: cmd, wsURL: "ws://" + api + "/ws"}
}

// The core does not depend on realtime-service. A player is connected when
// the service is killed; a bet through BFF is accepted all the same, and
// wallet-service's relay carries its BetAccepted to bet.events. Once the
// service is back, the client takes a new ticket, connects and gets a fresh
// snapshot.
func TestPlaceBet_realtimeDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()

	walletTopics.create(ctx, t)
	publishSelection(ctx, t, selection.String(), event, market)

	walletAddr, pool := startWallet(ctx, t, provider, logger, brand, player, selection)
	startRelay(t, pool, logger)
	key := realmKey(t)
	jwks := jwksServer(t, key)
	bffURL := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	gambler := caller{t: t, ctx: ctx, url: bffURL, token: signToken(t, key, player.String(), brand.String())}
	connect := func(p *realtimeProcess) *websocket.Conn {
		t.Helper()
		status, answer := gambler.send(http.MethodPost, "/realtime/ticket", "")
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
		// A personal event, the deposit's balance, may come at any moment,
		// so the subscription's answers are read past it.
		if m := readAnswer(ctx, t, conn); !strings.Contains(m, `"type":"ack"`) {
			t.Fatalf("%s, want ack", m)
		}
		if m := readAnswer(ctx, t, conn); !strings.Contains(m, `"type":"snapshot"`) || !strings.Contains(m, selection.String()) {
			t.Fatalf("%s, want a snapshot with the selection", m)
		}
		return conn
	}

	if status, body := gambler.send(http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`); status != http.StatusOK {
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

	status, body := gambler.send(http.MethodPost, "/bets", betBody(selection, "10", "USD"))
	if status != http.StatusCreated {
		t.Fatalf("POST /bets while realtime-service is down: status %d, body %s", status, body)
	}
	waitForBetAccepted(ctx, t, player.String())

	connect(startRealtime(t, api, admin))
}

// waitForBetAccepted reads bet.events from its start until it finds the
// player's BetAccepted.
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

// publishSelection writes the selection's open state to line.odds.
func publishSelection(ctx context.Context, t *testing.T, selection, event, market string) {
	t.Helper()
	produceEvent(ctx, t, "line.odds", selection, &linev1.LineUpdated{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1},
		SelectionId: selection, EventId: event, MarketId: market, Odds: "1.85",
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
	})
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
