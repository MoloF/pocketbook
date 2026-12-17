package realtime

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.opentelemetry.io/otel/trace/noop"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/realtime/realtimetest"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests here run the whole service against a Kafka of the package's own
// in a container, with topics of their own for every test. The parts are
// tested in their packages.

const repoRoot = "../.."

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Kafka: true},
		func(stand *standtest.Stand) { theStand = stand }))
}

// The event types the tests write.
var (
	lineEventType      = realtimetest.EventType(&linev1.LineUpdated{})
	betAcceptedType    = realtimetest.EventType(&betv1.BetAccepted{})
	betVoidedType      = realtimetest.EventType(&betv1.BetVoided{})
	balanceChangedType = realtimetest.EventType(&walletv1.BalanceChanged{})
)

// baseConfig is the service's configuration in the tests: the defaults, the
// tests' key and origin, no Kafka within reach, and the clock now.
func baseConfig(now func() time.Time) Config {
	return Config{
		HTTPAddr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0",
		ShutdownTimeout: 10 * time.Second,
		TicketKey:       realtimetest.Key, AllowedOrigins: []string{realtimetest.Origin},
		MaxConnections: 1000, MaxGuestConnections: 500, MaxTopics: 200, MaxFrameBytes: 4096,
		CommandsPerSecond: 10, CommandBurst: 20, QueueFrames: 256,
		WriteTimeout: 5 * time.Second, PingInterval: 30 * time.Second,
		ReadHeaderTimeout: 2 * time.Second, MaxHeaderBytes: 8192,
		KafkaBrokers: []string{"127.0.0.1:1"},
		now:          now,
	}
}

// kafkaConfig is the service's configuration against the package's Kafka,
// with topics of the test.
func kafkaConfig(t *testing.T) Config {
	t.Helper()
	ctx := context.Background()
	cfg := baseConfig(time.Now)
	cfg.KafkaBrokers = theStand.KafkaBrokers(t)
	cfg.topics = topics{line: theStand.NewTopic(ctx, t, 1), bets: theStand.NewTopic(ctx, t, 2), wallet: theStand.NewTopic(ctx, t, 2)}
	return cfg
}

// syncBuffer is a buffer the logger and the test share.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// service is the whole service on free ports.
type service struct {
	cfg       Config
	apiAddr   string
	adminAddr string
	cancel    context.CancelFunc
	done      chan struct{}
	err       error

	once    sync.Once
	took    time.Duration
	stuck   bool
	stopErr error
}

func startService(t *testing.T, cfg Config) *service {
	t.Helper()
	return startServiceWith(t, cfg, obs.New(io.Discard, noop.NewTracerProvider()))
}

// startServiceWith runs the service with the test's telemetry.
func startServiceWith(t *testing.T, cfg Config, telemetry *obs.Telemetry) *service {
	t.Helper()
	listen := func() net.Listener {
		listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return listener
	}
	api, admin := listen(), listen()
	s := &service{cfg: cfg, apiAddr: api.Addr().String(), adminAddr: admin.Addr().String(), done: make(chan struct{})}
	var ctx context.Context
	ctx, s.cancel = context.WithCancel(context.Background())
	go func() {
		defer close(s.done)
		s.err = Serve(ctx, cfg, telemetry, api, admin)
	}()
	t.Cleanup(func() {
		if _, err := s.stop(); err != nil {
			t.Errorf("the service stopped with %v", err)
		}
		if s.stuck {
			t.Error("the service did not stop")
		}
	})
	return s
}

// stop cancels the service once and returns how it stopped and how long it
// took.
func (s *service) stop() (time.Duration, error) {
	s.once.Do(func() {
		started := time.Now()
		s.cancel()
		select {
		case <-s.done:
			s.took, s.stopErr = time.Since(started), s.err
		case <-time.After(s.cfg.ShutdownTimeout + 5*time.Second):
			s.stuck = true
		}
	})
	return s.took, s.stopErr
}

// healthz returns /healthz's status, 0 when it does not answer.
func (s *service) healthz(t *testing.T) int {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+s.adminAddr+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	return response.StatusCode
}

// metrics returns /metrics' text.
func (s *service) metrics(t *testing.T) string {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+s.adminAddr+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func (s *service) url(signed string) string {
	return "ws://" + s.apiAddr + "/ws?ticket=" + signed
}

func (s *service) waitReady(t *testing.T) {
	t.Helper()
	standtest.Eventually(t, 30*time.Second, "/healthz answers 200", func() bool { return s.healthz(t) == http.StatusOK })
}

// connectClients connects n clients, each subscribed to live.
func connectClients(t *testing.T, s *service, n int) []*realtimetest.Client {
	t.Helper()
	var clients []*realtimetest.Client
	for range n {
		c := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, realtimetest.NewPlayer(), time.Now(), time.Hour)), nil)
		c.Send(`{"id":1,"op":"subscribe","topics":["live"]}`)
		c.Next(10 * time.Second)
		clients = append(clients, c)
	}
	return clients
}

// closeSeen is how a test's connection ended, and when.
type closeSeen struct {
	code websocket.StatusCode
	at   time.Time
}

// watchCloses reads every client until its connection ends, and tells how.
func watchCloses(clients []*realtimetest.Client) <-chan closeSeen {
	closes := make(chan closeSeen, len(clients))
	for _, c := range clients {
		go func() {
			for {
				if _, err := c.Read(30 * time.Second); err != nil {
					closes <- closeSeen{code: websocket.CloseStatus(err), at: time.Now()}
					return
				}
			}
		}()
	}
	return closes
}

// rawRequest sends text on a new TCP connection to addr.
func rawRequest(t *testing.T, addr, text string) (net.Conn, *bufio.Reader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

// closedWithin reads the connection until the server closes it, and tells
// whether it did within wait.
func closedWithin(t *testing.T, conn net.Conn, reader *bufio.Reader, wait time.Duration) bool {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(wait)); err != nil {
		t.Fatal(err)
	}
	_, err := io.Copy(io.Discard, reader)
	var timeout net.Error
	return !errors.As(err, &timeout) || !timeout.Timeout()
}

// dialRaw opens a WebSocket by hand on a plain TCP connection, which then
// reads nothing until the test does: a client that does not answer.
func dialRaw(t *testing.T, addr, signed string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, reader := rawRequest(t, addr, "GET /ws?ticket="+signed+" HTTP/1.1\r\nHost: "+addr+"\r\n"+
		"Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"+
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the handshake got %d, want 101", response.StatusCode)
	}
	return conn, reader
}
