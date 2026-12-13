package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// The tests of this package run the service against a Kafka of their own in
// a container, with topics of their own for every test; the ones that need
// no Kafka run the endpoint and the hub on an httptest server.

const repoRoot = "../.."

// theStand is the Kafka of the package, set by TestMain.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Kafka: true},
		func(stand *standtest.Stand) { theStand = stand }))
}

// testKey is the key of the tickets of the tests.
const testKey = "0123456789abcdef0123456789abcdef"

// testOrigin is the one origin the tests allow.
const testOrigin = "https://app.pocketbook.test"

// baseConfig is the configuration of the service in the tests: the defaults,
// the key of the tests and its origin, and the clock now.
func baseConfig(now func() time.Time) Config {
	return Config{
		HTTPAddr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0",
		ShutdownTimeout: 10 * time.Second,
		TicketKey:       testKey, AllowedOrigins: []string{testOrigin},
		MaxConnections: 1000, MaxGuestConnections: 500, MaxTopics: 200, MaxFrameBytes: 4096,
		CommandsPerSecond: 10, CommandBurst: 20, QueueFrames: 256,
		WriteTimeout: 5 * time.Second, PingInterval: 30 * time.Second,
		ReadHeaderTimeout: 2 * time.Second, MaxHeaderBytes: 8192,
		KafkaBrokers: []string{"127.0.0.1:1"},
		now:          now,
	}
}

// fixedClock is a clock the test moves by hand.
type fixedClock struct {
	mu sync.Mutex
	at time.Time
}

func newClock() *fixedClock {
	return &fixedClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
}

func (c *fixedClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *fixedClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

// player is a player of the tests and the ticket BFF would give it.
type player struct {
	id, brand string
}

func newPlayer() player {
	return player{id: uuid.Must(uuid.NewV7()).String(), brand: uuid.Must(uuid.NewV7()).String()}
}

// ticketOf signs a ticket of the player at now, whose session ends after
// session.
func ticketOf(t *testing.T, p player, now time.Time, session time.Duration) string {
	t.Helper()
	signer, err := ticket.NewSigner([]byte(testKey))
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(p.id, p.brand, now.Add(session), now)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// bench is the endpoint and the hub of the service on an httptest server,
// without Kafka: a test changes the line through the hub.
type bench struct {
	cfg      Config
	clock    *fixedClock
	hub      *hub
	endpoint *endpoint
	server   *httptest.Server
	logs     *syncBuffer
}

func newBench(t *testing.T, change func(*Config)) *bench {
	t.Helper()
	return newBenchOf(t, change, true, true)
}

// newBenchOf is newBench with a line that is read back, or not yet, and the
// ends of the personal events taken, or not yet.
func newBenchOf(t *testing.T, change func(*Config), readBack, tookEnds bool) *bench {
	t.Helper()
	clock := newClock()
	cfg := baseConfig(clock.now)
	if change != nil {
		change(&cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	signer, err := ticket.NewSigner([]byte(cfg.TicketKey))
	if err != nil {
		t.Fatal(err)
	}
	logs := &syncBuffer{}
	telemetry := obs.New(logs, noop.NewTracerProvider())
	line := NewLine(clock.now)
	if readBack {
		line.StartFrom(map[int32]int64{})
	}
	h := newHub(line, cfg.MaxConnections, cfg.MaxGuestConnections, cfg.MaxTopics)
	events := newEventReader(nil, "bet.events", "wallet.events", h, telemetry.Logger, nil, newSkippedCounter(), leaveTimeout)
	if tookEnds {
		events.ends = map[string]map[int32]int64{}
		close(events.ready)
	}
	e := newEndpoint(cfg, signer, h, readiness{line: line, events: events}.ready, telemetry.Logger, telemetry.Tracer())
	mux := http.NewServeMux()
	mux.Handle("GET /ws", e)
	server := httptest.NewServer(mux)
	b := &bench{cfg: cfg, clock: clock, hub: h, endpoint: e, server: server, logs: logs}
	t.Cleanup(func() {
		// The connections first: httptest does not close the ones it
		// handed over.
		h.closeAll()
		if !h.waitUntil(time.Now().Add(10 * time.Second)) {
			h.dropAll()
			h.waitUntil(time.Now().Add(5 * time.Second))
		}
		server.Close()
	})
	return b
}

// url is the address of the endpoint with the ticket.
func (b *bench) url(signed string) string {
	return "ws" + strings.TrimPrefix(b.server.URL, "http") + "/ws?ticket=" + signed
}

// connect opens a connection of the player with a ticket signed now.
func (b *bench) connect(t *testing.T, p player) *testClient {
	t.Helper()
	return dial(t, b.url(ticketOf(t, p, b.clock.now(), 5*time.Minute)), nil)
}

// testClient is a client of the tests.
type testClient struct {
	t    *testing.T
	conn *websocket.Conn
}

func dial(t *testing.T, url string, header http.Header) *testClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: header})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	conn.SetReadLimit(1 << 20)
	c := &testClient{t: t, conn: conn}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return c
}

// refusal dials and returns the status of the refused handshake.
func refusal(t *testing.T, url string, header http.Header) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: header})
	if err == nil {
		_ = conn.CloseNow()
		t.Fatal("the handshake was taken, want a refusal")
	}
	if response == nil {
		t.Fatalf("no answer to the handshake: %v", err)
	}
	_ = response.Body.Close()
	return response.StatusCode
}

func (c *testClient) send(text string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, []byte(text)); err != nil {
		c.t.Fatalf("send %.60q: %v", text, err)
	}
}

// message is a message of the server as a test reads it.
type message struct {
	ID    *int64          `json:"id"`
	Type  string          `json:"type"`
	Code  string          `json:"code"`
	Topic string          `json:"topic"`
	Seq   int64           `json:"seq"`
	Data  json.RawMessage `json:"data"`
}

// next reads the next message within the wait, or fails the test.
func (c *testClient) next(wait time.Duration) message {
	c.t.Helper()
	m, err := c.read(wait)
	if err != nil {
		c.t.Fatalf("read a message: %v", err)
	}
	return m
}

func (c *testClient) read(wait time.Duration) (message, error) {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	kind, data, err := c.conn.Read(ctx)
	if err != nil {
		return message{}, err
	}
	if kind != websocket.MessageText {
		return message{}, errors.New("a binary message")
	}
	var m message
	if err := json.Unmarshal(data, &m); err != nil {
		return message{}, err
	}
	return m, nil
}

// closedWith reads until the connection closes and returns its code; -1
// when it ended without a close frame.
func (c *testClient) closedWith(wait time.Duration) websocket.StatusCode {
	c.t.Helper()
	deadline := time.Now().Add(wait)
	for {
		_, err := c.read(time.Until(deadline))
		if err == nil {
			continue
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("the connection was not closed within %s", wait)
		}
		return websocket.CloseStatus(err)
	}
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

// counterValue reads one series of a counter of the collectors.
func counterValue(t *testing.T, collector prometheus.Collector, labels map[string]string) float64 {
	t.Helper()
	metrics := make(chan prometheus.Metric, 64)
	go func() {
		collector.Collect(metrics)
		close(metrics)
	}()
	var total float64
	for metric := range metrics {
		var m dto.Metric
		if err := metric.Write(&m); err != nil {
			t.Fatal(err)
		}
		if matches(m.GetLabel(), labels) {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

func matches(pairs []*dto.LabelPair, want map[string]string) bool {
	for name, value := range want {
		found := false
		for _, pair := range pairs {
			if pair.GetName() == name && pair.GetValue() == value {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// eventually calls done every 20 ms until it is true, or fails the test
// after wait.
func eventually(t *testing.T, wait time.Duration, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within %s", what, wait)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// service is the whole service on free ports against the Kafka of the
// package, with its log in logs.
type service struct {
	cfg       Config
	apiAddr   string
	adminAddr string
	logs      *syncBuffer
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
	logs := &syncBuffer{}
	s := startServiceWith(t, cfg, obs.New(logs, noop.NewTracerProvider()))
	s.logs = logs
	return s
}

// startServiceWith runs the service with the telemetry of the test.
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

// healthz returns the status of /healthz.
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

// metrics returns the text of /metrics.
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
	eventually(t, 30*time.Second, "/healthz answers 200", func() bool { return s.healthz(t) == http.StatusOK })
}

// discardLogger is a logger for the parts of a test whose lines nobody
// reads.
var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))
