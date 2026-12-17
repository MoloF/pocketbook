package realtimetest

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/internal/realtime/wsapi"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// BenchConfig is what a bench runs with: the endpoint's configuration and
// the hub's limits.
type BenchConfig struct {
	wsapi.Config
	hub.Limits
}

// Bench is the hub and the endpoint on an httptest server, with the line
// read back and no Kafka: a test changes the line through the hub.
type Bench struct {
	Config   BenchConfig
	Clock    *Clock
	Hub      *hub.Hub
	Endpoint *wsapi.Endpoint
	Server   *httptest.Server
}

// NewBench starts a bench with the service's defaults, changed by change
// when it is not nil, and stops it when the test ends.
func NewBench(t *testing.T, change func(*BenchConfig)) *Bench {
	t.Helper()
	cfg := BenchConfig{
		Config: wsapi.Config{
			AllowedOrigins: []string{Origin}, QueueFrames: 256, MaxFrameBytes: 4096,
			CommandsPerSecond: 10, CommandBurst: 20, WriteTimeout: 5 * time.Second, PingInterval: 30 * time.Second,
		},
		Limits: hub.Limits{Connections: 1000, Guests: 500, Topics: 200},
	}
	if change != nil {
		change(&cfg)
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	signer, err := ticket.NewSigner([]byte(Key))
	if err != nil {
		t.Fatal(err)
	}
	clock := NewClock()
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	copyOfLine := line.New(clock.Now)
	copyOfLine.StartFrom(map[int32]int64{})
	h := hub.New(copyOfLine, cfg.Limits)
	endpoint := wsapi.New(cfg.Config, signer, h, copyOfLine.IsReady, clock.Now, telemetry)
	mux := http.NewServeMux()
	mux.Handle("GET /ws", endpoint)
	server := httptest.NewServer(mux)
	t.Cleanup(func() {
		// The connections first: httptest does not close those it handed
		// over.
		h.CloseAll()
		if !h.WaitUntil(time.Now().Add(10 * time.Second)) {
			h.DropAll()
			h.WaitUntil(time.Now().Add(5 * time.Second))
		}
		server.Close()
	})
	return &Bench{Config: cfg, Clock: clock, Hub: h, Endpoint: endpoint, Server: server}
}

// validate holds a bench to the rules realtime.Config.Validate holds the
// service to, for the values a bench takes.
func (c BenchConfig) validate() error {
	positive := []struct {
		name  string
		value int64
	}{
		{"QueueFrames", int64(c.QueueFrames)},
		{"MaxFrameBytes", int64(c.MaxFrameBytes)},
		{"CommandsPerSecond", int64(c.CommandsPerSecond)},
		{"CommandBurst", int64(c.CommandBurst)},
		{"WriteTimeout", int64(c.WriteTimeout)},
		{"PingInterval", int64(c.PingInterval)},
		{"Connections", int64(c.Connections)},
		{"Guests", int64(c.Guests)},
		{"Topics", int64(c.Topics)},
	}
	for _, p := range positive {
		if p.value <= 0 {
			return fmt.Errorf("bench: %s must be positive", p.name)
		}
	}
	if c.Guests >= c.Connections {
		return errors.New("bench: Guests must be below Connections")
	}
	if len(c.AllowedOrigins) == 0 {
		return errors.New("bench: AllowedOrigins must not be empty")
	}
	return nil
}

// URL is the endpoint's address with the ticket.
func (b *Bench) URL(signed string) string {
	return "ws" + strings.TrimPrefix(b.Server.URL, "http") + "/ws?ticket=" + signed
}

// Connect opens a connection of p with a ticket signed now.
func (b *Bench) Connect(t *testing.T, p personal.Player) *Client {
	t.Helper()
	return Dial(t, b.URL(Ticket(t, p, b.Clock.Now(), 5*time.Minute)), nil)
}
