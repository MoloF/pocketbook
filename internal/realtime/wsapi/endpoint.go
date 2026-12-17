// Package wsapi serves realtime-service's WebSocket API, GET /ws: the
// handshake by ticket, then a connection's two goroutines until it ends, one
// reading its commands, the other writing its queue and pinging it. It is
// the transport layer: a frame becomes a command of the hub, and a
// connection's ending a close code; the subscriptions and the queues are the
// hub's.
//
// The protocol is written in MEC-REALTIME.
package wsapi

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"

	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// Config is what the endpoint takes from the service's configuration.
type Config struct {
	// AllowedOrigins are the origins a browser may connect from.
	AllowedOrigins []string
	// QueueFrames bounds a connection's queue.
	QueueFrames int
	// MaxFrameBytes is the largest message a client may send.
	MaxFrameBytes int
	// A client sends CommandsPerSecond commands a second on average and
	// CommandBurst at once.
	CommandsPerSecond int
	CommandBurst      int
	// WriteTimeout is the time one message, or one ping and its pong, has
	// to reach the client.
	WriteTimeout time.Duration
	// PingInterval is how often a connection is pinged.
	PingInterval time.Duration
}

// Endpoint serves GET /ws.
type Endpoint struct {
	cfg    Config
	signer *ticket.Signer
	hub    *hub.Hub
	// ready is the instance's readiness, the one /healthz answers by.
	ready   func() bool
	now     func() time.Time
	logger  *slog.Logger
	tracer  trace.Tracer
	refused *prometheus.CounterVec
	closes  *prometheus.CounterVec
}

// New returns the endpoint over the hub. now is the clock for tickets,
// sessions and the command limit.
func New(cfg Config, signer *ticket.Signer, h *hub.Hub, ready func() bool, now func() time.Time, telemetry *obs.Telemetry) *Endpoint {
	return &Endpoint{
		cfg:    cfg,
		signer: signer,
		hub:    h,
		ready:  ready,
		now:    now,
		logger: telemetry.Logger,
		tracer: telemetry.Tracer(),
		refused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "realtime_handshakes_refused_total",
			Help: "Handshakes refused before the upgrade, by status: 401 a ticket that is not valid, 403 an origin not allowed, " +
				"503 the instance not ready yet, full, full of guests or stopping.",
		}, []string{"status"}),
		closes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "realtime_closes_total",
			Help: "Connections ended, by the code the service closed them with, or client when the client closed, or lost when the connection broke.",
		}, []string{"code"}),
	}
}

// Collectors returns the endpoint's metrics.
func (e *Endpoint) Collectors() []prometheus.Collector {
	return []prometheus.Collector{e.refused, e.closes}
}

// ServeHTTP checks the handshake, upgrades it and serves the connection until
// it ends.
func (e *Endpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c, conn, ok := e.handshake(w, r)
	if !ok {
		return
	}
	defer e.hub.Release(c.Player().Guest())
	e.hub.Register(c)

	written := make(chan struct{})
	go func() {
		defer close(written)
		e.write(c, conn)
	}()
	e.read(c, conn)
	<-written
	e.hub.Unregister(c)

	end := c.Ended()
	e.closes.WithLabelValues(end.Label).Inc()
	if end.Code == websocket.StatusPolicyViolation || end.Code == websocket.StatusTryAgainLater {
		e.logger.Info("connection closed", "code", int(end.Code), "reason", end.Reason)
	}
}
