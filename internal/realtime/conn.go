package realtime

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/MoloF/pocketbook/pkg/ticket"
)

// The reasons a connection is closed with, as the close frame carries them.
// They say what happened and nothing of what the client sent.
const (
	goingAwayReason   = "the service is stopping"
	sessionOverReason = "the session is over"
	tooSlowReason     = "the client reads too slowly"
	binaryReason      = "binary frames are not taken"
	tooLargeReason    = "the message is too large"
	tooFastReason     = "too many commands"
	notCommandReason  = "not a command"
)

// The labels of realtime_closes_total besides the codes the service closes
// with: the client closed, or the connection was lost or cut.
const (
	closedByClient = "client"
	connectionLost = "lost"
)

// ending is how a connection ends: with a close handshake of the code, or,
// when code is 0, cut without one.
type ending struct {
	code   websocket.StatusCode
	reason string
	label  string
}

// client is one connection: what it is subscribed to, which the hub
// changes, and the queue of the messages waiting to be written to it.
//
// The connection has two goroutines (MEC-REALTIME): the one that reads its
// commands and the one that writes its queue and pings it. Either, the hub
// and the stop may end it; the first ending holds, and the writer carries it
// out.
type client struct {
	player playerKey
	// topics is the subscription; only the hub reads and changes it, under
	// its lock.
	topics map[string]struct{}

	mu sync.Mutex
	// queue holds at most limit messages. A message with a key replaces the
	// one of the same key still in the queue: it moves to the end, so that
	// the seq of its topic keeps growing in the order the client reads.
	queue  []queued
	limit  int
	ending *ending
	// sessionEnd is when the token the ticket was issued for expires: the
	// connection is closed with 1000 then.
	sessionEnd time.Time
	// raw is the TCP connection under the WebSocket, cut by drop.
	raw  net.Conn
	wake chan struct{}
}

// queued is a message in the queue of a client. key is "" for a message
// that is never replaced.
type queued struct {
	key   string
	frame []byte
}

func newClient(player playerKey, limit int, sessionEnd time.Time) *client {
	return &client{
		player:     player,
		topics:     map[string]struct{}{},
		limit:      limit,
		sessionEnd: sessionEnd,
		wake:       make(chan struct{}, 1),
	}
}

// enqueue puts a message in the queue without waiting. A full queue ends
// the connection with 1013: the client does not keep up with what it
// subscribed to.
func (c *client) enqueue(key string, frame []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ending != nil {
		return
	}
	if key != "" {
		if i := slices.IndexFunc(c.queue, func(q queued) bool { return q.key == key }); i >= 0 {
			c.queue = slices.Delete(c.queue, i, i+1)
		}
	}
	if len(c.queue) >= c.limit {
		c.endLocked(&ending{code: websocket.StatusTryAgainLater, reason: tooSlowReason, label: strconv.Itoa(int(websocket.StatusTryAgainLater))})
		return
	}
	c.queue = append(c.queue, queued{key: key, frame: frame})
	c.signal()
}

// end ends the connection with a close handshake of the code.
func (c *client) end(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endLocked(&ending{code: code, reason: reason, label: strconv.Itoa(int(code))})
}

// gone ends a connection that cannot take a close handshake: the client
// closed it, or it was lost.
func (c *client) gone(label string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endLocked(&ending{label: label})
}

func (c *client) endLocked(e *ending) {
	if c.ending != nil {
		return
	}
	c.ending = e
	c.queue = nil
	c.signal()
}

// drop cuts the TCP connection: what the writer and the reader wait for on
// it fails at once.
func (c *client) drop() {
	c.mu.Lock()
	raw := c.raw
	c.mu.Unlock()
	if raw != nil {
		_ = raw.Close()
	}
}

func (c *client) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// next is the next message to write, or the ending once there is one.
func (c *client) next() ([]byte, *ending) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ending != nil {
		return nil, c.ending
	}
	if len(c.queue) == 0 {
		return nil, nil
	}
	frame := c.queue[0].frame
	c.queue[0] = queued{}
	c.queue = c.queue[1:]
	return frame, nil
}

// pending is how many messages wait in the queue.
func (c *client) pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

// endingOf is the ending of the connection, nil while it runs.
func (c *client) endingOf() *ending {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ending
}

// endpoint serves GET /ws: the handshake, then the two goroutines of the
// connection until it ends.
type endpoint struct {
	cfg    Config
	signer *ticket.Signer
	hub    *hub
	// ready is the readiness of the instance, the one /healthz answers by.
	ready   func() bool
	now     func() time.Time
	logger  *slog.Logger
	tracer  trace.Tracer
	refused *prometheus.CounterVec
	closes  *prometheus.CounterVec
}

func newEndpoint(cfg Config, signer *ticket.Signer, h *hub, ready func() bool, logger *slog.Logger, tracer trace.Tracer) *endpoint {
	return &endpoint{
		cfg:    cfg,
		signer: signer,
		hub:    h,
		ready:  ready,
		now:    cfg.clock(),
		logger: logger,
		tracer: tracer,
		refused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "realtime_handshakes_refused_total",
			Help: "Handshakes refused before the upgrade, by status: 401 a ticket that is not valid, 403 an origin not allowed, 503 the instance not ready yet, full, full of guests or stopping.",
		}, []string{"status"}),
		closes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "realtime_closes_total",
			Help: "Connections ended, by the code the service closed them with, or client when the client closed, or lost when the connection broke.",
		}, []string{"code"}),
	}
}

func (e *endpoint) collectors() []prometheus.Collector {
	return []prometheus.Collector{e.refused, e.closes}
}

// ServeHTTP checks the handshake, upgrades it and serves the connection
// until it ends.
func (e *endpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c, conn, ok := e.handshake(w, r)
	if !ok {
		return
	}
	defer e.hub.release(c.player.guest())
	e.hub.register(c)

	written := make(chan struct{})
	go func() {
		defer close(written)
		e.write(c, conn)
	}()
	e.read(c, conn)
	<-written
	e.hub.unregister(c)

	end := c.endingOf()
	e.closes.WithLabelValues(end.label).Inc()
	if end.code == websocket.StatusPolicyViolation || end.code == websocket.StatusTryAgainLater {
		e.logger.Info("connection closed", "code", int(end.code), "reason", end.reason)
	}
}

// handshake refuses a handshake before the upgrade, or upgrades it and
// returns the client of the connection. Neither the address, which carries
// the ticket, nor the ticket reaches the span or a log line: the span has
// the route and the status only.
func (e *endpoint) handshake(w http.ResponseWriter, r *http.Request) (*client, *websocket.Conn, bool) {
	_, span := e.tracer.Start(r.Context(), "GET /ws", trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()
	refuse := func(status int) (*client, *websocket.Conn, bool) {
		e.refused.WithLabelValues(strconv.Itoa(status)).Inc()
		span.SetAttributes(semconv.HTTPResponseStatusCode(status))
		http.Error(w, http.StatusText(status), status)
		return nil, nil, false
	}

	now := e.now()
	claims, err := e.signer.Verify(r.URL.Query().Get("ticket"), now)
	if err != nil || !claims.SessionExpires.After(now) {
		return refuse(http.StatusUnauthorized)
	}
	if origin := r.Header.Get("Origin"); origin != "" && !slices.Contains(e.cfg.AllowedOrigins, origin) {
		return refuse(http.StatusForbidden)
	}
	// The instance takes no client until it is ready, by the same check as
	// /healthz: its line read back and the start of its personal events
	// known. A guest takes a slot of the guests (DEC-100172).
	if !e.ready() || !e.hub.reserve(claims.Guest()) {
		return refuse(http.StatusServiceUnavailable)
	}

	c := newClient(playerKey{player: claims.PlayerID, brand: claims.BrandID}, e.cfg.QueueFrames, claims.SessionExpires)
	kept := &keptConn{ResponseWriter: w}
	conn, err := websocket.Accept(kept, r, &websocket.AcceptOptions{
		// The origin was checked above; the library checks it again by
		// the same list, so that it lets in nothing the list does not.
		OriginPatterns: e.cfg.AllowedOrigins,
		// A deflate context per connection would cost more memory than
		// the small messages save.
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		// Accept has answered the request itself.
		e.hub.release(claims.Guest())
		span.SetStatus(codes.Error, "the upgrade failed")
		return nil, nil, false
	}
	span.SetAttributes(semconv.HTTPResponseStatusCode(http.StatusSwitchingProtocols))
	c.mu.Lock()
	c.raw = kept.conn
	c.mu.Unlock()
	// One byte above the limit is read before the library would refuse
	// the message itself, with 1009: the service closes with 1008.
	conn.SetReadLimit(int64(e.cfg.MaxFrameBytes) + 1)
	return c, conn, true
}

// keptConn keeps the TCP connection websocket.Accept takes over, so that the
// stop can cut a connection whose client does not answer 1001 in time.
type keptConn struct {
	http.ResponseWriter
	conn net.Conn
}

func (k *keptConn) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(k.ResponseWriter).Hijack()
	k.conn = conn
	return conn, rw, err
}

// read reads the commands of the client until the connection ends. A
// message that is not one of the three commands, a binary or too large
// one, or a command above the limit ends the connection with 1008.
func (e *endpoint) read(c *client, conn *websocket.Conn) {
	limit := newCommandLimit(e.cfg.CommandsPerSecond, e.cfg.CommandBurst)
	for {
		kind, reader, err := conn.Reader(context.Background())
		if err != nil {
			c.gone(closedByClient)
			return
		}
		if kind != websocket.MessageText {
			c.end(websocket.StatusPolicyViolation, binaryReason)
			return
		}
		data, err := io.ReadAll(io.LimitReader(reader, int64(e.cfg.MaxFrameBytes)+1))
		if err != nil {
			c.gone(closedByClient)
			return
		}
		if len(data) > e.cfg.MaxFrameBytes {
			c.end(websocket.StatusPolicyViolation, tooLargeReason)
			return
		}
		if !limit.allow(e.now()) {
			c.end(websocket.StatusPolicyViolation, tooFastReason)
			return
		}
		cmd, err := parseCommand(data)
		if err != nil {
			c.end(websocket.StatusPolicyViolation, notCommandReason)
			return
		}
		switch cmd.Op {
		case opPing:
			c.enqueue("", pongFrame(cmd.ID))
		case opSubscribe, opUnsubscribe:
			if slices.ContainsFunc(cmd.Topics, func(t string) bool { return !validTopic(t) }) {
				c.enqueue("", errorFrame(*cmd.ID, codeBadTopic))
				continue
			}
			if cmd.Op == opSubscribe {
				e.hub.subscribe(c, *cmd.ID, cmd.Topics)
			} else {
				e.hub.unsubscribe(c, *cmd.ID, cmd.Topics)
			}
		}
	}
}

// write writes the queue of the client, pings it, and ends the session at
// the end of the token its ticket was issued for. Then it carries out the
// ending: a close handshake, or a cut.
func (e *endpoint) write(c *client, conn *websocket.Conn) {
	ping := time.NewTicker(e.cfg.PingInterval)
	defer ping.Stop()
	session := time.NewTimer(c.sessionEnd.Sub(e.now()))
	defer session.Stop()
	for {
		for {
			frame, end := c.next()
			if end != nil {
				if end.code == 0 {
					_ = conn.CloseNow()
				} else {
					_ = conn.Close(end.code, end.reason)
				}
				return
			}
			if frame == nil {
				break
			}
			if err := e.writeFrame(conn, frame); err != nil {
				c.gone(connectionLost)
				_ = conn.CloseNow()
				return
			}
		}
		select {
		case <-c.wake:
		case <-ping.C:
			ctx, cancel := context.WithTimeout(context.Background(), e.cfg.WriteTimeout)
			err := conn.Ping(ctx)
			cancel()
			if err != nil {
				c.gone(connectionLost)
			}
		case <-session.C:
			c.end(websocket.StatusNormalClosure, sessionOverReason)
		}
	}
}

func (e *endpoint) writeFrame(conn *websocket.Conn, frame []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), e.cfg.WriteTimeout)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, frame)
}

// commandLimit is the token bucket of the commands of one connection:
// perSecond tokens a second, burst at most.
type commandLimit struct {
	perSecond, burst float64
	tokens           float64
	last             time.Time
}

func newCommandLimit(perSecond, burst int) *commandLimit {
	return &commandLimit{perSecond: float64(perSecond), burst: float64(burst), tokens: float64(burst)}
}

// allow takes a token for a command at now, or reports that there is none.
func (l *commandLimit) allow(now time.Time) bool {
	if !l.last.IsZero() && now.After(l.last) {
		l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.perSecond)
	}
	l.last = now
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}
