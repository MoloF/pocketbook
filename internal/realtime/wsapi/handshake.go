package wsapi

import (
	"bufio"
	"net"
	"net/http"
	"slices"
	"strconv"

	"github.com/coder/websocket"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// handshake refuses a handshake before the upgrade, or upgrades it and
// returns the connection's client. Neither the address, which carries the
// ticket, nor the ticket reaches the span or a log line: the span has the
// route and the status only.
func (e *Endpoint) handshake(w http.ResponseWriter, r *http.Request) (*hub.Client, *websocket.Conn, bool) {
	_, span := e.tracer.Start(r.Context(), "GET /ws", trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	claims, status := e.admit(r)
	if status != http.StatusOK {
		e.refused.WithLabelValues(strconv.Itoa(status)).Inc()
		span.SetAttributes(semconv.HTTPResponseStatusCode(status))
		http.Error(w, http.StatusText(status), status)
		return nil, nil, false
	}
	kept := &keptConn{ResponseWriter: w}
	conn, err := websocket.Accept(kept, r, &websocket.AcceptOptions{
		// The origin was checked above; the library checks it again by the
		// same list, so it lets in nothing the list does not.
		OriginPatterns: e.cfg.AllowedOrigins,
		// A deflate context per connection would cost more memory than the
		// small messages save.
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		// Accept has answered the request itself.
		e.hub.Release(claims.Guest())
		span.SetStatus(codes.Error, "the upgrade failed")
		return nil, nil, false
	}
	span.SetAttributes(semconv.HTTPResponseStatusCode(http.StatusSwitchingProtocols))
	// One byte above the limit is read before the library would refuse the
	// message itself, with 1009: the service closes with 1008.
	conn.SetReadLimit(int64(e.cfg.MaxFrameBytes) + 1)
	player := personal.Player{ID: claims.PlayerID, Brand: claims.BrandID}
	return hub.NewClient(player, e.cfg.QueueFrames, claims.SessionExpires, kept.conn), conn, true
}

// admit runs the checks before the upgrade, in their order, and takes a slot
// in the hub; otherwise it returns the refusal's status. The instance takes
// no client until it is ready, by the same check as /healthz, and a guest
// takes a slot of the guests.
func (e *Endpoint) admit(r *http.Request) (ticket.Claims, int) {
	now := e.now()
	claims, err := e.signer.Verify(r.URL.Query().Get("ticket"), now)
	if err != nil || !claims.SessionExpires.After(now) {
		return ticket.Claims{}, http.StatusUnauthorized
	}
	if origin := r.Header.Get("Origin"); origin != "" && !slices.Contains(e.cfg.AllowedOrigins, origin) {
		return ticket.Claims{}, http.StatusForbidden
	}
	if !e.ready() || !e.hub.Reserve(claims.Guest()) {
		return ticket.Claims{}, http.StatusServiceUnavailable
	}
	return claims, http.StatusOK
}

// keptConn keeps the TCP connection websocket.Accept takes over, so the stop
// can cut a connection whose client does not answer 1001 in time.
type keptConn struct {
	http.ResponseWriter
	conn net.Conn
}

func (k *keptConn) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(k.ResponseWriter).Hijack()
	k.conn = conn
	return conn, rw, err
}
