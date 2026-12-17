package wsapi

import (
	"context"
	"io"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/internal/realtime/hub"
)

// The reasons the endpoint closes a connection with, as the close frame
// carries them. They say what happened and nothing of what the client sent.
const (
	sessionOverReason = "the session is over"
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

// read reads the client's commands until the connection ends. A message that
// is none of the three commands, a binary or too large one, or a command
// above the limit ends the connection with 1008.
func (e *Endpoint) read(c *hub.Client, conn *websocket.Conn) {
	limit := newCommandLimit(e.cfg.CommandsPerSecond, e.cfg.CommandBurst)
	for {
		data, ok := e.readMessage(c, conn)
		if !ok {
			return
		}
		if !limit.allow(e.now()) {
			c.End(websocket.StatusPolicyViolation, tooFastReason)
			return
		}
		cmd, err := parseCommand(data)
		if err != nil {
			c.End(websocket.StatusPolicyViolation, notCommandReason)
			return
		}
		switch cmd.Op {
		case opPing:
			c.Pong(cmd.ID)
		case opSubscribe:
			e.hub.Subscribe(c, *cmd.ID, cmd.Topics)
		case opUnsubscribe:
			e.hub.Unsubscribe(c, *cmd.ID, cmd.Topics)
		}
	}
}

// readMessage reads the client's next text message; false once the
// connection has ended: the client closed it, or sent a binary or too large
// message.
func (e *Endpoint) readMessage(c *hub.Client, conn *websocket.Conn) ([]byte, bool) {
	kind, reader, err := conn.Reader(context.Background())
	if err != nil {
		c.Gone(closedByClient)
		return nil, false
	}
	if kind != websocket.MessageText {
		c.End(websocket.StatusPolicyViolation, binaryReason)
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(reader, int64(e.cfg.MaxFrameBytes)+1))
	if err != nil {
		c.Gone(closedByClient)
		return nil, false
	}
	if len(data) > e.cfg.MaxFrameBytes {
		c.End(websocket.StatusPolicyViolation, tooLargeReason)
		return nil, false
	}
	return data, true
}

// write writes the client's queue, pings it, and ends the session when the
// token its ticket was issued for expires.
func (e *Endpoint) write(c *hub.Client, conn *websocket.Conn) {
	ping := time.NewTicker(e.cfg.PingInterval)
	defer ping.Stop()
	session := time.NewTimer(c.SessionEnd().Sub(e.now()))
	defer session.Stop()
	for e.flush(c, conn) {
		select {
		case <-c.Wake():
		case <-ping.C:
			e.ping(c, conn)
		case <-session.C:
			c.End(websocket.StatusNormalClosure, sessionOverReason)
		}
	}
}

// flush writes every queued message; false once the connection has ended,
// with the ending carried out.
func (e *Endpoint) flush(c *hub.Client, conn *websocket.Conn) bool {
	for {
		frame, end := c.Next()
		if end != nil {
			carryOut(conn, end)
			return false
		}
		if frame == nil {
			return true
		}
		if err := e.writeFrame(conn, frame); err != nil {
			c.Gone(connectionLost)
			_ = conn.CloseNow()
			return false
		}
	}
}

// carryOut ends the connection as the ending says: with a close handshake,
// or cut without one.
func carryOut(conn *websocket.Conn, end *hub.Ending) {
	if end.Code == 0 {
		_ = conn.CloseNow()
		return
	}
	_ = conn.Close(end.Code, end.Reason)
}

func (e *Endpoint) writeFrame(conn *websocket.Conn, frame []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), e.cfg.WriteTimeout)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, frame)
}

// ping pings the client; a pong that does not come in time loses the
// connection.
func (e *Endpoint) ping(c *hub.Client, conn *websocket.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), e.cfg.WriteTimeout)
	defer cancel()
	if err := conn.Ping(ctx); err != nil {
		c.Gone(connectionLost)
	}
}
