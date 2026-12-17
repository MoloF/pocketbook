// Package realtimetest is what the tests of realtime-service's packages
// share: players and their tickets under the tests' key, a clock a test
// moves, a WebSocket client that reads the protocol's messages, the hub and
// the endpoint on an httptest server, and a producer of the topics the
// service reads. No production code imports it.
package realtimetest

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// Key is the key the tests sign their tickets with.
const Key = "0123456789abcdef0123456789abcdef"

// Origin is the one origin the tests allow.
const Origin = "https://app.pocketbook.test"

// Clock is a clock the test moves by hand.
type Clock struct {
	mu sync.Mutex
	at time.Time
}

// NewClock returns a clock at a fixed moment.
func NewClock() *Clock {
	return &Clock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
}

// Now is the clock's time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

// Add moves the clock on by d.
func (c *Clock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

// NewPlayer returns a player of a brand of its own.
func NewPlayer() personal.Player {
	return personal.Player{ID: uuid.Must(uuid.NewV7()).String(), Brand: uuid.Must(uuid.NewV7()).String()}
}

// GuestOf is the guest of p's brand: whom BFF gives a ticket for a page of
// the brand nobody signed in on.
func GuestOf(p personal.Player) personal.Player {
	return personal.Player{Brand: p.Brand}
}

// Ticket signs p's ticket at now, whose session ends after session.
func Ticket(t *testing.T, p personal.Player, now time.Time, session time.Duration) string {
	t.Helper()
	signer, err := ticket.NewSigner([]byte(Key))
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(p.ID, p.Brand, now.Add(session), now)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// Client is a test's WebSocket client.
type Client struct {
	t    *testing.T
	Conn *websocket.Conn
}

// Message is a server's message as a test reads it.
type Message struct {
	ID    *int64          `json:"id"`
	Type  string          `json:"type"`
	Code  string          `json:"code"`
	Topic string          `json:"topic"`
	Seq   int64           `json:"seq"`
	Data  json.RawMessage `json:"data"`
}

// Dial opens a connection to url, or fails the test.
func Dial(t *testing.T, url string, header http.Header) *Client {
	t.Helper()
	return dialWith(t, url, &websocket.DialOptions{HTTPHeader: header})
}

// DialSlow dials with a small receive buffer, so the socket of a client that
// does not read fills soon.
func DialSlow(t *testing.T, url string) *Client {
	t.Helper()
	dialer := &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var setErr error
		err := raw.Control(func(fd uintptr) {
			setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
		})
		if err != nil {
			return err
		}
		return setErr
	}}
	client := &http.Client{Transport: &http.Transport{DialContext: dialer.DialContext}}
	t.Cleanup(client.CloseIdleConnections)
	return dialWith(t, url, &websocket.DialOptions{HTTPClient: client})
}

func dialWith(t *testing.T, url string, options *websocket.DialOptions) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, response, err := websocket.Dial(ctx, url, options)
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	conn.SetReadLimit(1 << 20)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return &Client{t: t, Conn: conn}
}

// Refusal dials url and returns the refused handshake's status.
func Refusal(t *testing.T, url string, header http.Header) int {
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

// Send writes text as a text message.
func (c *Client) Send(text string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Conn.Write(ctx, websocket.MessageText, []byte(text)); err != nil {
		c.t.Fatalf("send %.60q: %v", text, err)
	}
}

// Next reads the next message within wait, or fails the test.
func (c *Client) Next(wait time.Duration) Message {
	c.t.Helper()
	m, err := c.Read(wait)
	if err != nil {
		c.t.Fatalf("read a message: %v", err)
	}
	return m
}

// Read reads the next message within wait.
func (c *Client) Read(wait time.Duration) (Message, error) {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	kind, data, err := c.Conn.Read(ctx)
	if err != nil {
		return Message{}, err
	}
	if kind != websocket.MessageText {
		return Message{}, errors.New("a binary message")
	}
	var m Message
	if err := json.Unmarshal(data, &m); err != nil {
		return Message{}, err
	}
	return m, nil
}

// ClosedWith reads until the connection closes and returns its code; -1 when
// it ended without a close frame.
func (c *Client) ClosedWith(wait time.Duration) websocket.StatusCode {
	c.t.Helper()
	deadline := time.Now().Add(wait)
	for {
		_, err := c.Read(time.Until(deadline))
		if err == nil {
			continue
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("the connection was not closed within %s", wait)
		}
		return websocket.CloseStatus(err)
	}
}
