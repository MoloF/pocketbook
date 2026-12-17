package hub

import (
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/internal/realtime/personal"
)

// The reasons the hub closes a connection with, as the close frame carries
// them. They say what happened and nothing of what the client sent.
const (
	goingAwayReason = "the service is stopping"
	tooSlowReason   = "the client reads too slowly"
)

// Ending is how a connection ends: with a close handshake of Code, or, when
// Code is 0, cut without one. Label is its realtime_closes_total label.
type Ending struct {
	Code   websocket.StatusCode
	Reason string
	Label  string
}

// Client is one connection as the hub sees it: its subscription and the queue
// of messages waiting to be written to it.
//
// A connection has two goroutines: one reads its commands, the other writes
// its queue and pings it. Either of them, the hub and the stop may end it;
// the first ending holds, and the writer carries it out.
type Client struct {
	player personal.Player
	// sessionEnd is when the token the ticket was issued for expires: the
	// connection is closed with 1000 then.
	sessionEnd time.Time
	// raw is the TCP connection under the WebSocket, which DropAll cuts.
	raw net.Conn
	// topics is the subscription; only the hub reads and changes it, under
	// its lock.
	topics map[string]struct{}

	mu sync.Mutex
	// queue holds limit messages at most. A message with a key replaces the
	// one with the same key still in the queue and moves to the end, so a
	// topic's seq keeps growing in the order the client reads.
	queue  []queued
	limit  int
	ending *Ending
	wake   chan struct{}
}

// queued is a message in a client's queue; key is "" for one that is never
// replaced.
type queued struct {
	key   string
	frame []byte
}

// NewClient returns the client of a connection upgraded on raw, whose queue
// holds limit messages at most.
func NewClient(player personal.Player, limit int, sessionEnd time.Time, raw net.Conn) *Client {
	return &Client{
		player:     player,
		sessionEnd: sessionEnd,
		raw:        raw,
		topics:     map[string]struct{}{},
		limit:      limit,
		wake:       make(chan struct{}, 1),
	}
}

// Player is whom the connection's ticket is for.
func (c *Client) Player() personal.Player {
	return c.player
}

// SessionEnd is when the session of the connection's ticket ends.
func (c *Client) SessionEnd() time.Time {
	return c.sessionEnd
}

// Pong queues the answer to a ping, with its id.
func (c *Client) Pong(id *int64) {
	c.enqueue("", pongFrame(id))
}

// enqueue puts a message in the queue without waiting. A full queue ends the
// connection with 1013: the client does not keep up with what it subscribed
// to.
func (c *Client) enqueue(key string, frame []byte) {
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
		c.endLocked(&Ending{Code: websocket.StatusTryAgainLater, Reason: tooSlowReason, Label: strconv.Itoa(int(websocket.StatusTryAgainLater))})
		return
	}
	c.queue = append(c.queue, queued{key: key, frame: frame})
	c.signal()
}

// End ends the connection with a close handshake of the code.
func (c *Client) End(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endLocked(&Ending{Code: code, Reason: reason, Label: strconv.Itoa(int(code))})
}

// Gone ends a connection that can take no close handshake: the client
// closed it, or it was lost. label says which.
func (c *Client) Gone(label string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endLocked(&Ending{Label: label})
}

func (c *Client) endLocked(e *Ending) {
	if c.ending != nil {
		return
	}
	c.ending = e
	c.queue = nil
	c.signal()
}

// drop cuts the TCP connection: what the writer and the reader wait for on
// it fails at once.
func (c *Client) drop() {
	if c.raw != nil {
		_ = c.raw.Close()
	}
}

func (c *Client) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Wake receives once something is queued or the connection ends.
func (c *Client) Wake() <-chan struct{} {
	return c.wake
}

// Next returns the next message to write, or the ending once there is one;
// neither while the queue is empty.
func (c *Client) Next() ([]byte, *Ending) {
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

// Ended is how the connection ended, nil while it runs.
func (c *Client) Ended() *Ending {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ending
}

// pending is how many messages wait in the queue.
func (c *Client) pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}
