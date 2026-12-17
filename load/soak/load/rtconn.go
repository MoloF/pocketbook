package load

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// sessionSlack is how early a close 1000 may come before the end of the
// session the ticket names and still be the end of that session: the clocks
// are one, the timer of the service is not exact.
const sessionSlack = 2 * time.Second

// rtConn is one connection of a player and what it was asked and answered.
type rtConn struct {
	player     *rtPlayer
	conn       *websocket.Conn
	sessionEnd time.Time
	opened     time.Time
	readyCh    chan struct{}
	ended      chan struct{}

	mu      sync.Mutex
	nextID  int64
	pending map[int64]pendingCommand
	topics  map[string]*topicSeq
	ready   bool
	// closing is set when the harness closes the connection, stopping when
	// the stop of the service is to close it; endCode is the code it ended
	// with.
	closing  bool
	stopping bool
	endCode  websocket.StatusCode
}

// pendingCommand is a subscription or an unsubscription waiting for its ack.
type pendingCommand struct {
	unsubscribe bool
	topics      []string
}

// topicSeq is a topic of a connection: whether its snapshot came, the last
// seq, and whether it is being left.
type topicSeq struct {
	snapshot bool
	seq      int64
	leaving  bool
}

func newRTConn(p *rtPlayer, conn *websocket.Conn, sessionEnd time.Time) *rtConn {
	c := &rtConn{
		player: p, conn: conn, sessionEnd: sessionEnd, opened: time.Now(),
		readyCh: make(chan struct{}), ended: make(chan struct{}),
		pending: map[int64]pendingCommand{}, topics: map[string]*topicSeq{},
	}
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
	return c
}

func (c *rtConn) subscribe(ctx context.Context, topics []string) error {
	return c.send(ctx, false, topics)
}

// swapTopic leaves one event or market topic and subscribes to another of
// the line.
func (c *rtConn) swapTopic(ctx context.Context) {
	if c == nil {
		return
	}
	c.mu.Lock()
	var leave string
	for topic, state := range c.topics {
		if topic != "live" && !state.leaving {
			leave = topic
			break
		}
	}
	c.mu.Unlock()
	if leave == "" {
		return
	}
	events, markets := 1, 0
	if strings.HasPrefix(leave, "market:") {
		events, markets = 0, 1
	}
	if err := c.send(ctx, true, []string{leave}); err != nil {
		return
	}
	_ = c.send(ctx, false, c.player.rt.line.SomeTopics(events, markets))
}

// send sends a subscription, or an unsubscription, of the topics and notes
// it. A topic of a subscription that the connection has already is left out.
func (c *rtConn) send(ctx context.Context, unsubscribe bool, topics []string) error {
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	var named []string
	for _, topic := range topics {
		state, has := c.topics[topic]
		switch {
		case unsubscribe && has:
			state.leaving = true
			named = append(named, topic)
		case !unsubscribe && !has:
			c.topics[topic] = &topicSeq{}
			named = append(named, topic)
		}
	}
	c.pending[id] = pendingCommand{unsubscribe: unsubscribe, topics: named}
	c.mu.Unlock()
	op := "subscribe"
	if unsubscribe {
		op = "unsubscribe"
	}
	message, err := json.Marshal(map[string]any{"id": id, "op": op, "topics": named})
	if err != nil {
		return err
	}
	return write(ctx, c.conn, string(message))
}

// serverMessage is a message of the service as the harness reads it.
type serverMessage struct {
	ID    *int64          `json:"id"`
	Type  string          `json:"type"`
	Code  string          `json:"code"`
	Topic string          `json:"topic"`
	Seq   int64           `json:"seq"`
	Data  json.RawMessage `json:"data"`
}

// read reads the connection until it ends, checks every message against
// what was asked, and notes the deltas and the events.
func (c *rtConn) read() {
	defer close(c.ended)
	tally := c.player.rt.tally
	for {
		_, data, err := c.conn.Read(context.Background())
		now := time.Now()
		if err != nil {
			c.end(websocket.CloseStatus(err), err, now)
			return
		}
		var m serverMessage
		if err := json.Unmarshal(data, &m); err != nil {
			tally.violation(fmt.Sprintf("%s: a message that is no JSON", stamp()))
			continue
		}
		switch m.Type {
		case "ack":
			c.acked(m, now)
		case "snapshot", "delta":
			c.topicMessage(m, now)
		case "event":
			c.betEvent(m, now)
		case "error":
			tally.violation(fmt.Sprintf("%s: a player got the error %s", stamp(), m.Code))
		}
	}
}

func (c *rtConn) acked(m serverMessage, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m.ID == nil {
		return
	}
	command, found := c.pending[*m.ID]
	delete(c.pending, *m.ID)
	if found && command.unsubscribe {
		for _, topic := range command.topics {
			delete(c.topics, topic)
		}
	}
	if !c.ready {
		c.ready = true
		close(c.readyCh)
		c.player.noteReady(now)
	}
}

// betEvent notes the event of a bet the player's connection got.
func (c *rtConn) betEvent(m serverMessage, now time.Time) {
	var event struct {
		Kind   string `json:"kind"`
		BetID  string `json:"bet_id"`
		Status string `json:"status"`
	}
	if json.Unmarshal(m.Data, &event) == nil && event.Kind == "bet" && event.Status == "accepted" {
		c.player.rt.tally.event(event.BetID, now)
	}
}

// topicMessage checks a snapshot or a delta against the subscription: a
// snapshot comes once for a topic asked for, a delta after it with a larger
// seq; a delta of a topic being left is passed by.
func (c *rtConn) topicMessage(m serverMessage, now time.Time) {
	tally := c.player.rt.tally
	if problem := c.checkTopicMessage(m); problem != "" {
		tally.violation(stamp() + ": " + problem)
		return
	}
	if m.Type != "delta" || m.Topic == "live" {
		return
	}
	var delta struct {
		Selections []struct {
			SelectionID string `json:"selection_id"`
			Version     int64  `json:"version"`
			Removed     bool   `json:"removed"`
		} `json:"selections"`
	}
	if json.Unmarshal(m.Data, &delta) != nil {
		tally.violation(stamp() + ": a delta whose data is not selections")
		return
	}
	for _, s := range delta.Selections {
		if !s.Removed {
			tally.delta(s.SelectionID, s.Version, now)
		}
	}
}

// checkTopicMessage takes the message into the state of its topic and
// returns what is wrong with it, "" when nothing is.
func (c *rtConn) checkTopicMessage(m serverMessage) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.topics[m.Topic]
	switch {
	case state == nil:
		return fmt.Sprintf("a %s of %s, a topic not subscribed to", m.Type, m.Topic)
	case m.Type == "snapshot" && state.snapshot:
		return "a second snapshot of " + m.Topic
	case m.Type == "snapshot":
		state.snapshot, state.seq = true, m.Seq
	case state.leaving:
	case !state.snapshot:
		return "a delta of " + m.Topic + " before its snapshot"
	case m.Seq <= state.seq:
		return fmt.Sprintf("a delta of %s with seq %d after %d", m.Topic, m.Seq, state.seq)
	default:
		state.seq = m.Seq
	}
	return ""
}

// end notes how the connection ended: an end the harness asked for, the
// end of its session or the stop of the service is expected, any other one
// is not.
func (c *rtConn) end(code websocket.StatusCode, err error, now time.Time) {
	c.mu.Lock()
	c.endCode = code
	closing, stopping, wasReady := c.closing, c.stopping, c.ready
	c.mu.Unlock()
	c.player.noteGone(c, wasReady, now)
	switch {
	case closing:
	case stopping && code == websocket.StatusGoingAway:
	case code == websocket.StatusNormalClosure && !now.Before(c.sessionEnd.Add(-sessionSlack)):
	default:
		c.player.rt.tally.unexpectedClose(fmt.Sprintf("%s: a connection of a player ended with %d: %v", stamp(), code, withoutURL(err)))
	}
}

// close closes the connection with 1000 and waits for its end.
func (c *rtConn) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	_ = c.conn.Close(websocket.StatusNormalClosure, "")
	<-c.ended
}

// cut drops the connection and waits for its end.
func (c *rtConn) cut() {
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	_ = c.conn.CloseNow()
	<-c.ended
}
