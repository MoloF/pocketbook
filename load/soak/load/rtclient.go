package load

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

const (
	// The topics a player subscribes to besides live.
	playerEventTopics  = 5
	playerMarketTopics = 5
	topicChangeEvery   = 20 * time.Second
	reconnectEvery     = time.Minute
	// reconnectOverlap is how long the old connection of a player keeps
	// reading after the new one is subscribed: what the hub put in its
	// queue before the new one came in is written by then.
	reconnectOverlap = time.Second
	// eventGrace is how long a personal event may take to reach the
	// player: a player without a connection within that time after its bet
	// was sent does not have to get the event of the bet.
	eventGrace = 5 * time.Second
)

// rtGuest is the connection of a guest: subscribed to live, it counts
// every personal event it gets, which must be none.
type rtGuest struct {
	conn *websocket.Conn
	done chan struct{}
}

// connectGuest takes a ticket of a guest of the brand, connects, subscribes
// to live and reads until the connection ends.
func connectGuest(ctx context.Context, rt *Realtime, brand string) (*rtGuest, error) {
	signed, err := rt.tickets.guestTicket(ctx, brand)
	if err != nil {
		return nil, err
	}
	conn, err := dialRealtime(ctx, rt.wsURL, signed, false)
	if err != nil {
		return nil, err
	}
	if err := write(ctx, conn, `{"id":1,"op":"subscribe","topics":["live"]}`); err != nil {
		_ = conn.CloseNow()
		return nil, err
	}
	g := &rtGuest{conn: conn, done: make(chan struct{})}
	go func() {
		defer close(g.done)
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			var m serverMessage
			if json.Unmarshal(data, &m) == nil && m.Type == "event" {
				rt.tally.guestEvent()
			}
		}
	}()
	return g, nil
}

// rtPlayer is a player of the run and its connections: one, or two while it
// connects again.
type rtPlayer struct {
	id string
	rt *Realtime

	mu    sync.Mutex
	conns map[*rtConn]struct{}
	// ready counts the connections that have their first ack; since is when
	// the first of them had it, gapFrom when the last one went.
	ready   int
	since   time.Time
	gapFrom time.Time
	gaps    []measure.Window
}

// run plays the scenario of the player until ctx is done: a topic swapped
// every topicChangeEvery, a new connection every reconnectEvery, the first
// of each at a moment of its own so that the players do not all come at
// once, and a new connection whenever the service closed the one there was.
func (p *rtPlayer) run(ctx context.Context) {
	current := p.current()
	change := time.NewTimer(rand.N(topicChangeEvery))
	defer change.Stop()
	reconnect := time.NewTimer(rand.N(reconnectEvery))
	defer reconnect.Stop()
	for {
		ended := closedChannel
		if current != nil {
			ended = current.ended
		}
		select {
		case <-ctx.Done():
			return
		case <-ended:
			next, err := p.connect(ctx)
			if err != nil {
				if !harness.Sleep(ctx, time.Second) {
					return
				}
				continue
			}
			current = next
		case <-change.C:
			current.swapTopic(ctx)
			change.Reset(topicChangeEvery)
		case <-reconnect.C:
			next, err := p.connect(ctx)
			if err == nil {
				if !harness.Sleep(ctx, reconnectOverlap) {
					return
				}
				current.close()
				current = next
			}
			reconnect.Reset(reconnectEvery)
		}
	}
}

// closedChannel stands for the end of a connection a player does not have.
var closedChannel = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// current is the newest connection of the player.
func (p *rtPlayer) current() *rtConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	var newest *rtConn
	for c := range p.conns {
		if newest == nil || c.opened.After(newest.opened) {
			newest = c
		}
	}
	return newest
}

// connect opens a connection of the player and counts one that could not be
// made as an unexpected close.
func (p *rtPlayer) connect(ctx context.Context) (*rtConn, error) {
	c, err := p.open(ctx)
	if err == nil {
		return c, nil
	}
	if ctx.Err() != nil {
		return nil, harness.ErrInterrupted
	}
	p.rt.tally.unexpectedClose(fmt.Sprintf("%s: a player could not connect: %v", stamp(), err))
	return nil, err
}

// open takes a ticket, connects and subscribes to live, playerEventTopics
// events and playerMarketTopics markets, and returns once the subscription
// is answered. A connection that does not get that far is cut.
func (p *rtPlayer) open(ctx context.Context) (*rtConn, error) {
	signed, end, err := p.rt.tickets.ticket(ctx, p.id)
	if err != nil {
		return nil, err
	}
	conn, err := dialRealtime(ctx, p.rt.wsURL, signed, false)
	if err != nil {
		return nil, err
	}
	c := newRTConn(p, conn, end)
	go c.read()
	topics := append([]string{"live"}, p.rt.line.SomeTopics(playerEventTopics, playerMarketTopics)...)
	if err := c.subscribe(ctx, topics); err != nil {
		c.cut()
		return nil, err
	}
	select {
	case <-c.readyCh:
		return c, nil
	case <-c.ended:
		c.cut()
		return nil, errors.New("the connection ended before its subscription was answered")
	case <-time.After(harness.HangAfter):
		c.cut()
		return nil, fmt.Errorf("the subscription was not answered within %s", harness.HangAfter)
	case <-ctx.Done():
		c.cut()
		return nil, harness.ErrInterrupted
	}
}

// closeAll closes every connection of the player with 1000, as a client that
// leaves does, and waits for them to end.
func (p *rtPlayer) closeAll() {
	for _, c := range p.connections() {
		c.close()
	}
}

// cut drops every connection of the player without a close handshake.
func (p *rtPlayer) cut() {
	for _, c := range p.connections() {
		c.cut()
	}
}

// connections are the connections the player holds now.
func (p *rtPlayer) connections() []*rtConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	conns := make([]*rtConn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	return conns
}

// noteReady and noteGone keep the times the player had no connection to get
// its events on.
func (p *rtPlayer) noteReady(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ready++
	if p.since.IsZero() {
		p.since = now
	}
	if p.ready == 1 && !p.gapFrom.IsZero() {
		p.gaps = append(p.gaps, measure.Window{From: p.gapFrom, To: now})
		p.gapFrom = time.Time{}
	}
}

func (p *rtPlayer) noteGone(c *rtConn, wasReady bool, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, c)
	if !wasReady {
		return
	}
	p.ready--
	if p.ready == 0 {
		p.gapFrom = now
	}
}

// expects tells whether the player had to get the event of a bet sent at
// sent: it had a connection from before then, and kept one for eventGrace.
func (p *rtPlayer) expects(sent time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.since.IsZero() || !p.since.Before(sent) {
		return false
	}
	excused := measure.Window{From: sent, To: sent.Add(eventGrace)}
	for _, gap := range p.gaps {
		if gap.From.Before(excused.To) && gap.To.After(excused.From) {
			return false
		}
	}
	return p.gapFrom.IsZero() || !p.gapFrom.Before(excused.To)
}
