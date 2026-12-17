// Package hub is realtime-service's hub, one per instance: the topics with
// their subscribers and seq, each player's connections, the slots the
// handshakes take, and every connection's queue. It is the scenario layer:
// the WebSocket transport admits connections and hands it their commands,
// the events transport the line's messages and the personal events; the
// rules come from line and personal. One lock guards the hub, and nothing
// under it waits for a client.
//
// The rules are written in MEC-REALTIME.
package hub

import (
	"sync"
	"sync/atomic"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
)

// Hub holds the instance's subscriptions and connections, and the copy of
// the line its snapshots and deltas are made from. One lock guards all of it;
// a connection's subscription changes only under it.
//
// A message is put in each subscriber's queue without waiting, and a client
// whose queue is full is told to close with 1013, so a slow client never
// holds up the others or the reading of Kafka.
type Hub struct {
	line   *line.Line
	limits Limits

	mu      sync.Mutex
	topics  map[string]*topicState
	players map[personal.Player]map[*Client]struct{}
	clients map[*Client]struct{}
	// slots counts the connections the instance holds or is opening: a
	// handshake takes one before the upgrade, so the limit holds while it
	// runs. guestSlots counts the guests' among them.
	slots, guestSlots int
	// guestConnections and playerConnections count each kind's open
	// connections, which every scrape of /metrics reads without the lock;
	// they change under it, in Register and Unregister.
	guestConnections, playerConnections atomic.Int64
	// closing is set at the stop: no connection is let in from then on.
	closing bool
	// running has one for every slot taken, until it is given back; the
	// stop waits for it.
	running sync.WaitGroup
}

// Limits bound the hub: the connections it holds, the guests among them, and
// one connection's topics. A guest needs no sign-in, so the rest of the
// connections is kept for the players.
type Limits struct {
	Connections, Guests, Topics int
}

// topicState is a topic with subscribers: its seq counts the deltas it has
// sent. A topic nobody subscribes to is not kept, and starts from 0 again.
type topicState struct {
	seq         int64
	subscribers map[*Client]struct{}
}

// New returns the hub over the line's copy.
func New(l *line.Line, limits Limits) *Hub {
	return &Hub{
		line:    l,
		limits:  limits,
		topics:  map[string]*topicState{},
		players: map[personal.Player]map[*Client]struct{}{},
		clients: map[*Client]struct{}{},
	}
}

// Reserve takes a slot for a guest's or a player's connection; false when
// the instance holds its connections already, a guest finds the guests'
// slots taken, or the instance is stopping.
func (h *Hub) Reserve(guest bool) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing || h.slots >= h.limits.Connections || (guest && h.guestSlots >= h.limits.Guests) {
		return false
	}
	h.slots++
	if guest {
		h.guestSlots++
	}
	h.running.Add(1)
	return true
}

// Release gives back a slot Reserve took.
func (h *Hub) Release(guest bool) {
	h.mu.Lock()
	h.slots--
	if guest {
		h.guestSlots--
	}
	h.mu.Unlock()
	h.running.Done()
}

// Register lets an open connection's client in: its player's personal events
// reach it from now on. A guest is not among the players, so no personal
// event ever reaches it. A client that comes in once the stop has begun is
// closed with 1001 at once.
func (h *Hub) Register(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[c] = struct{}{}
	h.counterOf(c).Add(1)
	if !c.player.Guest() {
		clients := h.players[c.player]
		if clients == nil {
			clients = map[*Client]struct{}{}
			h.players[c.player] = clients
		}
		clients[c] = struct{}{}
	}
	if h.closing {
		c.End(websocket.StatusGoingAway, goingAwayReason)
	}
}

// Unregister takes the client out of every topic and of its player.
func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients, c)
	h.counterOf(c).Add(-1)
	if clients := h.players[c.player]; clients != nil {
		delete(clients, c)
		if len(clients) == 0 {
			delete(h.players, c.player)
		}
	}
	for topic := range c.topics {
		h.leave(c, topic)
	}
}

// Connections returns how many connections are open.
func (h *Hub) Connections() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// ConnectionsOf returns how many guests', or players', connections are open,
// read without the hub's lock.
func (h *Hub) ConnectionsOf(guest bool) int {
	if guest {
		return int(h.guestConnections.Load())
	}
	return int(h.playerConnections.Load())
}

func (h *Hub) counterOf(c *Client) *atomic.Int64 {
	if c.player.Guest() {
		return &h.guestConnections
	}
	return &h.playerConnections
}
