package realtime

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// hub is the one hub of the instance (DEC-100090): the topics with their
// subscribers and their seq, the connections of every player, and the copy
// of the line the snapshots and the deltas are made from. One lock guards
// all of it; the subscriptions of a connection change only under it.
//
// Nothing under the lock waits for a client: a message is put in the queue
// of each subscriber without waiting, and a client whose queue is full is
// told to close with 1013. So a slow client never holds up the others or
// the reading of Kafka.
type hub struct {
	line           *Line
	maxConnections int
	// maxGuests is the most connections of guests among maxConnections: a
	// guest needs no sign-in, so the rest is kept for the players
	// (DEC-100172).
	maxGuests int
	maxTopics int

	mu      sync.Mutex
	topics  map[string]*topicState
	players map[playerKey]map[*client]struct{}
	clients map[*client]struct{}
	// slots counts the connections the instance holds or is opening: a
	// handshake takes one before the upgrade, so that the limit holds while
	// it runs. guestSlots counts those of guests among them.
	slots, guestSlots int
	// guestConnections and playerConnections count the open connections
	// of each kind, which every scrape of /metrics reads without the lock;
	// they change under it, in register and unregister.
	guestConnections, playerConnections atomic.Int64
	// closing is set at the stop: no connection is let in from then on.
	closing bool
	// running has one for every slot taken, until it is given back; the
	// stop waits for it.
	running sync.WaitGroup
}

// topicState is a topic with subscribers: its seq counts the deltas it has
// sent. A topic nobody subscribes to is not kept, and starts from 0 again.
type topicState struct {
	seq         int64
	subscribers map[*client]struct{}
}

// playerKey is whom a personal event is for: the player and the brand of
// the ticket of a connection. A guest has no player.
type playerKey struct {
	player, brand string
}

// guest reports whether the key is that of a guest, who gets no personal
// event.
func (k playerKey) guest() bool {
	return k.player == ""
}

func newHub(line *Line, maxConnections, maxGuests, maxTopics int) *hub {
	return &hub{
		line:           line,
		maxConnections: maxConnections,
		maxGuests:      maxGuests,
		maxTopics:      maxTopics,
		topics:         map[string]*topicState{},
		players:        map[playerKey]map[*client]struct{}{},
		clients:        map[*client]struct{}{},
	}
}

// reserve takes a slot for a connection of a guest or of a player; false
// when the instance holds maxConnections already, a guest finds maxGuests
// slots of guests taken, or the instance is stopping.
func (h *hub) reserve(guest bool) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing || h.slots >= h.maxConnections || (guest && h.guestSlots >= h.maxGuests) {
		return false
	}
	h.slots++
	if guest {
		h.guestSlots++
	}
	h.running.Add(1)
	return true
}

// release gives back a slot reserve took for a guest or a player.
func (h *hub) release(guest bool) {
	h.mu.Lock()
	h.slots--
	if guest {
		h.guestSlots--
	}
	h.mu.Unlock()
	h.running.Done()
}

// register lets the client of an open connection in: the personal events
// of its player reach it from now on. A guest has no player and is not
// among the players: no personal event ever reaches it. A client that comes
// in once the stop has begun is closed with 1001 at once.
func (h *hub) register(c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[c] = struct{}{}
	h.counterOf(c).Add(1)
	if !c.player.guest() {
		clients := h.players[c.player]
		if clients == nil {
			clients = map[*client]struct{}{}
			h.players[c.player] = clients
		}
		clients[c] = struct{}{}
	}
	if h.closing {
		c.end(websocket.StatusGoingAway, goingAwayReason)
	}
}

// unregister takes the client out of every topic and of its player.
func (h *hub) unregister(c *client) {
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

// connections is how many connections are open.
func (h *hub) connections() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// connectionsOf is how many connections of guests, or of players, are
// open, read without the lock of the hub.
func (h *hub) connectionsOf(guest bool) int {
	if guest {
		return int(h.guestConnections.Load())
	}
	return int(h.playerConnections.Load())
}

// counterOf is the counter of the open connections of the kind of c.
func (h *hub) counterOf(c *client) *atomic.Int64 {
	if c.player.guest() {
		return &h.guestConnections
	}
	return &h.playerConnections
}

// subscribe adds the topics to the subscription of the client: ack, then a
// snapshot of every topic it did not have. A subscription that would go
// beyond maxTopics is refused whole with TOO_MANY_TOPICS. The topics are
// valid: the connection checked them.
func (h *hub) subscribe(c *client, id int64, topics []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var added []string
	for _, topic := range topics {
		if _, has := c.topics[topic]; !has && !slices.Contains(added, topic) {
			added = append(added, topic)
		}
	}
	if len(c.topics)+len(added) > h.maxTopics {
		c.enqueue("", errorFrame(id, codeTooManyTopics))
		return
	}
	c.enqueue("", ackFrame(id))
	for _, topic := range added {
		state := h.topics[topic]
		if state == nil {
			state = &topicState{subscribers: map[*client]struct{}{}}
			h.topics[topic] = state
		}
		state.subscribers[c] = struct{}{}
		c.topics[topic] = struct{}{}
		c.enqueue("", snapshotFrame(topic, state.seq, h.snapshot(topic)))
	}
}

// snapshot is the whole state of a topic now. The caller holds mu, so no
// delta of the topic is made while it is read.
func (h *hub) snapshot(topic string) any {
	if topic == topicLive {
		return h.line.liveView()
	}
	if id, found := strings.CutPrefix(topic, eventPrefix); found {
		return h.line.eventView(id)
	}
	id, _ := strings.CutPrefix(topic, marketPrefix)
	return h.line.marketView(id)
}

// unsubscribe takes the topics out of the subscription of the client and
// answers ack. A topic it does not have is passed by.
func (h *hub) unsubscribe(c *client, id int64, topics []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, topic := range topics {
		if _, has := c.topics[topic]; has {
			h.leave(c, topic)
		}
	}
	c.enqueue("", ackFrame(id))
}

// leave takes the client out of the topic. The caller holds mu.
func (h *hub) leave(c *client, topic string) {
	delete(c.topics, topic)
	if state := h.topics[topic]; state != nil {
		delete(state.subscribers, c)
		if len(state.subscribers) == 0 {
			delete(h.topics, topic)
		}
	}
}

// applyState applies a state of a selection to the line and sends the
// delta to the subscribers of its event and of its market, and to those of
// live when the event came or went.
func (h *hub) applyState(update *linev1.LineUpdated, at Position) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, changed, err := h.line.apply(update, at)
	if changed {
		h.publish(c)
	}
	return err
}

// applyTombstone takes a selection out of the line and tells the
// subscribers.
func (h *hub) applyTombstone(selectionID string, at Position) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, changed, err := h.line.remove(selectionID, at)
	if changed {
		h.publish(c)
	}
	return err
}

// publish sends the deltas of one change. A delta is encoded once per
// topic, and every subscriber gets the same bytes (DEC-100090). The caller
// holds mu.
func (h *hub) publish(c change) {
	view := selectionView{SelectionID: c.selection, MarketID: c.state.market}
	if c.removed {
		view.Removed = true
	} else {
		view.Odds, view.Status, view.Version = c.state.odds, statusName(c.state.status), c.state.version
	}
	for _, topic := range []string{eventPrefix + c.state.event, marketPrefix + c.state.market} {
		h.send(topic, c.selection, selectionsDelta{Selections: []selectionView{view}})
	}
	if c.liveChanged {
		delta := liveDelta{Removed: []string{c.state.event}}
		if c.live {
			delta = liveDelta{Added: []string{c.state.event}}
		}
		h.send(topicLive, c.state.event, delta)
	}
}

// send gives the next seq of the topic to the delta and puts it in the queue
// of every subscriber. A delta replaces one of the same topic and the same
// item still waiting in a queue. The caller holds mu.
func (h *hub) send(topic, item string, data any) {
	state := h.topics[topic]
	if state == nil {
		return
	}
	state.seq++
	frame := deltaFrame(topic, state.seq, data)
	key := topic + "\x00" + item
	for c := range state.subscribers {
		c.enqueue(key, frame)
	}
}

// deliver puts a personal event in the queue of every connection of its
// player and brand.
func (h *hub) deliver(to playerKey, frame []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.players[to] {
		c.enqueue("", frame)
	}
}

// closeAll begins the stop: no connection is let in any more, and every one
// is told to close with 1001.
func (h *hub) closeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closing = true
	for c := range h.clients {
		c.end(websocket.StatusGoingAway, goingAwayReason)
	}
}

// dropAll cuts every connection still open, without a close handshake: the
// ones whose clients did not answer 1001 in time.
func (h *hub) dropAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		c.drop()
	}
}

// waitUntil returns true once every slot is given back, false when the
// deadline comes first.
func (h *hub) waitUntil(deadline time.Time) bool {
	done := make(chan struct{})
	go func() {
		h.running.Wait()
		close(done)
	}()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}
