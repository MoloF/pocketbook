package hub

import "github.com/MoloF/pocketbook/internal/realtime/personal"

// The error codes, for the tests that drive the hub from outside the
// package.
const (
	CodeBadTopic      = codeBadTopic
	CodeTooManyTopics = codeTooManyTopics
)

// SlotsHeld returns the slots the hub holds, of every connection and of the
// guests. A slot is given back after its client has left the hub, so a test
// that dials into a freed slot waits for these, not for the clients.
func (h *Hub) SlotsHeld() (all, guests int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.slots, h.guestSlots
}

// Held returns how many clients, players and topics the hub keeps.
func (h *Hub) Held() (clients, players, topics int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients), len(h.players), len(h.topics)
}

// ClientOf returns the player's one connection, nil when it has none.
func (h *Hub) ClientOf(p personal.Player) *Client {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.players[p] {
		return c
	}
	return nil
}

// TopicsOf returns how many topics the player's one connection has, -1
// without one.
func (h *Hub) TopicsOf(p personal.Player) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.players[p] {
		return len(c.topics)
	}
	return -1
}

// Pending returns how many messages wait in the client's queue.
func (c *Client) Pending() int {
	return c.pending()
}
