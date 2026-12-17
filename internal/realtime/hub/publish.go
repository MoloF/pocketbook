package hub

import (
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
)

// ApplyState applies a selection's state to the line's copy and sends its
// deltas to its event's and market's subscribers, and to live's when the
// event came or went.
func (h *Hub) ApplyState(update *linev1.LineUpdated, at line.Position) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, changed, err := h.line.Apply(update, at)
	if changed {
		h.publish(c)
	}
	return err
}

// ApplyTombstone takes a selection out of the line's copy and tells the
// subscribers.
func (h *Hub) ApplyTombstone(selectionID string, at line.Position) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, changed, err := h.line.Remove(selectionID, at)
	if changed {
		h.publish(c)
	}
	return err
}

// publish sends the deltas of one change. The caller holds mu.
func (h *Hub) publish(c line.Change) {
	for _, delta := range c.Deltas() {
		h.send(delta)
	}
}

// send gives the delta its topic's next seq and puts it in every
// subscriber's queue, where it replaces a delta of the same item still
// waiting. A delta is encoded once, and every subscriber gets the same bytes.
// The caller holds mu.
func (h *Hub) send(delta line.Delta) {
	state := h.topics[delta.Topic]
	if state == nil {
		return
	}
	state.seq++
	frame := deltaFrame(delta.Topic, state.seq, delta.Data)
	key := delta.Topic + "\x00" + delta.Item
	for c := range state.subscribers {
		c.enqueue(key, frame)
	}
}

// Deliver queues a personal event for every connection its player has under
// its brand.
func (h *Hub) Deliver(to personal.Player, shown any) {
	frame := eventFrame(shown)
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.players[to] {
		c.enqueue("", frame)
	}
}
