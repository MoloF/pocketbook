package hub

import (
	"time"

	"github.com/coder/websocket"
)

// CloseAll begins the stop: no connection is let in any more, and every one
// is told to close with 1001.
func (h *Hub) CloseAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closing = true
	for c := range h.clients {
		c.End(websocket.StatusGoingAway, goingAwayReason)
	}
}

// DropAll cuts every connection still open, without a close handshake: those
// whose clients did not answer 1001 in time. It closes them under the hub's
// lock: TestReadWatched_hubStall and TestRun_hangingHubStalls in package
// events hang the hub through it, with a connection whose Close waits, and
// need another way if the closes leave the lock.
func (h *Hub) DropAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		c.drop()
	}
}

// WaitUntil returns true once every slot is given back, false when the
// deadline comes first.
func (h *Hub) WaitUntil(deadline time.Time) bool {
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
