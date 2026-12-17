package hub_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.uber.org/goleak"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/internal/realtime/realtimetest"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests here drive the hub through real connections to the WebSocket
// endpoint, and look at what it holds.

// The limits that keep the connection open: a message of exactly 4 KB is
// taken; a topic that is none is refused with BAD_TOPIC and the 201st topic
// with TOO_MANY_TOPICS, and neither changes the subscription.
func TestSubscribe_refusalsKeepConnection(t *testing.T) {
	b := realtimetest.NewBench(t, nil)
	p := realtimetest.NewPlayer()
	c := b.Connect(t, p)

	ping := `{"id":1,"op":"ping"}`
	c.Send(ping + strings.Repeat(" ", 4096-len(ping)))
	if m := c.Next(5 * time.Second); m.Type != "pong" {
		t.Fatalf("a message of 4096 bytes: %+v, want pong", m)
	}

	c.Send(`{"id":2,"op":"subscribe","topics":["live","event:"]}`)
	if m := c.Next(5 * time.Second); m.Type != "error" || m.Code != hub.CodeBadTopic || *m.ID != 2 {
		t.Fatalf("a topic that is none: %+v, want error BAD_TOPIC of 2", m)
	}

	topics := make([]string, 0, 200)
	for i := range 200 {
		topics = append(topics, fmt.Sprintf(`"market:%d"`, i))
	}
	c.Send(`{"id":3,"op":"subscribe","topics":[` + strings.Join(topics, ",") + `]}`)
	if m := c.Next(5 * time.Second); m.Type != "ack" {
		t.Fatalf("200 topics: %+v, want ack", m)
	}
	for range 200 {
		c.Next(5 * time.Second)
	}
	c.Send(`{"id":4,"op":"subscribe","topics":["market:200"]}`)
	if m := c.Next(5 * time.Second); m.Type != "error" || m.Code != hub.CodeTooManyTopics || *m.ID != 4 {
		t.Fatalf("the 201st topic: %+v, want error TOO_MANY_TOPICS of 4", m)
	}
	c.Send(`{"id":5,"op":"ping"}`)
	if m := c.Next(5 * time.Second); m.Type != "pong" || *m.ID != 5 {
		t.Fatalf("after the refusals: %+v, want pong 5: the connection stays", m)
	}
	if got := b.Hub.TopicsOf(p); got != 200 {
		t.Errorf("the connection has %d topics, want the 200 it had", got)
	}
}

// A client that does not read is closed with 1013 once its queue is full,
// and the client next to it on the same topic gets every delta in time: the
// hub never waits for a client.
//
// The next batch of deltas goes out once the fast client has read the last
// one: on a loaded machine a client that reads all the time can still fall a
// whole queue behind a hub that sends without a pause, and the service then
// rightly closes it with 1013 too. Nor is the fast client closed before it
// has read every delta: its close handshake would drop those still on their
// way. The slow client's writer waits on its full socket for a minute, so a
// hub that waited for that client would hold a batch far beyond its
// deadline.
func TestApplyState_slowClient(t *testing.T) {
	b := realtimetest.NewBench(t, func(c *realtimetest.BenchConfig) { c.WriteTimeout = time.Minute })
	slowPlayer := realtimetest.NewPlayer()
	slow := realtimetest.DialSlow(t, b.URL(realtimetest.Ticket(t, slowPlayer, b.Clock.Now(), time.Hour)))
	fast := b.Connect(t, realtimetest.NewPlayer())
	for _, c := range []*realtimetest.Client{slow, fast} {
		c.Send(`{"id":1,"op":"subscribe","topics":["market:m1"]}`)
	}
	for range 2 {
		fast.Next(5 * time.Second)
	}
	// The handshake is answered before the hub has the connection, and the
	// slow client reads no ack: its subscription is waited for in the hub.
	standtest.Eventually(t, 10*time.Second, "the slow client to be subscribed in the hub", func() bool {
		return b.Hub.TopicsOf(slowPlayer) == 1
	})
	server := b.Hub.ClientOf(slowPlayer)

	// The fast client reads all the time and counts its deltas; the slow one
	// does not read at all. Updates of new selections, which no later one
	// replaces, go out in batches until the slow client is told to close:
	// how many it takes depends on the sockets' buffers.
	deltas := countDeltas(fast)
	const batch = 32
	sent := 0
	started := time.Now()
	for server.Ended() == nil {
		if sent >= 200_000 {
			t.Fatalf("the slow client is not closed after %d deltas", sent)
		}
		applyBatch(t, b.Hub, sent, batch)
		sent += batch
		deltas.waitFor(t, sent)
		if n := server.Pending(); n > b.Config.QueueFrames {
			t.Fatalf("the queue of the slow client holds %d messages, above its limit of %d", n, b.Config.QueueFrames)
		}
	}
	t.Logf("the slow client was told to close after %d deltas, %s", sent, time.Since(started).Round(time.Millisecond))
	if code := slow.ClosedWith(30 * time.Second); code != websocket.StatusTryAgainLater {
		t.Errorf("the slow client was closed with %d, want 1013", code)
	}
	if got := deltas.received.Load(); got != int64(sent) {
		t.Errorf("the fast client got %d of the %d deltas", got, sent)
	}
}

// deltaCounter reads a client all the time and counts its deltas.
type deltaCounter struct {
	received atomic.Int64
	more     chan struct{}
	stopped  chan error
}

func countDeltas(c *realtimetest.Client) *deltaCounter {
	d := &deltaCounter{more: make(chan struct{}, 1), stopped: make(chan error, 1)}
	go func() {
		for {
			m, err := c.Read(time.Minute)
			if err != nil {
				d.stopped <- err
				return
			}
			if m.Type == "delta" {
				d.received.Add(1)
				select {
				case d.more <- struct{}{}:
				default:
				}
			}
		}
	}()
	return d
}

// waitFor waits until the client has read want deltas.
func (d *deltaCounter) waitFor(t *testing.T, want int) {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for d.received.Load() < int64(want) {
		select {
		case <-d.more:
		case err := <-d.stopped:
			t.Fatalf("the fast client stopped after %d of the %d deltas: %v", d.received.Load(), want, err)
		case <-deadline.C:
			t.Fatalf("the fast client got %d of the %d deltas within 10s", d.received.Load(), want)
		}
	}
}

// applyBatch applies the states of n new selections from s<from> on. A
// goroutine applies them, so a hub that waits fails the test instead of
// hanging it.
func applyBatch(t *testing.T, h *hub.Hub, from, n int) {
	t.Helper()
	applied := make(chan error, 1)
	go func() {
		for i := from; i < from+n; i++ {
			state := realtimetest.State(fmt.Sprintf("s%d", i), "e1", "m1", "1.85", linev1.MarketStatus_MARKET_STATUS_OPEN, 1)
			if err := h.ApplyState(state, line.Position{Offset: int64(i), Written: time.Now(), End: int64(i) + 1}); err != nil {
				applied <- err
				return
			}
		}
		applied <- nil
	}()
	select {
	case err := <-applied:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("a batch of %d deltas is not applied within 10s: the hub waits for a client", n)
	}
}

// Guests hold their share of the connections at the most, and the handshake
// of one more guest gets 503 before the upgrade; the players keep the rest,
// and a player still comes in. A guest that leaves frees a slot of the
// guests. Each kind has its own series of realtime_connections.
func TestReserve_guestShare(t *testing.T) {
	b := realtimetest.NewBench(t, func(c *realtimetest.BenchConfig) { c.Connections, c.Guests = 4, 2 })
	owner := realtimetest.NewPlayer()
	guestTicket := func() string { return realtimetest.Ticket(t, realtimetest.GuestOf(owner), b.Clock.Now(), time.Minute) }

	guests := []*realtimetest.Client{realtimetest.Dial(t, b.URL(guestTicket()), nil), realtimetest.Dial(t, b.URL(guestTicket()), nil)}
	for _, g := range guests {
		g.Send(`{"id":1,"op":"ping"}`)
		if m := g.Next(5 * time.Second); m.Type != "pong" {
			t.Fatalf("a guest answers %+v, want pong", m)
		}
	}
	if got := realtimetest.Refusal(t, b.URL(guestTicket()), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a third guest of two: status %d, want 503", got)
	}
	players := []*realtimetest.Client{b.Connect(t, owner), b.Connect(t, realtimetest.NewPlayer())}
	for _, p := range players {
		p.Send(`{"id":1,"op":"ping"}`)
		if m := p.Next(5 * time.Second); m.Type != "pong" {
			t.Fatalf("a player beside the guests answers %+v, want pong: the guests took its place", m)
		}
	}
	if b.Hub.ConnectionsOf(true) != 2 || b.Hub.ConnectionsOf(false) != 2 {
		t.Errorf("connections of guests %d and of players %d, want 2 and 2", b.Hub.ConnectionsOf(true), b.Hub.ConnectionsOf(false))
	}
	if got := realtimetest.Refusal(t, b.URL(realtimetest.Ticket(t, realtimetest.NewPlayer(), b.Clock.Now(), time.Minute)), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a player beyond the four connections: status %d, want 503", got)
	}

	_ = guests[0].Conn.Close(websocket.StatusNormalClosure, "")
	waitForSlots(t, b.Hub, "the slot of a guest that left is free again", 3, 1)
	again := realtimetest.Dial(t, b.URL(guestTicket()), nil)
	again.Send(`{"id":1,"op":"ping"}`)
	if m := again.Next(5 * time.Second); m.Type != "pong" {
		t.Errorf("a guest in the freed slot answers %+v, want pong", m)
	}

	// A player that leaves frees a slot of the players and none of the
	// guests: the two guests still hold their share, and a player comes in.
	_ = players[0].Conn.Close(websocket.StatusNormalClosure, "")
	waitForSlots(t, b.Hub, "the slot of a player that left is free again", 3, 2)
	if got := realtimetest.Refusal(t, b.URL(guestTicket()), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a third guest of two after a player left: status %d, want 503", got)
	}
	late := b.Connect(t, realtimetest.NewPlayer())
	late.Send(`{"id":1,"op":"ping"}`)
	if m := late.Next(5 * time.Second); m.Type != "pong" {
		t.Errorf("a player in the freed slot answers %+v, want pong", m)
	}
}

// waitForSlots waits until the hub holds all slots, guests of them the
// guests'.
func waitForSlots(t *testing.T, h *hub.Hub, what string, all, guests int) {
	t.Helper()
	standtest.Eventually(t, 10*time.Second, what, func() bool {
		heldAll, heldGuests := h.SlotsHeld()
		return heldAll == all && heldGuests == guests
	})
}

// A guest is never among the hub's players, so no personal event reaches it
// by any key: neither by the key of a player of its brand, nor by a key with
// no player, which the reader never delivers: it skips an event that names
// no player. The player of the brand gets its own event.
func TestDeliver_neverToGuest(t *testing.T) {
	b := realtimetest.NewBench(t, nil)
	owner := realtimetest.NewPlayer()
	guest := realtimetest.Dial(t, b.URL(realtimetest.Ticket(t, realtimetest.GuestOf(owner), b.Clock.Now(), time.Minute)), nil)
	mine := b.Connect(t, owner)
	standtest.Eventually(t, 10*time.Second, "the guest and the player are in the hub", func() bool {
		return b.Hub.ConnectionsOf(true) == 1 && b.Hub.ConnectionsOf(false) == 1
	})

	for _, to := range []personal.Player{{Brand: owner.Brand}, {ID: owner.ID, Brand: owner.Brand}, {}} {
		b.Hub.Deliver(to, personal.Bet{Kind: "bet", BetID: "bet-of-" + to.ID, Status: "accepted"})
	}
	if m := mine.Next(5 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), `"bet_id":"bet-of-`+owner.ID+`"`) {
		t.Fatalf("the player got %+v, want its own event", m)
	}
	// The pong goes through the same queue as an event: whatever was
	// delivered to the guest before its ping comes first.
	guest.Send(`{"id":7,"op":"ping"}`)
	if m := guest.Next(5 * time.Second); m.Type != "pong" {
		t.Errorf("the guest got %+v before its pong: a personal event reached it", m)
	}
}

// Guests and players that come and go by the hundred leave nothing behind:
// handshakes of guests that fail after their slot was taken give it back,
// every slot is free again, no client, player or topic stays in the hub, the
// guests' share is whole again, and no goroutine outlives its connection.
func TestUnregister_leavesNothing(t *testing.T) {
	const guests, players = 100, 20
	b := realtimetest.NewBench(t, func(c *realtimetest.BenchConfig) { c.Connections, c.Guests = guests+players, guests })
	baseline := goleak.IgnoreCurrent()
	owner := realtimetest.NewPlayer()
	guestTicket := func() string { return realtimetest.Ticket(t, realtimetest.GuestOf(owner), b.Clock.Now(), time.Minute) }

	for round := range 2 {
		clients := openShare(t, b, owner, guests, players)
		if got := realtimetest.Refusal(t, b.URL(guestTicket()), nil); got != http.StatusServiceUnavailable {
			t.Fatalf("round %d: a guest beyond the share: status %d, want 503", round, got)
		}
		for i, c := range clients {
			if i%2 == 0 {
				_ = c.Conn.Close(websocket.StatusNormalClosure, "")
			} else {
				_ = c.Conn.CloseNow()
			}
		}
		standtest.Eventually(t, 20*time.Second, "every connection has left the hub", func() bool { return emptied(b.Hub) })
		for range guests / 10 {
			if got := notUpgraded(t, b.URL(guestTicket())); got != http.StatusUpgradeRequired {
				t.Fatalf("round %d: a guest that asks for no upgrade: status %d, want 426", round, got)
			}
		}
		if all, held := b.Hub.SlotsHeld(); all != 0 || held != 0 {
			t.Fatalf("round %d: the failed upgrades hold %d slots, %d of guests; want none", round, all, held)
		}
	}
	http.DefaultClient.CloseIdleConnections()
	goleak.VerifyNone(t, baseline)
}

// openShare opens the guests' share of the owner's brand and the players,
// each subscribed to the line and to one of ten events, and returns them.
func openShare(t *testing.T, b *realtimetest.Bench, owner personal.Player, guests, players int) []*realtimetest.Client {
	t.Helper()
	var clients []*realtimetest.Client
	for i := range guests + players {
		signed := realtimetest.Ticket(t, realtimetest.GuestOf(owner), b.Clock.Now(), time.Minute)
		if i >= guests {
			signed = realtimetest.Ticket(t, realtimetest.NewPlayer(), b.Clock.Now(), time.Minute)
		}
		c := realtimetest.Dial(t, b.URL(signed), nil)
		c.Send(`{"id":1,"op":"subscribe","topics":["live","event:e` + strconv.Itoa(i%10) + `"]}`)
		clients = append(clients, c)
	}
	for _, c := range clients {
		if m := c.Next(5 * time.Second); m.Type != "ack" {
			t.Fatalf("a client got %+v, want the ack of its subscription", m)
		}
	}
	return clients
}

// emptied tells whether the hub holds no slot, client, player, topic or open
// connection.
func emptied(h *hub.Hub) bool {
	all, guests := h.SlotsHeld()
	clients, players, topics := h.Held()
	return all == 0 && guests == 0 && clients == 0 && players == 0 && topics == 0 &&
		h.ConnectionsOf(true) == 0 && h.ConnectionsOf(false) == 0
}

// notUpgraded sends a plain GET with the ticket in url: it takes a slot of
// the guests, then fails the upgrade with 426, which it returns.
func notUpgraded(t *testing.T, url string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http"+strings.TrimPrefix(url, "ws"), nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	return response.StatusCode
}
