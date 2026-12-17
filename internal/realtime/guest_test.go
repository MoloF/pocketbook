package realtime

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"go.uber.org/goleak"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// guestOf is the guest of the brand of p: the ticket BFF gives a page of
// the brand nobody signed in on.
func guestOf(p player) player {
	return player{brand: p.brand}
}

// slotsHeld are the slots the hub holds, of every connection and of the
// guests: a slot is given back after the client has left the hub, so a test
// that dials into a freed slot waits for these, not for the clients.
func slotsHeld(h *hub) (all, guests int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.slots, h.guestSlots
}

// DEC-100172: guests hold REALTIME_MAX_GUEST_CONNECTIONS of the connections
// at the most, and the handshake of one more guest gets 503 before the
// upgrade; the players keep the rest, and a player still comes in. A guest
// that leaves frees a slot of the guests. Each kind has its own series of
// realtime_connections.
func TestGuestsHoldTheirShareOfTheConnections(t *testing.T) {
	b := newBench(t, func(c *Config) { c.MaxConnections, c.MaxGuestConnections = 4, 2 })
	owner := newPlayer()
	guestTicket := func() string { return ticketOf(t, guestOf(owner), b.clock.now(), time.Minute) }

	guests := []*testClient{dial(t, b.url(guestTicket()), nil), dial(t, b.url(guestTicket()), nil)}
	for _, g := range guests {
		g.send(`{"id":1,"op":"ping"}`)
		if m := g.next(5 * time.Second); m.Type != "pong" {
			t.Fatalf("a guest answers %+v, want pong", m)
		}
	}
	if got := refusal(t, b.url(guestTicket()), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a third guest of two: status %d, want 503", got)
	}
	players := []*testClient{b.connect(t, owner), b.connect(t, newPlayer())}
	for _, p := range players {
		p.send(`{"id":1,"op":"ping"}`)
		if m := p.next(5 * time.Second); m.Type != "pong" {
			t.Fatalf("a player beside the guests answers %+v, want pong: the guests took its place", m)
		}
	}
	if b.hub.connectionsOf(true) != 2 || b.hub.connectionsOf(false) != 2 {
		t.Errorf("connections of guests %d and of players %d, want 2 and 2", b.hub.connectionsOf(true), b.hub.connectionsOf(false))
	}
	if got := refusal(t, b.url(ticketOf(t, newPlayer(), b.clock.now(), time.Minute)), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a player beyond the four connections: status %d, want 503", got)
	}

	_ = guests[0].conn.Close(websocket.StatusNormalClosure, "")
	standtest.Eventually(t, 10*time.Second, "the slot of a guest that left is free again", func() bool {
		all, guests := slotsHeld(b.hub)
		return all == 3 && guests == 1
	})
	again := dial(t, b.url(guestTicket()), nil)
	again.send(`{"id":1,"op":"ping"}`)
	if m := again.next(5 * time.Second); m.Type != "pong" {
		t.Errorf("a guest in the freed slot answers %+v, want pong", m)
	}

	// A player that leaves frees a slot of the players and none of the
	// guests: the two guests still hold their share, and a player comes in.
	_ = players[0].conn.Close(websocket.StatusNormalClosure, "")
	standtest.Eventually(t, 10*time.Second, "the slot of a player that left is free again", func() bool {
		all, guests := slotsHeld(b.hub)
		return all == 3 && guests == 2
	})
	if got := refusal(t, b.url(guestTicket()), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a third guest of two after a player left: status %d, want 503", got)
	}
	late := b.connect(t, newPlayer())
	late.send(`{"id":1,"op":"ping"}`)
	if m := late.next(5 * time.Second); m.Type != "pong" {
		t.Errorf("a player in the freed slot answers %+v, want pong", m)
	}
}

// AC-100005: a guest is never among the players of the hub, so no personal
// event reaches it by any key: neither by the key of a player of its brand,
// nor by a key with no player, which the reader never delivers (it skips an
// event that names no player). The player of the brand gets its own event.
func TestNoKeyOfAPersonalEventReachesAGuest(t *testing.T) {
	b := newBench(t, nil)
	owner := newPlayer()
	guest := dial(t, b.url(ticketOf(t, guestOf(owner), b.clock.now(), time.Minute)), nil)
	mine := b.connect(t, owner)
	standtest.Eventually(t, 10*time.Second, "the guest and the player are in the hub", func() bool {
		return b.hub.connectionsOf(true) == 1 && b.hub.connectionsOf(false) == 1
	})

	for _, to := range []playerKey{{brand: owner.brand}, {player: owner.id, brand: owner.brand}, {}} {
		b.hub.deliver(to, eventFrame(betEvent{Kind: "bet", BetID: "bet-of-" + to.player, Status: "accepted"}))
	}
	if m := mine.next(5 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), `"bet_id":"bet-of-`+owner.id+`"`) {
		t.Fatalf("the player got %+v, want its own event", m)
	}
	// The pong goes through the same queue as an event: whatever was
	// delivered to the guest before its ping comes first.
	guest.send(`{"id":7,"op":"ping"}`)
	if m := guest.next(5 * time.Second); m.Type != "pong" {
		t.Errorf("the guest got %+v before its pong: a personal event reached it", m)
	}
}

// ADR-001: guests and players that come and go by the hundred leave nothing
// behind: handshakes of guests that fail after their slot was taken give
// it back, every slot is free again, no client, player or topic stays in
// the hub, the share of the guests is whole again, and no goroutine
// outlives its connection.
func TestManyGuestsLeaveNothingBehind(t *testing.T) {
	const guests, players = 100, 20
	b := newBench(t, func(c *Config) { c.MaxConnections, c.MaxGuestConnections = guests+players, guests })
	baseline := goleak.IgnoreCurrent()
	owner := newPlayer()
	guestTicket := func() string { return ticketOf(t, guestOf(owner), b.clock.now(), time.Minute) }
	// openAll opens the share of the guests and the players, each
	// subscribed to the line and to one of ten events, and returns them.
	openAll := func() []*testClient {
		var clients []*testClient
		for i := range guests + players {
			signed := guestTicket()
			if i >= guests {
				signed = ticketOf(t, newPlayer(), b.clock.now(), time.Minute)
			}
			c := dial(t, b.url(signed), nil)
			c.send(`{"id":1,"op":"subscribe","topics":["live","event:e` + strconv.Itoa(i%10) + `"]}`)
			clients = append(clients, c)
		}
		for _, c := range clients {
			if m := c.next(5 * time.Second); m.Type != "ack" {
				t.Fatalf("a client got %+v, want the ack of its subscription", m)
			}
		}
		return clients
	}
	empty := func() bool {
		all, held := slotsHeld(b.hub)
		b.hub.mu.Lock()
		defer b.hub.mu.Unlock()
		return all == 0 && held == 0 && len(b.hub.clients) == 0 && len(b.hub.players) == 0 && len(b.hub.topics) == 0 &&
			b.hub.connectionsOf(true) == 0 && b.hub.connectionsOf(false) == 0
	}
	// A plain GET with the ticket of a guest takes a slot of the guests,
	// then fails the upgrade with 426.
	notUpgraded := func() int {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http"+strings.TrimPrefix(b.url(guestTicket()), "ws"), nil)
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

	for round := range 2 {
		clients := openAll()
		if got := refusal(t, b.url(guestTicket()), nil); got != http.StatusServiceUnavailable {
			t.Fatalf("round %d: a guest beyond the share: status %d, want 503", round, got)
		}
		for i, c := range clients {
			if i%2 == 0 {
				_ = c.conn.Close(websocket.StatusNormalClosure, "")
			} else {
				_ = c.conn.CloseNow()
			}
		}
		standtest.Eventually(t, 20*time.Second, "every connection has left the hub", empty)
		for range guests / 10 {
			if got := notUpgraded(); got != http.StatusUpgradeRequired {
				t.Fatalf("round %d: a guest that asks for no upgrade: status %d, want 426", round, got)
			}
		}
		if all, held := slotsHeld(b.hub); all != 0 || held != 0 {
			t.Fatalf("round %d: the failed upgrades hold %d slots, %d of guests; want none", round, all, held)
		}
	}
	http.DefaultClient.CloseIdleConnections()
	goleak.VerifyNone(t, baseline)
}

// AC-100005: a guest gets the line and never a personal event, not even
// those of a player of its own brand who bets while the guest is connected.
// The events go through Kafka as wallet-service writes them, and the player
// gets them all: when its last one has come, so has everything the guest
// could have been sent. Kafka keeps no order across topics, so the player
// waits for each event, in whatever order they come.
func TestAGuestGetsNoPersonalEvent(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	kafka.lineState(cfg.topics.line, "s1", event, market, "1.85", 1)

	s := startService(t, cfg)
	s.waitReady(t)
	owner := newPlayer()
	guest := dial(t, s.url(ticketOf(t, guestOf(owner), time.Now(), time.Hour)), nil)
	mine := dial(t, s.url(ticketOf(t, owner, time.Now(), time.Hour)), nil)

	standtest.Eventually(t, 10*time.Second, "a guest and a player are counted apart", func() bool {
		metrics := s.metrics(t)
		return strings.Contains(metrics, `realtime_connections{kind="guest"} 1`) && strings.Contains(metrics, `realtime_connections{kind="player"} 1`)
	})

	guest.send(`{"id":1,"op":"subscribe","topics":["event:` + event + `"]}`)
	if m := guest.next(10 * time.Second); m.Type != "ack" {
		t.Fatalf("the guest got %+v, want ack", m)
	}
	if m := guest.next(10 * time.Second); m.Type != "snapshot" || !strings.Contains(string(m.Data), `"odds":"1.85"`) {
		t.Fatalf("the guest got %+v, want the snapshot of the line", m)
	}

	betID := uuid.Must(uuid.NewV7()).String()
	kafka.publish(cfg.topics.bets, owner.id, betAcceptedType, &betv1.BetAccepted{Envelope: envelope(owner.brand), BetId: betID, PlayerId: owner.id})
	kafka.publish(cfg.topics.wallet, owner.id, balanceChangedType, &walletv1.BalanceChanged{Envelope: envelope(owner.brand), PlayerId: owner.id, Currency: "USD", Available: "90", Held: "10"})
	want := map[string]bool{
		`{"kind":"bet","bet_id":"` + betID + `","status":"accepted"}`:                  false,
		`{"kind":"balance","currency":"USD","available":"90","held":"10","version":1}`: false,
	}
	for got := 0; got < len(want); {
		m := mine.next(30 * time.Second)
		if seen, expected := want[string(m.Data)]; m.Type == "event" && expected && !seen {
			want[string(m.Data)] = true
			got++
		}
	}
	// The line still reaches the guest after the events: the delta comes
	// after anything queued for it before.
	kafka.lineState(cfg.topics.line, "s1", event, market, "1.95", 2)
	for {
		m := guest.next(10 * time.Second)
		if m.Type == "event" {
			t.Fatalf("the guest got the personal event %s of a player of its brand", m.Data)
		}
		if m.Type == "delta" && strings.Contains(string(m.Data), `"odds":"1.95"`) {
			break
		}
	}
	guest.send(`{"id":2,"op":"ping"}`)
	if m := guest.next(10 * time.Second); m.Type != "pong" {
		t.Errorf("the guest got %+v before its pong, want nothing", m)
	}
}
