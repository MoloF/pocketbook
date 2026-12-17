package realtime

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/pkg/standtest"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// The handshake: a ticket of another key, of another version, expired or of
// a session that is over gets 401; an Origin not allowed 403; a handshake
// beyond the connections of the instance 503. Without Origin, or with an
// allowed one, the connection is taken.
func TestTheHandshakeRefusesWhatItMust(t *testing.T) {
	b := newBench(t, func(c *Config) { c.MaxConnections, c.MaxGuestConnections = 2, 1 })
	p := newPlayer()
	now := b.clock.now()
	valid := ticketOf(t, p, now, time.Minute)
	foreign, err := ticket.NewSigner([]byte("another-key-of-thirty-two-bytes!"))
	if err != nil {
		t.Fatal(err)
	}
	foreignSigned, err := foreign.Sign(p.id, p.brand, now.Add(time.Minute), now)
	if err != nil {
		t.Fatal(err)
	}
	origin := func(value string) http.Header { return http.Header{"Origin": []string{value}} }

	// An instance whose line is not read back yet, and one whose line is
	// read back and whose personal events do not know their start yet: it
	// takes no client either way.
	unread := newBenchOf(t, nil, false, true)
	unstarted := newBenchOf(t, nil, true, false)
	tests := []struct {
		name   string
		ticket string
		header http.Header
		// on is the bench of the case, b when nil.
		on   *bench
		want int
	}{
		{name: "no ticket", ticket: "", want: http.StatusUnauthorized},
		{name: "a ticket of another key", ticket: foreignSigned, want: http.StatusUnauthorized},
		{name: "a ticket of another version", ticket: "v2" + strings.TrimPrefix(valid, "v1"), want: http.StatusUnauthorized},
		{name: "an expired ticket", ticket: ticketOf(t, p, now.Add(-ticket.Lifetime), time.Hour), want: http.StatusUnauthorized},
		{name: "a ticket of a session that is over", ticket: ticketOf(t, p, now, -time.Second), want: http.StatusUnauthorized},
		{name: "an origin not allowed", ticket: valid, header: origin("https://evil.test"), want: http.StatusForbidden},
		{name: "an allowed origin with another port", ticket: valid, header: origin(testOrigin + ":8443"), want: http.StatusForbidden},
		// The library lets in a page of the host the service itself is
		// served from; the list of origins does not.
		{name: "the origin of the service itself, not in the list", ticket: valid, header: origin(b.server.URL), want: http.StatusForbidden},
		{name: "a valid ticket before the line is read back", ticket: ticketOf(t, p, unread.clock.now(), time.Minute), on: unread, want: http.StatusServiceUnavailable},
		{name: "a valid ticket before the personal events know where they start", ticket: ticketOf(t, p, unstarted.clock.now(), time.Minute), on: unstarted, want: http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			on := b
			if tt.on != nil {
				on = tt.on
			}
			if got := refusal(t, on.url(tt.ticket), tt.header); got != tt.want {
				t.Errorf("status %d, want %d", got, tt.want)
			}
		})
	}

	// Taken: one without Origin, one from the allowed origin; then the
	// instance is full.
	first := dial(t, b.url(valid), nil)
	second := dial(t, b.url(valid), origin(testOrigin))
	for _, c := range []*testClient{first, second} {
		c.send(`{"op":"ping"}`)
		if m := c.next(5 * time.Second); m.Type != "pong" {
			t.Fatalf("a taken connection answers %+v, want pong", m)
		}
	}
	if got := refusal(t, b.url(valid), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a third connection of two: status %d, want 503", got)
	}
	_ = first.conn.Close(websocket.StatusNormalClosure, "")
	standtest.Eventually(t, 10*time.Second, "the slot of a closed connection is free again", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, response, err := websocket.Dial(ctx, b.url(valid), nil)
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		if err != nil {
			return false
		}
		_ = conn.CloseNow()
		return true
	})
	for _, status := range []string{"401", "403", "503"} {
		if counterValue(t, b.endpoint.refused, map[string]string{"status": status}) == 0 {
			t.Errorf("realtime_handshakes_refused_total{status=%q} is 0", status)
		}
	}
}

// The session ends with 1000 when the token the ticket was issued for
// expires, by the clock of the service: here a second after the start.
func TestTheSessionEndsWith1000(t *testing.T) {
	b := newBench(t, nil)
	c := dial(t, b.url(ticketOf(t, newPlayer(), b.clock.now(), time.Second)), nil)
	c.send(`{"id":1,"op":"ping"}`)
	if m := c.next(5 * time.Second); m.Type != "pong" {
		t.Fatalf("the connection answers %+v, want pong", m)
	}
	if code := c.closedWith(10 * time.Second); code != websocket.StatusNormalClosure {
		t.Errorf("the session ended with %d, want 1000", code)
	}
}

// What is not one of the three commands closes the connection with 1008: an
// unknown command (RM-0008 AC-02), a binary frame, a message above 4 KB, one
// that is no JSON, and a command above the limit of the commands.
func TestWhatIsNoCommandClosesWith1008(t *testing.T) {
	ping := `{"id":1,"op":"ping"}`
	tests := []struct {
		name string
		send func(b *bench, c *testClient)
	}{
		{name: "an unknown command", send: func(_ *bench, c *testClient) { c.send(`{"id":1,"op":"bet","topics":[]}`) }},
		{name: "an unknown field", send: func(_ *bench, c *testClient) { c.send(`{"id":1,"op":"ping","stake":"10"}`) }},
		{name: "subscribe without id", send: func(_ *bench, c *testClient) { c.send(`{"op":"subscribe","topics":["live"]}`) }},
		{name: "no JSON", send: func(_ *bench, c *testClient) { c.send(`subscribe live`) }},
		{name: "two JSON values", send: func(_ *bench, c *testClient) { c.send(ping + ping) }},
		{name: "a binary frame", send: func(_ *bench, c *testClient) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := c.conn.Write(ctx, websocket.MessageBinary, []byte(ping)); err != nil {
				c.t.Fatal(err)
			}
		}},
		{name: "a message of 4097 bytes", send: func(_ *bench, c *testClient) { c.send(ping + strings.Repeat(" ", 4097-len(ping))) }},
		// Far above the limit too: 1008, not the 1009 of the library.
		{name: "a message of 16 KB", send: func(_ *bench, c *testClient) { c.send(ping + strings.Repeat(" ", 16<<10-len(ping))) }},
		// The clock of the service stands still: no token comes back by
		// itself.
		{name: "the 21st command of a burst of 20", send: func(_ *bench, c *testClient) {
			pings(c, 20)
			c.send(ping)
		}},
		{name: "the 11th command of the second after the burst", send: func(b *bench, c *testClient) {
			pings(c, 20)
			b.clock.add(time.Second)
			pings(c, 10)
			c.send(ping)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newBench(t, nil)
			c := b.connect(t, newPlayer())
			tt.send(b, c)
			if code := c.closedWith(10 * time.Second); code != websocket.StatusPolicyViolation {
				t.Fatalf("closed with %d, want 1008", code)
			}
			standtest.Eventually(t, 10*time.Second, "realtime_closes_total{code=\"1008\"} counts the close", func() bool {
				return counterValue(t, b.endpoint.closes, map[string]string{"code": "1008"}) == 1
			})
		})
	}
}

// The limits that keep the connection open: a message of exactly 4 KB is
// taken; a topic that is none is refused with BAD_TOPIC and the 201st topic
// with TOO_MANY_TOPICS, and neither changes the subscription.
func TestTheLimitsThatKeepTheConnection(t *testing.T) {
	b := newBench(t, nil)
	p := newPlayer()
	c := b.connect(t, p)

	ping := `{"id":1,"op":"ping"}`
	c.send(ping + strings.Repeat(" ", 4096-len(ping)))
	if m := c.next(5 * time.Second); m.Type != "pong" {
		t.Fatalf("a message of 4096 bytes: %+v, want pong", m)
	}

	c.send(`{"id":2,"op":"subscribe","topics":["live","event:"]}`)
	if m := c.next(5 * time.Second); m.Type != "error" || m.Code != codeBadTopic || *m.ID != 2 {
		t.Fatalf("a topic that is none: %+v, want error BAD_TOPIC of 2", m)
	}

	topics := make([]string, 0, 200)
	for i := range 200 {
		topics = append(topics, fmt.Sprintf(`"market:%d"`, i))
	}
	c.send(`{"id":3,"op":"subscribe","topics":[` + strings.Join(topics, ",") + `]}`)
	if m := c.next(5 * time.Second); m.Type != "ack" {
		t.Fatalf("200 topics: %+v, want ack", m)
	}
	for range 200 {
		c.next(5 * time.Second)
	}
	c.send(`{"id":4,"op":"subscribe","topics":["market:200"]}`)
	if m := c.next(5 * time.Second); m.Type != "error" || m.Code != codeTooManyTopics || *m.ID != 4 {
		t.Fatalf("the 201st topic: %+v, want error TOO_MANY_TOPICS of 4", m)
	}
	c.send(`{"id":5,"op":"ping"}`)
	if m := c.next(5 * time.Second); m.Type != "pong" || *m.ID != 5 {
		t.Fatalf("after the refusals: %+v, want pong 5: the connection stays", m)
	}
	if got := topicsOf(b.hub, p); got != 200 {
		t.Errorf("the connection has %d topics, want the 200 it had", got)
	}
}

// pings sends n pings and reads their n pongs.
func pings(c *testClient, n int) {
	c.t.Helper()
	for range n {
		c.send(`{"id":1,"op":"ping"}`)
	}
	for range n {
		if m := c.next(5 * time.Second); m.Type != "pong" {
			c.t.Fatalf("%+v, want pong", m)
		}
	}
}

// topicsOf is the number of topics of the one connection of the player.
func topicsOf(h *hub, p player) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.players[playerKey{player: p.id, brand: p.brand}] {
		return len(c.topics)
	}
	return -1
}

// clientOf is the one connection of the player in the hub, nil when it has
// none.
func clientOf(h *hub, p player) *client {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.players[playerKey{player: p.id, brand: p.brand}] {
		return c
	}
	return nil
}

// RM-0008 AC-03: a client that does not read is closed with 1013 once its
// queue is full, and the client next to it on the same topic gets every
// delta in time: the hub never waits for a client.
//
// The next batch of deltas goes out once the fast client has read the last
// one: on a loaded machine a client that reads all the time can still fall
// a whole queue behind a hub that sends without a pause, and the service
// then rightly closes it with 1013 too (C-0015). Nor is the fast client
// closed before it has read every delta: its close handshake would drop the
// ones still on their way. The writer of the slow client waits on its full
// socket for a minute, so a hub that waited for that client would hold a
// batch far beyond its deadline.
func TestASlowClientIsClosedAndHoldsNobodyUp(t *testing.T) {
	b := newBench(t, func(c *Config) { c.WriteTimeout = time.Minute })
	slowPlayer := newPlayer()
	slow := dialSlow(t, b.url(ticketOf(t, slowPlayer, b.clock.now(), time.Hour)))
	fast := b.connect(t, newPlayer())
	for _, c := range []*testClient{slow, fast} {
		c.send(`{"id":1,"op":"subscribe","topics":["market:m1"]}`)
	}
	for range 2 {
		fast.next(5 * time.Second)
	}
	// The handshake is answered before the hub has the connection, and the
	// slow client reads no ack: its subscription is waited for in the hub.
	standtest.Eventually(t, 10*time.Second, "the slow client to be subscribed in the hub", func() bool {
		return topicsOf(b.hub, slowPlayer) == 1
	})
	server := clientOf(b.hub, slowPlayer)

	// The fast client reads all the time and counts its deltas; the slow
	// one does not read at all.
	var received atomic.Int64
	more := make(chan struct{}, 1)
	stopped := make(chan error, 1)
	go func() {
		for {
			m, err := fast.read(time.Minute)
			if err != nil {
				stopped <- err
				return
			}
			if m.Type == "delta" {
				received.Add(1)
				select {
				case more <- struct{}{}:
				default:
				}
			}
		}
	}()
	// fastHas waits until the fast client has read want deltas.
	fastHas := func(want int) {
		t.Helper()
		deadline := time.NewTimer(10 * time.Second)
		defer deadline.Stop()
		for received.Load() < int64(want) {
			select {
			case <-more:
			case err := <-stopped:
				t.Fatalf("the fast client stopped after %d of the %d deltas: %v", received.Load(), want, err)
			case <-deadline.C:
				t.Fatalf("the fast client got %d of the %d deltas within 10s", received.Load(), want)
			}
		}
	}

	// Updates of new selections, which no later one replaces, go out in
	// batches until the slow client is told to close: how many it takes
	// depends on the buffers of the sockets. A goroutine applies each
	// batch, so that a hub that waits fails the test instead of hanging it.
	const batch = 32
	sent := 0
	started := time.Now()
	for server.endingOf() == nil {
		if sent >= 200_000 {
			t.Fatalf("the slow client is not closed after %d deltas", sent)
		}
		applied := make(chan error, 1)
		go func(from int) {
			for i := from; i < from+batch; i++ {
				if err := b.hub.applyState(state(fmt.Sprintf("s%d", i), "e1", "m1", "1.85", statusOpen, 1), at(int64(i))); err != nil {
					applied <- err
					return
				}
			}
			applied <- nil
		}(sent)
		sent += batch
		select {
		case err := <-applied:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("a batch of %d deltas is not applied within 10s: the hub waits for a client", batch)
		}
		fastHas(sent)
		if n := server.pending(); n > b.cfg.QueueFrames {
			t.Fatalf("the queue of the slow client holds %d messages, above its limit of %d", n, b.cfg.QueueFrames)
		}
	}
	t.Logf("the slow client was told to close after %d deltas, %s", sent, time.Since(started).Round(time.Millisecond))
	if code := slow.closedWith(30 * time.Second); code != websocket.StatusTryAgainLater {
		t.Errorf("the slow client was closed with %d, want 1013", code)
	}
	if got := received.Load(); got != int64(sent) {
		t.Errorf("the fast client got %d of the %d deltas", got, sent)
	}
}

// dialSlow dials with a small receive buffer, so that the socket of a client
// that does not read fills soon.
func dialSlow(t *testing.T, url string) *testClient {
	t.Helper()
	dialer := &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var setErr error
		err := raw.Control(func(fd uintptr) {
			setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
		})
		if err != nil {
			return err
		}
		return setErr
	}}
	client := &http.Client{Transport: &http.Transport{DialContext: dialer.DialContext}}
	t.Cleanup(client.CloseIdleConnections)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPClient: client})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	conn.SetReadLimit(1 << 20)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return &testClient{t: t, conn: conn}
}
