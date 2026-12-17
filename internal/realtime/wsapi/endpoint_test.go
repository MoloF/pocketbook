package wsapi_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/internal/realtime/realtimetest"
	"github.com/MoloF/pocketbook/internal/realtime/wsapi"
	"github.com/MoloF/pocketbook/pkg/standtest"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// counted sums the series with the labels of the endpoint's counters.
func counted(t *testing.T, e *wsapi.Endpoint, labels map[string]string) float64 {
	t.Helper()
	var total float64
	for _, collector := range e.Collectors() {
		total += realtimetest.CounterValue(t, collector, labels)
	}
	return total
}

// The handshake: a ticket of another key, of another version, expired or of
// a session that is over gets 401; an Origin not allowed 403; a handshake
// beyond the instance's connections 503. Without Origin, or with an allowed
// one, the connection is taken. The refusals of an instance not ready yet
// are TestReady's in package realtime: they need its readiness.
func TestHandshake(t *testing.T) {
	b := realtimetest.NewBench(t, func(c *realtimetest.BenchConfig) { c.Connections, c.Guests = 2, 1 })
	p := realtimetest.NewPlayer()
	now := b.Clock.Now()
	valid := realtimetest.Ticket(t, p, now, time.Minute)
	foreign, err := ticket.NewSigner([]byte("another-key-of-thirty-two-bytes!"))
	if err != nil {
		t.Fatal(err)
	}
	foreignSigned, err := foreign.Sign(p.ID, p.Brand, now.Add(time.Minute), now)
	if err != nil {
		t.Fatal(err)
	}
	origin := func(value string) http.Header { return http.Header{"Origin": []string{value}} }

	tests := []struct {
		name   string
		ticket string
		header http.Header
		want   int
	}{
		{name: "no ticket", ticket: "", want: http.StatusUnauthorized},
		{name: "a ticket of another key", ticket: foreignSigned, want: http.StatusUnauthorized},
		{name: "a ticket of another version", ticket: "v2" + strings.TrimPrefix(valid, "v1"), want: http.StatusUnauthorized},
		{name: "an expired ticket", ticket: realtimetest.Ticket(t, p, now.Add(-ticket.Lifetime), time.Hour), want: http.StatusUnauthorized},
		{name: "a ticket of a session that is over", ticket: realtimetest.Ticket(t, p, now, -time.Second), want: http.StatusUnauthorized},
		{name: "an origin not allowed", ticket: valid, header: origin("https://evil.test"), want: http.StatusForbidden},
		{name: "an allowed origin with another port", ticket: valid, header: origin(realtimetest.Origin + ":8443"), want: http.StatusForbidden},
		// The library lets in a page of the host the service itself is
		// served from; the list of origins does not.
		{name: "the origin of the service itself, not in the list", ticket: valid, header: origin(b.Server.URL), want: http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := realtimetest.Refusal(t, b.URL(tt.ticket), tt.header); got != tt.want {
				t.Errorf("status %d, want %d", got, tt.want)
			}
		})
	}

	// Taken: one without Origin, one from the allowed origin; then the
	// instance is full.
	first := realtimetest.Dial(t, b.URL(valid), nil)
	second := realtimetest.Dial(t, b.URL(valid), origin(realtimetest.Origin))
	for _, c := range []*realtimetest.Client{first, second} {
		c.Send(`{"op":"ping"}`)
		if m := c.Next(5 * time.Second); m.Type != "pong" {
			t.Fatalf("a taken connection answers %+v, want pong", m)
		}
	}
	if got := realtimetest.Refusal(t, b.URL(valid), nil); got != http.StatusServiceUnavailable {
		t.Errorf("a third connection of two: status %d, want 503", got)
	}
	_ = first.Conn.Close(websocket.StatusNormalClosure, "")
	standtest.Eventually(t, 10*time.Second, "the slot of a closed connection is free again", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, response, err := websocket.Dial(ctx, b.URL(valid), nil)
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
		if counted(t, b.Endpoint, map[string]string{"status": status}) == 0 {
			t.Errorf("realtime_handshakes_refused_total{status=%q} is 0", status)
		}
	}
}

// The session ends with 1000 when the token the ticket was issued for
// expires, by the service's clock: here a second after the start.
func TestWrite_sessionOver(t *testing.T) {
	b := realtimetest.NewBench(t, nil)
	c := realtimetest.Dial(t, b.URL(realtimetest.Ticket(t, realtimetest.NewPlayer(), b.Clock.Now(), time.Second)), nil)
	c.Send(`{"id":1,"op":"ping"}`)
	if m := c.Next(5 * time.Second); m.Type != "pong" {
		t.Fatalf("the connection answers %+v, want pong", m)
	}
	if code := c.ClosedWith(10 * time.Second); code != websocket.StatusNormalClosure {
		t.Errorf("the session ended with %d, want 1000", code)
	}
}

// sends is what a test does on a connection it opened on a bench.
type sends func(t *testing.T, b *realtimetest.Bench, c *realtimetest.Client)

// text sends one text message.
func text(message string) sends {
	return func(_ *testing.T, _ *realtimetest.Bench, c *realtimetest.Client) { c.Send(message) }
}

// What is none of the three commands closes the connection with 1008: an
// unknown command, a binary frame, a message above 4 KB, one that is no
// JSON, and a command above the command limit.
func TestRead_closes1008(t *testing.T) {
	ping := `{"id":1,"op":"ping"}`
	tests := []struct {
		name string
		send sends
	}{
		{name: "an unknown command", send: text(`{"id":1,"op":"bet","topics":[]}`)},
		{name: "an unknown field", send: text(`{"id":1,"op":"ping","stake":"10"}`)},
		{name: "subscribe without id", send: text(`{"op":"subscribe","topics":["live"]}`)},
		{name: "no JSON", send: text(`subscribe live`)},
		{name: "two JSON values", send: text(ping + ping)},
		{name: "a binary frame", send: func(t *testing.T, _ *realtimetest.Bench, c *realtimetest.Client) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := c.Conn.Write(ctx, websocket.MessageBinary, []byte(ping)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "a message of 4097 bytes", send: text(ping + strings.Repeat(" ", 4097-len(ping)))},
		// Far above the limit too: 1008, not the library's 1009.
		{name: "a message of 16 KB", send: text(ping + strings.Repeat(" ", 16<<10-len(ping)))},
		// The service's clock stands still: no token comes back by itself.
		{name: "the 21st command of a burst of 20", send: func(t *testing.T, _ *realtimetest.Bench, c *realtimetest.Client) {
			pings(t, c, 20)
			c.Send(ping)
		}},
		{name: "the 11th command of the second after the burst", send: func(t *testing.T, b *realtimetest.Bench, c *realtimetest.Client) {
			pings(t, c, 20)
			b.Clock.Add(time.Second)
			pings(t, c, 10)
			c.Send(ping)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := realtimetest.NewBench(t, nil)
			c := b.Connect(t, realtimetest.NewPlayer())
			tt.send(t, b, c)
			if code := c.ClosedWith(10 * time.Second); code != websocket.StatusPolicyViolation {
				t.Fatalf("closed with %d, want 1008", code)
			}
			standtest.Eventually(t, 10*time.Second, "realtime_closes_total{code=\"1008\"} counts the close", func() bool {
				return counted(t, b.Endpoint, map[string]string{"code": "1008"}) == 1
			})
		})
	}
}

// pings sends n pings and reads their n pongs.
func pings(t *testing.T, c *realtimetest.Client, n int) {
	t.Helper()
	for range n {
		c.Send(`{"id":1,"op":"ping"}`)
	}
	for range n {
		if m := c.Next(5 * time.Second); m.Type != "pong" {
			t.Fatalf("%+v, want pong", m)
		}
	}
}
