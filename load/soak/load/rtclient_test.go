package load

import (
	"testing"
	"time"
)

// testPlayer is a player of the harness with one connection that asked for
// topics, without a socket.
func testPlayer() (*rtPlayer, *rtConn) {
	rt := &Realtime{tally: newRealtimeTally()}
	p := &rtPlayer{id: "p1", rt: rt, conns: map[*rtConn]struct{}{}}
	c := newRTConn(p, nil, time.Now().Add(time.Hour))
	return p, c
}

// A player has to get the event of a bet sent while it had a connection,
// unless it had none for a moment within eventGrace after.
func TestExpects_eventGrace(t *testing.T) {
	start := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	p, c := testPlayer()
	if p.expects(start) {
		t.Fatal("a player never connected has to get an event")
	}
	p.noteReady(start)
	p.noteGone(c, true, start.Add(time.Minute))
	p.noteReady(start.Add(time.Minute + time.Second))
	tests := []struct {
		sent time.Time
		want bool
	}{
		{sent: start.Add(-time.Second), want: false},
		{sent: start.Add(10 * time.Second), want: true},
		{sent: start.Add(time.Minute - 3*time.Second), want: false},
		{sent: start.Add(time.Minute + 2*time.Second), want: true},
	}
	for _, tt := range tests {
		if got := p.expects(tt.sent); got != tt.want {
			t.Errorf("a bet sent at %s: expects = %v, want %v", tt.sent.Sub(start), got, tt.want)
		}
	}
}
