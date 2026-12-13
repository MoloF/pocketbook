package main

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"
)

// The end of the session is read out of the payload of a ticket; a ticket of
// another shape is refused.
func TestSessionEndOfATicket(t *testing.T) {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"player_id":"p","brand_id":"b","exp":1,"session_exp":1765454400000}`))
	got, err := sessionEnd("v1." + payload + ".c2ln")
	if err != nil || !got.Equal(time.UnixMilli(1765454400000)) {
		t.Errorf("sessionEnd = %s, %v; want the session_exp of the payload", got, err)
	}
	for _, bad := range []string{"", "v1.only", "v1.!!!.sig", "v1." + base64.RawURLEncoding.EncodeToString([]byte(`{"exp":1}`)) + ".sig"} {
		if _, err := sessionEnd(bad); err == nil {
			t.Errorf("sessionEnd(%q) took it, want an error", bad)
		}
	}
}

// An error of the HTTP client quotes its address, which carries the ticket
// of a WebSocket: the harness keeps only the operation and the cause.
func TestAnErrorLosesItsAddress(t *testing.T) {
	err := withoutURL(&url.Error{Op: "Get", URL: "ws://127.0.0.1:8086/ws?ticket=v1.secret.sig", Err: errors.New("connection refused")})
	if strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("withoutURL = %q, want the cause without the address", err)
	}
}

// What the harness reads of realtime-service: the gauges must be there; the
// skipped messages and the stalls add up over their series.
func TestParseRealtimeMetrics(t *testing.T) {
	body := `# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 2.62144e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE go_goroutines gauge
go_goroutines 230
# TYPE realtime_connections gauge
realtime_connections{kind="guest"} 20
realtime_connections{kind="player"} 81
# TYPE line_selections gauge
line_selections 512
# TYPE projection_lag_seconds gauge
projection_lag_seconds{projection="line"} 0.25
# TYPE realtime_messages_skipped_total counter
realtime_messages_skipped_total{reason="invalid",topic="bet.events"} 2
realtime_messages_skipped_total{reason="no_event_type",topic="line.odds"} 1
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="realtime-hub"} 1
`
	got, err := parseRealtimeMetrics(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	want := realtimeScraped{RSSBytes: 25 * bytesInMiB, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 230, Connections: 101, LineSelections: 512, ProjectionLag: 0.25, Skipped: 3, WatchdogStalls: 1}
	if got != want {
		t.Errorf("parseRealtimeMetrics = %+v, want %+v", got, want)
	}
	for _, series := range []string{`realtime_connections{kind="guest"} 20`, `realtime_connections{kind="player"} 81`} {
		if _, err := parseRealtimeMetrics(strings.NewReader(strings.Replace(body, series, "", 1))); err == nil {
			t.Errorf("a /metrics without %s was taken", series)
		}
	}
}

// testPlayer is a player of the harness with one connection that asked for
// topics, without a socket.
func testPlayer() (*rtPlayer, *rtConn) {
	rt := &realtimeRun{tally: newRealtimeTally()}
	p := &rtPlayer{id: "p1", rt: rt, conns: map[*rtConn]struct{}{}}
	c := newRTConn(p, nil, time.Now().Add(time.Hour))
	return p, c
}

// A client checks every message of a topic against what it asked: a
// snapshot first, then deltas with a growing seq; a delta of a topic being
// left is passed by, and a topic never asked for is a violation.
func TestTheSeqOfATopic(t *testing.T) {
	tests := []struct {
		name     string
		messages []serverMessage
		want     int
	}{
		{name: "snapshot and growing deltas", messages: []serverMessage{
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
			{Type: "delta", Topic: "market:m1", Seq: 5, Data: []byte(`{"selections":[]}`)},
			{Type: "delta", Topic: "market:m1", Seq: 9, Data: []byte(`{"selections":[]}`)},
		}},
		{name: "a delta before the snapshot", want: 1, messages: []serverMessage{
			{Type: "delta", Topic: "market:m1", Seq: 5, Data: []byte(`{"selections":[]}`)},
		}},
		{name: "a seq that does not grow", want: 1, messages: []serverMessage{
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
			{Type: "delta", Topic: "market:m1", Seq: 4, Data: []byte(`{"selections":[]}`)},
		}},
		{name: "a second snapshot", want: 1, messages: []serverMessage{
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
		}},
		{name: "a topic never asked for", want: 1, messages: []serverMessage{
			{Type: "snapshot", Topic: "market:other", Seq: 0},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, c := testPlayer()
			c.topics["market:m1"] = &topicSeq{}
			for _, m := range tt.messages {
				c.topicMessage(m, time.Now())
			}
			if got := p.rt.tally.violations; got != tt.want {
				t.Errorf("%d violations (%s), want %d", got, p.rt.tally.firstViolation, tt.want)
			}
		})
	}

	p, c := testPlayer()
	c.topics["market:m1"] = &topicSeq{snapshot: true, seq: 7, leaving: true}
	c.topicMessage(serverMessage{Type: "delta", Topic: "market:m1", Seq: 3, Data: []byte(`{"selections":[]}`)}, time.Now())
	if p.rt.tally.violations != 0 {
		t.Errorf("a delta of a topic being left counted: %s", p.rt.tally.firstViolation)
	}
}

// A player has to get the event of a bet sent while it had a connection,
// unless it had none for a moment within eventGrace after.
func TestWhenAPlayerHasToGetAnEvent(t *testing.T) {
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

// The clients come to their numbers: a delta against the timestamp of its
// state in line.odds, an event against the answer to its bet, and an event a
// connected player did not get is missed.
func TestTheClientsComeToTheirNumbers(t *testing.T) {
	start := time.Now()
	p, _ := testPlayer()
	p.noteReady(start)
	rt := p.rt
	rt.players = map[string]*rtPlayer{p.id: p}
	rt.baseline, rt.goroutinesEnd = 30, 34
	rt.tally.delta("s1", 2, start.Add(15*time.Millisecond))
	rt.tally.delta("s9", 1, start)
	rt.tally.event("b1", start.Add(2*time.Second+100*time.Millisecond))
	accepted := map[string]acceptedBet{
		"b1": {player: p.id, sent: start.Add(time.Second)},
		"b2": {player: p.id, sent: start.Add(time.Second)},
	}
	answered := map[string]time.Time{"b1": start.Add(2 * time.Second), "b2": start.Add(2 * time.Second)}

	o := rt.measured([]lineRecord{{At: start, Selection: "s1", Version: 2}}, answered, accepted)
	if o.Deltas != 2 || o.DeltasUnmatched != 1 || o.DeltaLatencyMs.P50 != 15 {
		t.Errorf("deltas %d, unmatched %d, p50 %v ms; want 2, 1 and 15", o.Deltas, o.DeltasUnmatched, o.DeltaLatencyMs.P50)
	}
	if o.EventsExpected != 2 || o.EventsMissed != 1 || o.EventLatencyMs.P50 != 100 {
		t.Errorf("events expected %d, missed %d, p50 %v ms; want 2, 1 and 100", o.EventsExpected, o.EventsMissed, o.EventLatencyMs.P50)
	}
	if o.GoroutinesEndExcess != 4 {
		t.Errorf("goroutines end excess = %v, want 4", o.GoroutinesEndExcess)
	}
}

// The slow probe keeps within the limit of the commands of the service, 10
// a second and 20 at once: a command above it would close the probe with
// 1008, not 1013. Three rounds as close together as the probe sends them,
// the first right after its subscription.
func TestTheSlowProbeKeepsToTheLimitOfCommands(t *testing.T) {
	const perSecond, burst = 10.0, 20.0
	tokens := burst - 1
	var last time.Duration
	take := func(at time.Duration) {
		t.Helper()
		tokens = min(burst, tokens+(at-last).Seconds()*perSecond)
		last = at
		if tokens < 1 {
			t.Fatalf("a command at %s finds no token: the service would close the probe with 1008", at)
		}
		tokens--
	}
	var start time.Duration
	for round := range probeRounds {
		if round > 0 {
			// The reading of a round ends after probeQuiet without a
			// message at the least.
			start = last + probeQuiet + probeRefill
		}
		schedule := probeSchedule()
		if len(schedule) != probeBurst+probePaced {
			t.Fatalf("a round sends %d commands, want %d", len(schedule), probeBurst+probePaced)
		}
		if end := schedule[len(schedule)-1]; end > 3*time.Second {
			t.Errorf("a round goes without reading for %s: a write of the service waits 5 s at most, and the close would come as a timeout", end)
		}
		for _, at := range schedule {
			take(start + at)
		}
	}
}

// The socket of the slow probe holds little: a server that writes to it
// once it has stopped reading is held up within 1 MB, far below the 1.5 MB
// a round of the probe asks for, so the queue of the service fills behind
// it. A write held up for a second counts as held up.
func TestTheSocketOfTheSlowProbeHoldsLittle(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
		close(accepted)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := (&net.Dialer{Control: smallSocket}).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial with the socket of the slow probe: %v", err)
	}
	defer func() { _ = client.Close() }()
	server := <-accepted
	if server == nil {
		t.Fatal("no connection was accepted")
	}
	defer func() { _ = server.Close() }()

	// The probe reads its first snapshots at once before it stops.
	chunk := make([]byte, 1400)
	read := make(chan error, 1)
	go func() {
		_, err := io.CopyN(io.Discard, client, 128*1400)
		read <- err
	}()
	for range 128 {
		if _, err := server.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	held := 0
	for held < 8<<20 {
		if err := server.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		n, err := server.Write(chunk)
		held += n
		if err != nil {
			break
		}
	}
	t.Logf("the socket of the probe held %d KB before a write was held up", held>>10)
	if held >= 1<<20 {
		t.Errorf("the socket of the probe held %d KB before a write was held up, want less than 1 MB", held>>10)
	}
}
