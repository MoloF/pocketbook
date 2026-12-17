package realtime

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/internal/realtime/realtimetest"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The line is read back from line.odds from its start; the subscription gets
// ack, the snapshot with the selection, and the delta of a newer state with a
// larger seq.
func TestServe_lineFromKafka(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.KafkaBrokers)
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	kafka.LineState(cfg.topics.line, "s1", event, market, "1.85", 1)
	kafka.LineState(cfg.topics.line, "s2", event, market, "2.10", 1)
	kafka.Publish(cfg.topics.line, "s2", lineEventType, nil)

	s := startService(t, cfg)
	s.waitReady(t)
	c := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, realtimetest.NewPlayer(), time.Now(), time.Hour)), nil)
	c.Send(`{"id":7,"op":"subscribe","topics":["event:` + event + `"]}`)
	if m := c.Next(10 * time.Second); m.Type != "ack" || *m.ID != 7 {
		t.Fatalf("%+v, want ack 7", m)
	}
	snapshot := c.Next(10 * time.Second)
	var view line.EventSnapshot
	if err := json.Unmarshal(snapshot.Data, &view); err != nil {
		t.Fatal(err)
	}
	if snapshot.Type != "snapshot" || len(view.Markets) != 1 || len(view.Markets[0].Selections) != 1 || view.Markets[0].Selections[0].Odds != "1.85" {
		t.Fatalf("%+v, want the snapshot of s1 at 1.85, s2 taken out by its tombstone", snapshot)
	}

	kafka.LineState(cfg.topics.line, "s1", event, market, "1.95", 2)
	delta := c.Next(10 * time.Second)
	if delta.Type != "delta" || delta.Topic != "event:"+event || delta.Seq <= snapshot.Seq || !strings.Contains(string(delta.Data), `"odds":"1.95","status":"open","version":2`) {
		t.Errorf("%+v, want the delta of s1 at 1.95 version 2 with a seq above %d", delta, snapshot.Seq)
	}
}

// /healthz answers 503 while the line's ends are not known: with no Kafka to
// read, never 200.
func TestServe_notReadyWithoutKafka(t *testing.T) {
	cfg := baseConfig(time.Now)
	cfg.ShutdownTimeout = 3 * time.Second
	s := startService(t, cfg)
	standtest.Eventually(t, 10*time.Second, "/healthz answers", func() bool { return s.healthz(t) != 0 })
	time.Sleep(time.Second)
	if got := s.healthz(t); got != http.StatusServiceUnavailable {
		t.Errorf("/healthz without Kafka: %d, want 503", got)
	}
	took, err := s.stop()
	if err != nil || took > cfg.ShutdownTimeout {
		t.Errorf("the stop without Kafka took %s and returned %v, want nil within %s", took, err, cfg.ShutdownTimeout)
	}
}

// The instance takes no client until it is ready, by the same check as
// /healthz: a valid ticket gets 503 while the line is not read back, and
// while the personal events do not know where they start.
func TestReady(t *testing.T) {
	tests := []struct {
		name string
		// ready makes the one half of the readiness ready.
		ready func(t *testing.T, p *parts)
	}{
		{name: "a valid ticket before the line is read back", ready: startPersonalEvents},
		{name: "a valid ticket before the personal events know where they start", ready: func(_ *testing.T, p *parts) {
			p.line.StartFrom(map[int32]int64{})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := realtimetest.NewClock()
			cfg := kafkaConfig(t)
			cfg.now = clock.Now
			p, err := open(cfg, obs.New(io.Discard, noop.NewTracerProvider()))
			if err != nil {
				t.Fatal(err)
			}
			tt.ready(t, p)
			mux := http.NewServeMux()
			mux.Handle("GET /ws", p.endpoint)
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)
			url := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?ticket=" + realtimetest.Ticket(t, realtimetest.NewPlayer(), clock.Now(), time.Minute)
			if got := realtimetest.Refusal(t, url, nil); got != http.StatusServiceUnavailable {
				t.Errorf("status %d, want 503", got)
			}
		})
	}
}

// startPersonalEvents runs the personal events' reader until it knows where
// they start, and stops it when the test ends.
func startPersonalEvents(t *testing.T, p *parts) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.personal.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	standtest.Eventually(t, 30*time.Second, "the personal events know where they start", p.personal.IsReady)
}

// The personal topics are read from where they ended at the start: an event
// written before is not shown. An event reaches the connections of its
// player and brand, and a connection of the same player under another brand,
// or of another player of the brand, gets nothing.
func TestServe_personalEventsFromEnd(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.KafkaBrokers)
	owner := realtimetest.NewPlayer()
	kafka.Publish(cfg.topics.bets, owner.ID, betAcceptedType, &betv1.BetAccepted{Envelope: realtimetest.Envelope(owner.Brand), BetId: "before-the-start", PlayerId: owner.ID})

	s := startService(t, cfg)
	s.waitReady(t)
	mine := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, owner, time.Now(), time.Hour)), nil)
	strangers := []*realtimetest.Client{
		realtimetest.Dial(t, s.url(realtimetest.Ticket(t, personal.Player{ID: owner.ID, Brand: uuid.Must(uuid.NewV7()).String()}, time.Now(), time.Hour)), nil),
		realtimetest.Dial(t, s.url(realtimetest.Ticket(t, personal.Player{ID: uuid.Must(uuid.NewV7()).String(), Brand: owner.Brand}, time.Now(), time.Hour)), nil),
	}
	// The service is ready once its reader of the personal events has taken
	// its topics' ends, after the event before the start: what is written
	// from now on is read, whenever its group gets the partitions.
	kafka.Publish(cfg.topics.bets, owner.ID, betAcceptedType, &betv1.BetAccepted{Envelope: realtimetest.Envelope(owner.Brand), BetId: "b1", PlayerId: owner.ID})
	kafka.Publish(cfg.topics.wallet, owner.ID, balanceChangedType, &walletv1.BalanceChanged{Envelope: realtimetest.Envelope(owner.Brand), PlayerId: owner.ID, Currency: "USD", Available: "90", Held: "10"})
	kafka.Publish(cfg.topics.bets, owner.ID, betVoidedType, &betv1.BetVoided{Envelope: realtimetest.Envelope(owner.Brand), BetId: "b1", PlayerId: owner.ID})

	// Kafka keeps the order within a partition and no order across topics:
	// the bet's events, of one key and so of one partition, come in their
	// order, and the balance at any moment among them. The event before the
	// start is in that partition ahead of b1: once b1 voided has come, it
	// would have come before it.
	balance := `{"kind":"balance","currency":"USD","available":"90","held":"10","version":1}`
	var bets []string
	balances := 0
	for balances == 0 || len(bets) == 0 || !strings.Contains(bets[len(bets)-1], `"status":"voided"`) {
		m := mine.Next(30 * time.Second)
		switch data := string(m.Data); {
		case m.Type != "event":
		case data == balance:
			balances++
		default:
			bets = append(bets, data)
		}
	}
	want := []string{
		`{"kind":"bet","bet_id":"b1","status":"accepted"}`,
		`{"kind":"bet","bet_id":"b1","status":"voided"}`,
	}
	if !slices.Equal(bets, want) || balances != 1 {
		t.Errorf("the events of the bet = %v and %d balances, want %v in that order and the balance once: the one before the start is not shown", bets, balances, want)
	}
	// A repeat after the last event expected would still be on its way: the
	// pong comes after everything queued before it.
	mine.Send(`{"id":2,"op":"ping"}`)
	if m := mine.Next(10 * time.Second); m.Type != "pong" {
		t.Errorf("the player got %+v after its events, want the pong: an event came twice", m)
	}
	for _, c := range strangers {
		c.Send(`{"id":1,"op":"ping"}`)
		if m := c.Next(10 * time.Second); m.Type != "pong" {
			t.Errorf("a stranger got %+v before its pong, want nothing", m)
		}
	}
}

// A Kafka message the service cannot use is skipped and counted by topic and
// reason, with no dead-letter topic, and the next one is read; the readers'
// groups commit nothing.
func TestServe_skipsBadMessages(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.KafkaBrokers)
	owner := realtimetest.NewPlayer()
	s := startService(t, cfg)
	s.waitReady(t)
	c := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, owner, time.Now(), time.Hour)), nil)

	kafka.Raw(&kgo.Record{Topic: cfg.topics.bets, Key: []byte(owner.ID), Value: []byte("no header")})
	kafka.Raw(&kgo.Record{Topic: cfg.topics.bets, Key: []byte(owner.ID), Value: []byte{0xff, 0xff}, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(betAcceptedType)}}})
	kafka.Publish(cfg.topics.wallet, owner.ID, balanceChangedType, &walletv1.BalanceChanged{Envelope: realtimetest.Envelope(owner.Brand), Currency: "USD", Available: "1"})
	kafka.Publish(cfg.topics.bets, owner.ID, "pocketbook.bet.v1.SomethingNew", &betv1.BetAccepted{})
	kafka.Raw(&kgo.Record{Topic: cfg.topics.line, Key: []byte("s1"), Value: []byte("no header")})
	kafka.Publish(cfg.topics.bets, owner.ID, betAcceptedType, &betv1.BetAccepted{Envelope: realtimetest.Envelope(owner.Brand), BetId: "after", PlayerId: owner.ID})

	if m := c.Next(30 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), `"bet_id":"after"`) {
		t.Fatalf("%+v, want the event after the skipped ones", m)
	}
	standtest.Eventually(t, 10*time.Second, "the skipped messages are counted", func() bool {
		metrics := s.metrics(t)
		for _, want := range []string{
			`realtime_messages_skipped_total{reason="no_event_type",topic="` + cfg.topics.bets + `"} 1`,
			`realtime_messages_skipped_total{reason="undecodable",topic="` + cfg.topics.bets + `"} 1`,
			`realtime_messages_skipped_total{reason="invalid",topic="` + cfg.topics.wallet + `"} 1`,
			`realtime_messages_skipped_total{reason="no_event_type",topic="` + cfg.topics.line + `"} 1`,
		} {
			if !strings.Contains(metrics, want) {
				return false
			}
		}
		return true
	})

	// A group that commits does so at the latest when it is left, and a
	// group's client commits only every few seconds: the groups are looked
	// at once the service has stopped and left them.
	_ = c.Conn.CloseNow()
	if _, err := s.stop(); err != nil {
		t.Fatal(err)
	}
	checkNothingCommitted(t, cfg.topics)
}

// checkNothingCommitted checks that the topics have no dead-letter topic and
// that no reader's group committed an offset.
func checkNothingCommitted(t *testing.T, read topics) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	listed, err := admin.ListTopics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range []string{read.line, read.bets, read.wallet} {
		if listed.Has(topic + kafkax.DLQSuffix) {
			t.Errorf("the topic %s%s exists: the service has no dead letters", topic, kafkax.DLQSuffix)
		}
	}
	groups, err := admin.ListGroups(ctx)
	if err != nil {
		t.Fatal(err)
	}
	readers := 0
	for _, group := range groups.Groups() {
		if !strings.HasPrefix(group, "realtime-line-") && !strings.HasPrefix(group, "realtime-events-") {
			continue
		}
		readers++
		offsets, err := admin.FetchOffsets(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		if len(offsets) > 0 {
			t.Errorf("the group %s committed %v, want nothing", group, offsets)
		}
	}
	if readers == 0 {
		t.Error("no group of the readers found")
	}
}

// A stop with clients connected closes each of them with 1001 and returns nil
// within REALTIME_SHUTDOWN_TIMEOUT. The clients answer at once, so the stop
// takes a moment of its 10 s; a client that does not answer is
// TestServe_stopCutsSilentClient's.
func TestServe_stopCloses1001(t *testing.T) {
	cfg := kafkaConfig(t)
	s := startService(t, cfg)
	s.waitReady(t)
	clients := connectClients(t, s, 3)
	closes := watchCloses(clients)
	took, err := s.stop()
	if err != nil {
		t.Errorf("the stop returned %v, want nil", err)
	}
	if took > cfg.ShutdownTimeout {
		t.Errorf("the stop took %s, want %s at most", took, cfg.ShutdownTimeout)
	}
	for range clients {
		if c := <-closes; c.code != websocket.StatusGoingAway {
			t.Errorf("a client was closed with %d, want 1001", c.code)
		}
	}
}

// The clients' 1001 does not wait for a handshake in flight. A client still
// sending its headers holds the server up to REALTIME_READ_HEADER_TIMEOUT,
// here 8 s, or until net/http gives up on it after 5 s; the clients connected
// are told 1001 at once all the same, well within 2 s.
func TestServe_handshakeInHeaders(t *testing.T) {
	cfg := kafkaConfig(t)
	cfg.ReadHeaderTimeout = 8 * time.Second
	s := startService(t, cfg)
	s.waitReady(t)
	clients := connectClients(t, s, 3)
	rawRequest(t, s.apiAddr, "GET /ws?ticket=x HTTP/1.1\r\nHost: "+s.apiAddr+"\r\n")

	closes := watchCloses(clients)
	stopped := time.Now()
	took, err := s.stop()
	if err != nil || took > cfg.ShutdownTimeout {
		t.Errorf("the stop took %s and returned %v, want nil within %s", took, err, cfg.ShutdownTimeout)
	}
	for range clients {
		c := <-closes
		if c.code != websocket.StatusGoingAway || c.at.Sub(stopped) > 2*time.Second {
			t.Errorf("a client was closed with %d %s after the stop began, want 1001 within 2 s", c.code, c.at.Sub(stopped).Round(time.Millisecond))
		}
	}
}

// A client that never answers the close is told 1001 all the same, and its
// connection is cut by the time the service has stopped. Left to the
// library, it would stay open seconds longer, with the connection's
// goroutines.
func TestServe_stopCutsSilentClient(t *testing.T) {
	cfg := kafkaConfig(t)
	cfg.ShutdownTimeout = minShutdownTimeout
	s := startService(t, cfg)
	s.waitReady(t)
	conn, reader := dialRaw(t, s.apiAddr, realtimetest.Ticket(t, realtimetest.NewPlayer(), time.Now(), time.Hour))
	standtest.Eventually(t, 10*time.Second, "the connection is open", func() bool { return strings.Contains(s.metrics(t), `realtime_connections{kind="player"} 1`) })

	if _, err := s.stop(); err != nil {
		t.Fatalf("the stop returned %v, want nil", err)
	}
	// The client reads only now: the close waits in its socket, and after it
	// the end of the connection, unless the service still holds it open.
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	if err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("the connection of the client is still open after the stop: %v", err)
	}
	if len(got) < 4 || got[0] != 0x88 || websocket.StatusCode(binary.BigEndian.Uint16(got[2:4])) != websocket.StatusGoingAway {
		t.Errorf("the client got % x, want a close frame with 1001", got)
	}
}

// A refused handshake that declares a body and never sends it does not hold
// its connection: net/http reads the body after the answer, and the read has
// REALTIME_READ_HEADER_TIMEOUT, here 1 s, like the rest of the request. The
// connection is closed well within 5 s; without the deadline it stays open
// for good, and no connection limit counts it.
func TestServe_unsentBodyEnds(t *testing.T) {
	cfg := kafkaConfig(t)
	cfg.ReadHeaderTimeout = time.Second
	s := startService(t, cfg)
	conn, reader := rawRequest(t, s.apiAddr, "GET /ws HTTP/1.1\r\nHost: "+s.apiAddr+"\r\nContent-Length: 5\r\n\r\n")
	sent := time.Now()
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("the handshake got %d, want 401", response.StatusCode)
	}
	if !closedWithin(t, conn, reader, 10*time.Second) || time.Since(sent) > 5*time.Second {
		t.Errorf("the connection of the refused handshake is still open %s after it, want it closed within 5 s", time.Since(sent).Round(time.Millisecond))
	}
}

// A refused handshake ends its connection: the answer says Connection: close
// and the server closes it, rather than keeping it, and a goroutine, for a
// request that will not come.
func TestServe_refusalClosesConn(t *testing.T) {
	cfg := kafkaConfig(t)
	s := startService(t, cfg)
	conn, reader := rawRequest(t, s.apiAddr, "GET /ws HTTP/1.1\r\nHost: "+s.apiAddr+"\r\n\r\n")
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized || !response.Close {
		t.Errorf("the refusal is %d with Connection %q, want 401 and close", response.StatusCode, response.Header.Get("Connection"))
	}
	if !closedWithin(t, conn, reader, 5*time.Second) {
		t.Error("the server keeps the connection of a refused handshake open")
	}
}

// A WebSocket outlives the time its handshake had: net/http clears the
// request's deadline when it hands the connection over. With 1 s for a
// request, the connection still answers 3 s later.
func TestServe_outlivesHandshake(t *testing.T) {
	cfg := kafkaConfig(t)
	cfg.ReadHeaderTimeout = time.Second
	s := startService(t, cfg)
	s.waitReady(t)
	c := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, realtimetest.NewPlayer(), time.Now(), time.Hour)), nil)
	c.Send(`{"id":1,"op":"subscribe","topics":["live"]}`)
	for range 2 {
		c.Next(10 * time.Second)
	}
	time.Sleep(3 * time.Second)
	c.Send(`{"id":2,"op":"ping"}`)
	if m := c.Next(10 * time.Second); m.Type != "pong" || m.ID == nil || *m.ID != 2 {
		t.Errorf("%+v, want pong 2", m)
	}
}

// Every instance reads the whole line and every personal event with groups of
// its own: of two instances on the same topics, each is ready with the whole
// line, and an event reaches its player's connection on each of them.
func TestServe_everyInstanceReadsAll(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.KafkaBrokers)
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	kafka.LineState(cfg.topics.line, "s1", event, market, "1.85", 1)
	instances := []*service{startService(t, cfg), startService(t, cfg)}

	owner := realtimetest.NewPlayer()
	var clients []*realtimetest.Client
	for _, s := range instances {
		s.waitReady(t)
		c := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, owner, time.Now(), time.Hour)), nil)
		c.Send(`{"id":1,"op":"subscribe","topics":["event:` + event + `"]}`)
		if m := c.Next(10 * time.Second); m.Type != "ack" {
			t.Fatalf("%+v, want ack", m)
		}
		if m := c.Next(10 * time.Second); m.Type != "snapshot" || !strings.Contains(string(m.Data), `"selection_id":"s1","odds":"1.85"`) {
			t.Fatalf("%+v, want the snapshot of s1 at 1.85", m)
		}
		clients = append(clients, c)
	}

	kafka.Publish(cfg.topics.bets, owner.ID, betAcceptedType, &betv1.BetAccepted{Envelope: realtimetest.Envelope(owner.Brand), BetId: "b1", PlayerId: owner.ID})
	for i, c := range clients {
		if m := c.Next(30 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), `"bet_id":"b1"`) {
			t.Errorf("the connection to instance %d got %+v, want the event of b1", i+1, m)
		}
	}
}

// No ticket, no address that carries one and no amount reaches the log or a
// span: neither on a refused handshake, a connection, a close nor a message
// skipped.
func TestServe_noTicketInLogs(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.KafkaBrokers)
	owner := realtimetest.NewPlayer()
	recorder := tracetest.NewSpanRecorder()
	logs := &syncBuffer{}
	s := startServiceWith(t, cfg, obs.New(logs, sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))))
	s.waitReady(t)

	signed := realtimetest.Ticket(t, owner, time.Now(), time.Hour)
	c := realtimetest.Dial(t, s.url(signed), nil)
	expired := realtimetest.Ticket(t, owner, time.Now().Add(-time.Minute), time.Hour)
	if got := realtimetest.Refusal(t, s.url(expired), nil); got != http.StatusUnauthorized {
		t.Fatalf("an expired ticket: %d, want 401", got)
	}
	const available, held = "123.45", "67.89"
	kafka.Publish(cfg.topics.wallet, owner.ID, balanceChangedType, &walletv1.BalanceChanged{Envelope: realtimetest.Envelope(owner.Brand), PlayerId: owner.ID, Currency: "USD", Available: available, Held: held})
	kafka.Publish(cfg.topics.wallet, owner.ID, balanceChangedType, &walletv1.BalanceChanged{Envelope: realtimetest.Envelope(owner.Brand), Available: available, Held: held})
	if m := c.Next(30 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), available) {
		t.Fatalf("%+v, want the balance", m)
	}
	c.Send(`{"id":1,"op":"withdraw","amount":"` + available + `"}`)
	if code := c.ClosedWith(10 * time.Second); code != websocket.StatusPolicyViolation {
		t.Fatalf("closed with %d, want 1008", code)
	}
	standtest.Eventually(t, 10*time.Second, "the close and the skipped message are logged", func() bool {
		return strings.Contains(logs.String(), `"msg":"connection closed"`) && strings.Contains(logs.String(), `"msg":"kafka message skipped"`)
	})
	if _, err := s.stop(); err != nil {
		t.Fatal(err)
	}

	spans := spanText(recorder)
	if !strings.Contains(spans, "GET /ws") {
		t.Fatalf("no span of a handshake: %s", spans)
	}
	for where, text := range map[string]string{"the log": logs.String(), "the spans": spans} {
		for _, secret := range []string{signed, expired, signed[strings.LastIndex(signed, ".")+1:], "ticket=", available, held} {
			if strings.Contains(text, secret) {
				t.Errorf("%s holds %.40q: %s", where, secret, text)
			}
		}
	}
}

// spanText is every ended span's name and attributes, a line each.
func spanText(recorder *tracetest.SpanRecorder) string {
	var spans strings.Builder
	for _, span := range recorder.Ended() {
		spans.WriteString(span.Name())
		for _, attribute := range span.Attributes() {
			spans.WriteString(" " + string(attribute.Key) + "=" + attribute.Value.String())
		}
		spans.WriteString("\n")
	}
	return spans.String()
}

// A guest gets the line and never a personal event, not even those of a
// player of its own brand who bets while the guest is connected. The events
// go through Kafka as wallet-service writes them, and the player gets them
// all: when its last one has come, so has everything the guest could have
// been sent. Kafka keeps no order across topics, so the player waits for each
// event, in whatever order they come.
func TestServe_guestGetsNoEvent(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.KafkaBrokers)
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	kafka.LineState(cfg.topics.line, "s1", event, market, "1.85", 1)

	s := startService(t, cfg)
	s.waitReady(t)
	owner := realtimetest.NewPlayer()
	guest := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, realtimetest.GuestOf(owner), time.Now(), time.Hour)), nil)
	mine := realtimetest.Dial(t, s.url(realtimetest.Ticket(t, owner, time.Now(), time.Hour)), nil)

	standtest.Eventually(t, 10*time.Second, "a guest and a player are counted apart", func() bool {
		metrics := s.metrics(t)
		return strings.Contains(metrics, `realtime_connections{kind="guest"} 1`) && strings.Contains(metrics, `realtime_connections{kind="player"} 1`)
	})

	guest.Send(`{"id":1,"op":"subscribe","topics":["event:` + event + `"]}`)
	if m := guest.Next(10 * time.Second); m.Type != "ack" {
		t.Fatalf("the guest got %+v, want ack", m)
	}
	if m := guest.Next(10 * time.Second); m.Type != "snapshot" || !strings.Contains(string(m.Data), `"odds":"1.85"`) {
		t.Fatalf("the guest got %+v, want the snapshot of the line", m)
	}

	betID := uuid.Must(uuid.NewV7()).String()
	kafka.Publish(cfg.topics.bets, owner.ID, betAcceptedType, &betv1.BetAccepted{Envelope: realtimetest.Envelope(owner.Brand), BetId: betID, PlayerId: owner.ID})
	kafka.Publish(cfg.topics.wallet, owner.ID, balanceChangedType, &walletv1.BalanceChanged{Envelope: realtimetest.Envelope(owner.Brand), PlayerId: owner.ID, Currency: "USD", Available: "90", Held: "10"})
	waitForEvents(t, mine,
		`{"kind":"bet","bet_id":"`+betID+`","status":"accepted"}`,
		`{"kind":"balance","currency":"USD","available":"90","held":"10","version":1}`,
	)
	// The line still reaches the guest after the events: the delta comes
	// after anything queued for it before.
	kafka.LineState(cfg.topics.line, "s1", event, market, "1.95", 2)
	for {
		m := guest.Next(10 * time.Second)
		if m.Type == "event" {
			t.Fatalf("the guest got the personal event %s of a player of its brand", m.Data)
		}
		if m.Type == "delta" && strings.Contains(string(m.Data), `"odds":"1.95"`) {
			break
		}
	}
	guest.Send(`{"id":2,"op":"ping"}`)
	if m := guest.Next(10 * time.Second); m.Type != "pong" {
		t.Errorf("the guest got %+v before its pong, want nothing", m)
	}
}

// waitForEvents reads the client until it has got each of the events' data,
// in whatever order.
func waitForEvents(t *testing.T, c *realtimetest.Client, data ...string) {
	t.Helper()
	want := map[string]bool{}
	for _, d := range data {
		want[d] = false
	}
	for got := 0; got < len(want); {
		m := c.Next(30 * time.Second)
		if seen, expected := want[string(m.Data)]; m.Type == "event" && expected && !seen {
			want[string(m.Data)] = true
			got++
		}
	}
}
