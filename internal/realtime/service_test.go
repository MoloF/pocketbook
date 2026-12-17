package realtime

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// kafkaConfig is the configuration of a service against the Kafka of the
// package, with topics of the test.
func kafkaConfig(t *testing.T) Config {
	t.Helper()
	ctx := context.Background()
	cfg := baseConfig(time.Now)
	cfg.KafkaBrokers = theStand.KafkaBrokers(t)
	cfg.topics = topics{line: theStand.NewTopic(ctx, t, 1), bets: theStand.NewTopic(ctx, t, 2), wallet: theStand.NewTopic(ctx, t, 2)}
	return cfg
}

// producer writes the messages of a test.
type producer struct {
	t      *testing.T
	client *kgo.Client
}

func newProducer(t *testing.T) *producer {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return &producer{t: t, client: client}
}

// publish writes the event with its event-type; a nil event writes a
// message of the type with no value, a tombstone.
func (p *producer) publish(topic, key, eventType string, event proto.Message) {
	p.t.Helper()
	var value []byte
	if event != nil {
		var err error
		if value, err = proto.Marshal(event); err != nil {
			p.t.Fatal(err)
		}
	}
	p.raw(&kgo.Record{Topic: topic, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(eventType)}}})
}

func (p *producer) raw(record *kgo.Record) {
	p.t.Helper()
	if err := p.send(record); err != nil {
		p.t.Fatal(err)
	}
}

// send writes a record and returns its error: it may be called from any
// goroutine, where the test may not stop.
func (p *producer) send(record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return p.client.ProduceSync(ctx, record).FirstErr()
}

// betRecord is a BetAccepted of the bet of the player, as wallet-service
// writes it to the topic.
func betRecord(t *testing.T, topic string, p player, betID string) *kgo.Record {
	t.Helper()
	value, err := proto.Marshal(&betv1.BetAccepted{Envelope: envelope(p.brand), BetId: betID, PlayerId: p.id})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: topic, Key: []byte(p.id), Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(betAcceptedType)}}}
}

func (p *producer) lineState(topic, selection, event, market, odds string, version int64) {
	p.t.Helper()
	p.publish(topic, selection, lineEventType, state(selection, event, market, odds, statusOpen, version))
}

func envelope(brand string) *commonv1.Envelope {
	return &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, BrandId: brand}
}

// RM-0008 AC-01 through Kafka: the line is read back from line.odds from its
// start; the subscription gets ack, the snapshot with the selection, and the
// delta of a newer state with a larger seq.
func TestASubscriberGetsTheLineOfKafka(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	kafka.lineState(cfg.topics.line, "s1", event, market, "1.85", 1)
	kafka.lineState(cfg.topics.line, "s2", event, market, "2.10", 1)
	kafka.publish(cfg.topics.line, "s2", lineEventType, nil)

	s := startService(t, cfg)
	s.waitReady(t)
	c := dial(t, s.url(ticketOf(t, newPlayer(), time.Now(), time.Hour)), nil)
	c.send(`{"id":7,"op":"subscribe","topics":["event:` + event + `"]}`)
	if m := c.next(10 * time.Second); m.Type != "ack" || *m.ID != 7 {
		t.Fatalf("%+v, want ack 7", m)
	}
	snapshot := c.next(10 * time.Second)
	var view eventSnapshot
	if err := json.Unmarshal(snapshot.Data, &view); err != nil {
		t.Fatal(err)
	}
	if snapshot.Type != "snapshot" || len(view.Markets) != 1 || len(view.Markets[0].Selections) != 1 || view.Markets[0].Selections[0].Odds != "1.85" {
		t.Fatalf("%+v, want the snapshot of s1 at 1.85, s2 taken out by its tombstone", snapshot)
	}

	kafka.lineState(cfg.topics.line, "s1", event, market, "1.95", 2)
	delta := c.next(10 * time.Second)
	if delta.Type != "delta" || delta.Topic != "event:"+event || delta.Seq <= snapshot.Seq || !strings.Contains(string(delta.Data), `"odds":"1.95","status":"open","version":2`) {
		t.Errorf("%+v, want the delta of s1 at 1.95 version 2 with a seq above %d", delta, snapshot.Seq)
	}
}

// /healthz answers 503 while the ends of the line are not known: with no
// Kafka to read, never 200.
func TestTheServiceIsNotReadyBeforeTheLine(t *testing.T) {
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

// The personal topics are read from where they ended at the start: an event
// written before is not shown. An event reaches the connections of its
// player and brand, and a connection of the same player under another
// brand, or of another player of the brand, gets nothing.
func TestPersonalEventsFromTheEndToTheirPlayerOnly(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	owner := newPlayer()
	kafka.publish(cfg.topics.bets, owner.id, betAcceptedType, &betv1.BetAccepted{Envelope: envelope(owner.brand), BetId: "before-the-start", PlayerId: owner.id})

	s := startService(t, cfg)
	s.waitReady(t)
	mine := dial(t, s.url(ticketOf(t, owner, time.Now(), time.Hour)), nil)
	strangers := []*testClient{
		dial(t, s.url(ticketOf(t, player{id: owner.id, brand: uuid.Must(uuid.NewV7()).String()}, time.Now(), time.Hour)), nil),
		dial(t, s.url(ticketOf(t, player{id: uuid.Must(uuid.NewV7()).String(), brand: owner.brand}, time.Now(), time.Hour)), nil),
	}
	// The service is ready once its reader of the personal events has taken
	// the ends of its topics, after the event before the start: what is
	// written from now on is read, whenever its group gets the partitions.
	kafka.publish(cfg.topics.bets, owner.id, betAcceptedType, &betv1.BetAccepted{Envelope: envelope(owner.brand), BetId: "b1", PlayerId: owner.id})
	kafka.publish(cfg.topics.wallet, owner.id, balanceChangedType, &walletv1.BalanceChanged{Envelope: envelope(owner.brand), PlayerId: owner.id, Currency: "USD", Available: "90", Held: "10"})
	kafka.publish(cfg.topics.bets, owner.id, betVoidedType, &betv1.BetVoided{Envelope: envelope(owner.brand), BetId: "b1", PlayerId: owner.id})

	// Kafka keeps the order within a partition and no order across topics:
	// the events of the bet, of one key and so of one partition, come in
	// their order, and the balance at any moment among them. The event
	// before the start is in that partition ahead of b1: once b1 voided has
	// come, it would have come before it.
	balance := `{"kind":"balance","currency":"USD","available":"90","held":"10","version":1}`
	var bets []string
	balances := 0
	for balances == 0 || len(bets) == 0 || !strings.Contains(bets[len(bets)-1], `"status":"voided"`) {
		m := mine.next(30 * time.Second)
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
	mine.send(`{"id":2,"op":"ping"}`)
	if m := mine.next(10 * time.Second); m.Type != "pong" {
		t.Errorf("the player got %+v after its events, want the pong: an event came twice", m)
	}
	for _, c := range strangers {
		c.send(`{"id":1,"op":"ping"}`)
		if m := c.next(10 * time.Second); m.Type != "pong" {
			t.Errorf("a stranger got %+v before its pong, want nothing", m)
		}
	}
}

// DEC-100132: the personal events start at the ends their partitions had
// when the reader started, by offset. A message written after the ends were
// taken and before any partition started, while the group joins, is read,
// even when its producer's clock is an hour behind; one written before the
// start is not.
func TestAnEventWrittenAsTheReaderStartsIsRead(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	owner := newPlayer()
	kafka.raw(betRecord(t, cfg.topics.bets, owner, "before-the-start"))

	line := NewLine(time.Now)
	line.StartFrom(map[int32]int64{})
	h := newHub(line, 10, 5, 10)
	mine := connected(h, owner, 256)
	watchdog, err := obs.NewWatchdog(discardLogger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	events := newEventReader(cfg.KafkaBrokers, cfg.topics.bets, cfg.topics.wallet, h, discardLogger, watchdog, newSkippedCounter(), leaveTimeout)
	// Built here: the hook runs on the goroutine of the reader, where the
	// test may not stop.
	record := betRecord(t, cfg.topics.bets, owner, "as-the-group-joins")
	record.Timestamp = time.Now().Add(-time.Hour)
	events.tookEnds = func() {
		if err := kafka.send(record); err != nil {
			t.Errorf("write the event as the group joins: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		events.run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	var got []string
	standtest.Eventually(t, 30*time.Second, "the event written as the group joins reaches the player", func() bool {
		for _, m := range drain(t, mine) {
			got = append(got, string(m.Data))
		}
		return slices.ContainsFunc(got, func(data string) bool { return strings.Contains(data, `"bet_id":"as-the-group-joins"`) })
	})
	if want := []string{`{"kind":"bet","bet_id":"as-the-group-joins","status":"accepted"}`}; !slices.Equal(got, want) {
		t.Errorf("the player got %v, want %v: the one before the start is not shown", got, want)
	}
}

// DEC-100133: a reader whose group lost its membership goes on where it
// stopped when the group gets its partitions again. Its connections to
// Kafka are cut: its heartbeats fail, and once they have failed for the
// session of the group the client takes its partitions as lost. The cut
// lasts one session more, so that the coordinator has dropped the member as
// well, and the group joins again once the connections are mended. The
// player gets the event written during the cut, and the one before it only
// once.
func TestAReaderThatLostItsGroupGoesOnWhereItStopped(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	owner := newPlayer()
	line := NewLine(time.Now)
	line.StartFrom(map[int32]int64{})
	h := newHub(line, 10, 5, 10)
	mine := connected(h, owner, 256)
	watchdog, err := obs.NewWatchdog(discardLogger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	events := newEventReader(cfg.KafkaBrokers, cfg.topics.bets, cfg.topics.wallet, h, discardLogger, watchdog, newSkippedCounter(), leaveTimeout)
	cut := &cutter{}
	var lost, assigned atomic.Int64
	events.options = []kgo.Opt{
		kgo.Dialer(cut.dial),
		kgo.SessionTimeout(6 * time.Second),
		kgo.HeartbeatInterval(time.Second),
		kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) { lost.Add(1) }),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) { assigned.Add(1) }),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		events.run(ctx)
	}()
	t.Cleanup(func() {
		cut.mend()
		cancel()
		<-done
	})

	var got []string
	receive := func(betID string) {
		t.Helper()
		standtest.Eventually(t, 30*time.Second, betID+" reaches the player", func() bool {
			for _, m := range drain(t, mine) {
				var event betEvent
				if err := json.Unmarshal(m.Data, &event); err != nil {
					t.Fatal(err)
				}
				got = append(got, event.BetID)
			}
			return slices.Contains(got, betID)
		})
	}
	standtest.Eventually(t, 30*time.Second, "the reader knows where it starts", events.isReady)
	kafka.raw(betRecord(t, cfg.topics.bets, owner, "before"))
	receive("before")

	cut.cutOff()
	kafka.raw(betRecord(t, cfg.topics.bets, owner, "during"))
	standtest.Eventually(t, 30*time.Second, "the reader takes its partitions as lost", func() bool { return lost.Load() > 0 })
	time.Sleep(6 * time.Second)
	cut.mend()
	receive("during")
	kafka.raw(betRecord(t, cfg.topics.bets, owner, "after"))
	receive("after")

	if lost.Load() == 0 || assigned.Load() < 2 {
		t.Fatalf("the group lost its partitions %d times and got them %d times, want it to lose them and get them again", lost.Load(), assigned.Load())
	}
	if want := []string{"before", "during", "after"}; !slices.Equal(got, want) {
		t.Errorf("the player got %v, want %v: nothing written during the cut lost, nothing before it again", got, want)
	}
}

// cutter dials Kafka for a client and can cut it off: its connections close,
// and no new one opens until it is mended.
type cutter struct {
	mu    sync.Mutex
	off   bool
	conns []net.Conn
}

func (c *cutter) dial(ctx context.Context, network, host string) (net.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.off {
		return nil, errors.New("cut off from Kafka")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, network, host)
	if err == nil {
		c.conns = append(c.conns, conn)
	}
	return conn, err
}

func (c *cutter) cutOff() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.off = true
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = nil
}

func (c *cutter) mend() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.off = false
}

// A message of Kafka the service cannot use is skipped and counted by topic
// and reason, with no dead-letter topic, and the next one is read; the
// groups of the readers commit nothing.
func TestAMessageThatIsNoEventIsSkippedAndCounted(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	owner := newPlayer()
	s := startService(t, cfg)
	s.waitReady(t)
	c := dial(t, s.url(ticketOf(t, owner, time.Now(), time.Hour)), nil)

	kafka.raw(&kgo.Record{Topic: cfg.topics.bets, Key: []byte(owner.id), Value: []byte("no header")})
	kafka.raw(&kgo.Record{Topic: cfg.topics.bets, Key: []byte(owner.id), Value: []byte{0xff, 0xff}, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(betAcceptedType)}}})
	kafka.publish(cfg.topics.wallet, owner.id, balanceChangedType, &walletv1.BalanceChanged{Envelope: envelope(owner.brand), Currency: "USD", Available: "1"})
	kafka.publish(cfg.topics.bets, owner.id, "pocketbook.bet.v1.SomethingNew", &betv1.BetAccepted{})
	kafka.raw(&kgo.Record{Topic: cfg.topics.line, Key: []byte("s1"), Value: []byte("no header")})
	kafka.publish(cfg.topics.bets, owner.id, betAcceptedType, &betv1.BetAccepted{Envelope: envelope(owner.brand), BetId: "after", PlayerId: owner.id})

	if m := c.next(30 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), `"bet_id":"after"`) {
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
	for _, topic := range []string{cfg.topics.line, cfg.topics.bets, cfg.topics.wallet} {
		if listed.Has(topic + kafkax.DLQSuffix) {
			t.Errorf("the topic %s%s exists: the service has no dead letters", topic, kafkax.DLQSuffix)
		}
	}
	// A group that commits does so at the latest when it is left, and the
	// client of a group commits only every few seconds: the groups are
	// looked at once the service has stopped and left them.
	_ = c.conn.CloseNow()
	if _, err := s.stop(); err != nil {
		t.Fatal(err)
	}
	groups, err := admin.ListGroups(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range groups.Groups() {
		if !strings.HasPrefix(group, lineGroupPrefix) && !strings.HasPrefix(group, eventsGroupPrefix) {
			continue
		}
		offsets, err := admin.FetchOffsets(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		if len(offsets) > 0 {
			t.Errorf("the group %s committed %v, want nothing", group, offsets)
		}
	}
}

// RM-0008 AC-05 (DEC-100090 p.4): a stop with clients connected closes each
// of them with 1001 and returns nil within REALTIME_SHUTDOWN_TIMEOUT. The
// clients answer at once, so the stop takes a moment of its 10 s; a client
// that does not answer is TestTheStopCutsAClientThatDoesNotAnswerItsClose.
func TestTheStopClosesEveryClientWith1001(t *testing.T) {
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

// DEC-100090 p.4: the 1001 of the clients does not wait for a handshake in
// flight. A client still sending its headers holds the server up to
// REALTIME_READ_HEADER_TIMEOUT, here 8 s, or until net/http gives up on it
// after 5 s; the clients connected are told 1001 at once all the same, well
// within 2 s.
func TestAHandshakeInItsHeadersDoesNotHoldUpThe1001(t *testing.T) {
	cfg := kafkaConfig(t)
	cfg.ReadHeaderTimeout = 8 * time.Second
	s := startService(t, cfg)
	s.waitReady(t)
	clients := connectClients(t, s, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	slow, err := (&net.Dialer{}).DialContext(ctx, "tcp", s.apiAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = slow.Close() })
	if _, err := slow.Write([]byte("GET /ws?ticket=x HTTP/1.1\r\nHost: " + s.apiAddr + "\r\n")); err != nil {
		t.Fatal(err)
	}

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

// connectClients connects n clients, each subscribed to live.
func connectClients(t *testing.T, s *service, n int) []*testClient {
	t.Helper()
	var clients []*testClient
	for range n {
		c := dial(t, s.url(ticketOf(t, newPlayer(), time.Now(), time.Hour)), nil)
		c.send(`{"id":1,"op":"subscribe","topics":["live"]}`)
		c.next(10 * time.Second)
		clients = append(clients, c)
	}
	return clients
}

// closeSeen is how a connection of a test ended, and when.
type closeSeen struct {
	code websocket.StatusCode
	at   time.Time
}

// watchCloses reads every client until its connection ends, and tells how.
func watchCloses(clients []*testClient) <-chan closeSeen {
	closes := make(chan closeSeen, len(clients))
	for _, c := range clients {
		go func() {
			for {
				if _, err := c.read(30 * time.Second); err != nil {
					closes <- closeSeen{code: websocket.CloseStatus(err), at: time.Now()}
					return
				}
			}
		}()
	}
	return closes
}

// RM-0008 AC-05 (DEC-100090 p.4): a client that never answers the close is
// told 1001 all the same, and its connection is cut by the time the service
// has stopped. Left to the library, it would stay open seconds longer, with
// the goroutines of the connection.
func TestTheStopCutsAClientThatDoesNotAnswerItsClose(t *testing.T) {
	cfg := kafkaConfig(t)
	cfg.ShutdownTimeout = minShutdownTimeout
	s := startService(t, cfg)
	s.waitReady(t)
	conn, reader := dialRaw(t, s.apiAddr, ticketOf(t, newPlayer(), time.Now(), time.Hour))
	standtest.Eventually(t, 10*time.Second, "the connection is open", func() bool { return strings.Contains(s.metrics(t), `realtime_connections{kind="player"} 1`) })

	if _, err := s.stop(); err != nil {
		t.Fatalf("the stop returned %v, want nil", err)
	}
	// The client reads only now: the close waits in its socket, and after
	// it the end of the connection, unless the service still holds it open.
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
// its connection: net/http reads the body after the answer, and the read
// has REALTIME_READ_HEADER_TIMEOUT, here 1 s, like the rest of the request.
// The connection is closed well within 5 s; without the deadline it stays
// open for good, and no limit of connections counts it.
func TestARefusedHandshakeWithABodyItNeverSendsEnds(t *testing.T) {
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

// A refused handshake ends its connection: the answer says Connection:
// close and the server closes it, rather than keeping it, and a goroutine,
// for a request that will not come.
func TestARefusedHandshakeClosesItsConnection(t *testing.T) {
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
// deadline of the request when it hands the connection over. With 1 s for
// a request, the connection still answers 3 s later.
func TestAConnectionOutlivesTheTimeOfItsHandshake(t *testing.T) {
	cfg := kafkaConfig(t)
	cfg.ReadHeaderTimeout = time.Second
	s := startService(t, cfg)
	s.waitReady(t)
	c := dial(t, s.url(ticketOf(t, newPlayer(), time.Now(), time.Hour)), nil)
	c.send(`{"id":1,"op":"subscribe","topics":["live"]}`)
	for range 2 {
		c.next(10 * time.Second)
	}
	time.Sleep(3 * time.Second)
	c.send(`{"id":2,"op":"ping"}`)
	if m := c.next(10 * time.Second); m.Type != "pong" || m.ID == nil || *m.ID != 2 {
		t.Errorf("%+v, want pong 2", m)
	}
}

// rawRequest sends text on a new TCP connection to addr.
func rawRequest(t *testing.T, addr, text string) (net.Conn, *bufio.Reader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

// closedWithin reads the connection until the server closes it, and tells
// whether it did within wait.
func closedWithin(t *testing.T, conn net.Conn, reader *bufio.Reader, wait time.Duration) bool {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(wait)); err != nil {
		t.Fatal(err)
	}
	_, err := io.Copy(io.Discard, reader)
	var timeout net.Error
	return !errors.As(err, &timeout) || !timeout.Timeout()
}

// dialRaw opens a WebSocket by hand on a plain TCP connection, which then
// reads nothing until the test does: a client that does not answer.
func dialRaw(t *testing.T, addr, signed string) (net.Conn, *bufio.Reader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	request := "GET /ws?ticket=" + signed + " HTTP/1.1\r\nHost: " + addr + "\r\n" +
		"Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the handshake got %d, want 101", response.StatusCode)
	}
	return conn, reader
}

// Every instance reads the whole line and every personal event with groups
// of its own (MEC-REALTIME): of two instances on the same topics, each is
// ready with the whole line, and an event reaches the connection of its
// player on each of them.
func TestEveryInstanceReadsTheWholeLineAndEveryEvent(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	event, market := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	kafka.lineState(cfg.topics.line, "s1", event, market, "1.85", 1)
	instances := []*service{startService(t, cfg), startService(t, cfg)}

	owner := newPlayer()
	var clients []*testClient
	for _, s := range instances {
		s.waitReady(t)
		c := dial(t, s.url(ticketOf(t, owner, time.Now(), time.Hour)), nil)
		c.send(`{"id":1,"op":"subscribe","topics":["event:` + event + `"]}`)
		if m := c.next(10 * time.Second); m.Type != "ack" {
			t.Fatalf("%+v, want ack", m)
		}
		if m := c.next(10 * time.Second); m.Type != "snapshot" || !strings.Contains(string(m.Data), `"selection_id":"s1","odds":"1.85"`) {
			t.Fatalf("%+v, want the snapshot of s1 at 1.85", m)
		}
		clients = append(clients, c)
	}

	kafka.publish(cfg.topics.bets, owner.id, betAcceptedType, &betv1.BetAccepted{Envelope: envelope(owner.brand), BetId: "b1", PlayerId: owner.id})
	for i, c := range clients {
		if m := c.next(30 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), `"bet_id":"b1"`) {
			t.Errorf("the connection to instance %d got %+v, want the event of b1", i+1, m)
		}
	}
}

// No ticket, no address that carries one and no amount reaches the log or
// a span: neither on a refused handshake, a connection, a close nor a
// message skipped.
func TestNoTicketAndNoAmountInTheLogsAndTraces(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	owner := newPlayer()
	recorder := tracetest.NewSpanRecorder()
	logs := &syncBuffer{}
	s := startServiceWith(t, cfg, obs.New(logs, sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))))
	s.waitReady(t)

	signed := ticketOf(t, owner, time.Now(), time.Hour)
	c := dial(t, s.url(signed), nil)
	expired := ticketOf(t, owner, time.Now().Add(-time.Minute), time.Hour)
	if got := refusal(t, s.url(expired), nil); got != http.StatusUnauthorized {
		t.Fatalf("an expired ticket: %d, want 401", got)
	}
	const available, held = "123.45", "67.89"
	kafka.publish(cfg.topics.wallet, owner.id, balanceChangedType, &walletv1.BalanceChanged{Envelope: envelope(owner.brand), PlayerId: owner.id, Currency: "USD", Available: available, Held: held})
	kafka.publish(cfg.topics.wallet, owner.id, balanceChangedType, &walletv1.BalanceChanged{Envelope: envelope(owner.brand), Available: available, Held: held})
	if m := c.next(30 * time.Second); m.Type != "event" || !strings.Contains(string(m.Data), available) {
		t.Fatalf("%+v, want the balance", m)
	}
	c.send(`{"id":1,"op":"withdraw","amount":"` + available + `"}`)
	if code := c.closedWith(10 * time.Second); code != websocket.StatusPolicyViolation {
		t.Fatalf("closed with %d, want 1008", code)
	}
	standtest.Eventually(t, 10*time.Second, "the close and the skipped message are logged", func() bool {
		return strings.Contains(logs.String(), `"msg":"connection closed"`) && strings.Contains(logs.String(), `"msg":"kafka message skipped"`)
	})
	if _, err := s.stop(); err != nil {
		t.Fatal(err)
	}

	var spans strings.Builder
	for _, span := range recorder.Ended() {
		spans.WriteString(span.Name())
		for _, attribute := range span.Attributes() {
			spans.WriteString(" " + string(attribute.Key) + "=" + attribute.Value.String())
		}
		spans.WriteString("\n")
	}
	if !strings.Contains(spans.String(), "GET /ws") {
		t.Fatalf("no span of a handshake: %s", spans.String())
	}
	for where, text := range map[string]string{"the log": logs.String(), "the spans": spans.String()} {
		for _, secret := range []string{signed, expired, signed[strings.LastIndex(signed, ".")+1:], "ticket=", available, held} {
			if strings.Contains(text, secret) {
				t.Errorf("%s holds %.40q: %s", where, secret, text)
			}
		}
	}
}
