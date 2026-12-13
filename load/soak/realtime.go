package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"
)

// realtime-service in a run (RM-0008, PR-100256). With bets, the harness
// starts it once BFF runs, and every player of the run keeps a connection
// to it with a ticket of BFF: subscribed to live, five events and five
// markets of the line; every topicChangeEvery a player swaps one topic for
// another, and every reconnectEvery it connects again with a new ticket and
// closes its old connection once the new one is subscribed. Two probes run
// beside them: a client that stops reading must be closed with 1013, and
// one that sends an unknown command with 1008. Twenty guests of the brand of
// the run read live with tickets of no player all along (DEC-100172) and
// must never get a personal event, though the players of their brand bet.
// At the end the clients go, the service must come back to no connection and
// to the goroutines it had before them, and then twenty clients connect
// again and the service is stopped under them: each must get 1001.
const (
	realtimeProcess = "realtime-service"
	// realtimeStartTimeout is how long the service may take to read its
	// line back and answer its first 200 on /healthz.
	realtimeStartTimeout = 30 * time.Second
	// The topics of a player besides live.
	playerEventTopics  = 5
	playerMarketTopics = 5
	topicChangeEvery   = 20 * time.Second
	reconnectEvery     = time.Minute
	// reconnectOverlap is how long the old connection of a player keeps
	// reading after the new one is subscribed: what the hub put in its
	// queue before the new one came in is written by then.
	reconnectOverlap = time.Second
	slowProbeEvery   = 30 * time.Second
	badProbeEvery    = 5 * time.Second
	// guestClients is how many guests read the line beside the players.
	guestClients = 20
	// eventGrace is how long a personal event may take to reach the
	// player: a player without a connection within that time after its bet
	// was sent does not have to get the event of the bet.
	eventGrace = 5 * time.Second
	// realtimeDrain is how long after the load the events of the last bets
	// are waited for on the connections.
	realtimeDrain = 10 * time.Second
	// connectionsWait is how long the service has to come back to no
	// connection once the clients have gone.
	connectionsWait = 10 * time.Second
	// shutdownClients is how many clients the stop of the service closes
	// with 1001 at the end of a run.
	shutdownClients = 20
	// sessionSlack is how early a close 1000 may come before the end of the
	// session the ticket names and still be the end of that session: the
	// clocks are one, the timer of the service is not exact.
	sessionSlack = 2 * time.Second
	// probeTopics is how many topics the slow probe subscribes to: as many
	// as fit in one message of 4 KB.
	probeTopics = 80
	// A round of the slow probe asks for its topics again and again without
	// reading: probeBurst commands at once, then probePaced more at
	// probeCommandRate a second, which keeps within the 20 commands at once
	// and the 10 a second the service takes (REALTIME_COMMAND_BURST and
	// REALTIME_COMMANDS_PER_SECOND of .env.example). Half of them are
	// subscriptions, each a snapshot of every topic: some 1.5 MB in all
	// with the line of the stand, far above what the sockets hold (see
	// probeSegment), so the queue of 256 messages fills. The round lasts
	// 2.5 s: a write of the service waits for the client no longer, well
	// within its 5 s, and the close comes as 1013 and not as a write that
	// timed out. A round that did not fill the queue is followed by another,
	// probeRounds in all, probeRefill after the reading, when the bucket of
	// the commands is full again.
	probeRounds      = 3
	probeBurst       = 18
	probePaced       = 20
	probeCommandRate = 8
	probeRefill      = 2 * time.Second
	// probeQuiet is how long the slow probe waits for the next message once
	// it reads again before it decides that the round did not overflow the
	// queue.
	probeQuiet = time.Second
	// smallReceiveBuffer and probeSegment make the socket of the slow probe
	// hold little, so that its queue in the service fills before the
	// buffers of the sockets have taken everything it asked for. Linux
	// sizes the send buffer of the service by the segment of the peer: on
	// the loopback, with segments of 64 KB, it held 1.6 MB for a client that
	// had stopped reading, and the queue of the probe never filled on the
	// runner of CI; with segments of 1 KB it holds about 50 KB. macOS holds
	// about 600 KB with the small receive buffer alone.
	smallReceiveBuffer = 4 << 10
	probeSegment       = 1 << 10
)

// realtimeRun is realtime-service in a run and its clients.
type realtimeRun struct {
	child      *child
	log        string
	wsURL      string
	metricsURL string
	started    time.Time
	// restore is how long the service took to read its line back and
	// answer 200 on /healthz.
	restore time.Duration
	// baseline is go_goroutines of the service before the first client.
	baseline float64

	tickets *ticketDesk
	line    *lineWatch
	tally   *realtimeTally
	players map[string]*rtPlayer
	// guests are the connections of the guests of the brand of the run.
	guests []*rtGuest
	// probe is the user the probes take their tickets as.
	probe string

	stopScenario context.CancelFunc
	scenarioDone chan struct{}

	// What the end of the run found: the connections and the goroutines
	// once the clients had gone, and the stop of the service.
	connectionsEnd float64
	goroutinesEnd  float64
	shutdown       time.Duration
	failures       []string
}

// ticketDesk gives the users of the run their tickets through BFF, as a
// client takes one.
type ticketDesk struct {
	url    string
	client *http.Client
	realm  *realm
}

// ticket returns a ticket of the user and the end of the session it names.
func (d *ticketDesk) ticket(ctx context.Context, user string) (string, time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url+"/realtime/ticket", nil)
	if err != nil {
		return "", time.Time{}, err
	}
	request.Header.Set("Authorization", "Bearer "+d.realm.accessToken(user))
	response, err := d.client.Do(request)
	if err != nil {
		return "", time.Time{}, withoutURL(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	if err != nil {
		return "", time.Time{}, err
	}
	if response.StatusCode != http.StatusOK {
		return "", time.Time{}, fmt.Errorf("POST /realtime/ticket: status %d", response.StatusCode)
	}
	var answer struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return "", time.Time{}, fmt.Errorf("the answer of POST /realtime/ticket: %w", err)
	}
	end, err := sessionEnd(answer.Ticket)
	if err != nil {
		return "", time.Time{}, err
	}
	return answer.Ticket, end, nil
}

// guestTicket returns a ticket of a guest of the brand: POST
// /realtime/guest-ticket of BFF, which takes no token.
func (d *ticketDesk) guestTicket(ctx context.Context, brand string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	body, err := json.Marshal(map[string]string{"brand_id": brand})
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url+"/realtime/guest-ticket", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	response, err := d.client.Do(request)
	if err != nil {
		return "", withoutURL(err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	if err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("POST /realtime/guest-ticket: status %d", response.StatusCode)
	}
	var issued struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(answer, &issued); err != nil {
		return "", fmt.Errorf("the answer of POST /realtime/guest-ticket: %w", err)
	}
	return issued.Ticket, nil
}

// sessionEnd reads session_exp out of the payload of a ticket of BFF: v1, the
// payload as base64url JSON, the signature.
func sessionEnd(signed string) (time.Time, error) {
	parts := strings.Split(signed, ".")
	if len(parts) != 3 {
		return time.Time{}, errors.New("a ticket that is not three parts")
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, errors.New("a ticket whose payload is not base64url")
	}
	var payload struct {
		SessionExp int64 `json:"session_exp"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.SessionExp == 0 {
		return time.Time{}, errors.New("a ticket without session_exp")
	}
	return time.UnixMilli(payload.SessionExp), nil
}

// withoutURL drops the address from an error of the HTTP client: the address
// of a WebSocket carries its ticket, which no line of the harness writes.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("%s: %w", urlErr.Op, urlErr.Err)
	}
	return err
}

// realtimeEnv is the environment of realtime-service: that of the harness
// without any secret but the key of the tickets, with its own variables set.
func realtimeEnv(cfg config) []string {
	return append(withoutVariables(os.Environ(), secretVariables...),
		"REALTIME_HTTP_ADDR="+cfg.RealtimeAddr,
		"REALTIME_ADMIN_ADDR="+cfg.RealtimeAdminAddr,
		"REALTIME_KAFKA_BROKERS="+cfg.KafkaBroker,
		"REALTIME_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		"REALTIME_ALLOWED_ORIGINS="+cfg.RealtimeOrigins,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		ticketKeyVariable+"="+cfg.TicketKey,
	)
}

// startRealtime starts realtime-service, waits for it to read its line back,
// notes its goroutines, and connects every player of the run. From then on
// the samples of the chain read it too. On an error nothing of it is left
// running.
func startRealtime(ctx context.Context, cfg config, client *http.Client, base string, bets *betRun, chain *chainRun, players []string, probe string, logger *log.Logger) (started *realtimeRun, err error) {
	wsBase, err := localURL(cfg.RealtimeAddr)
	if err != nil {
		return nil, err
	}
	adminURL, err := localURL(cfg.RealtimeAdminAddr)
	if err != nil {
		return nil, err
	}
	rt := &realtimeRun{
		log:        base + "-realtime.log",
		wsURL:      "ws" + strings.TrimPrefix(wsBase, "http") + "/ws",
		metricsURL: adminURL + "/metrics",
		tickets:    &ticketDesk{url: bets.bffURL, client: bets.bffClient, realm: bets.realm},
		line:       chain.watch,
		tally:      newRealtimeTally(),
		players:    map[string]*rtPlayer{},
		probe:      probe,
	}
	defer func() {
		if err != nil {
			rt.halt()
		}
	}()
	if answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, fmt.Errorf("something already answers at %s: stop the realtime-service running there", adminURL)
	}
	rt.started = time.Now()
	if rt.child, err = startChild(rt.log, stopGrace, realtimeEnv(cfg), cfg.RealtimePath); err != nil {
		return nil, err
	}
	if err := waitReady(ctx, client, rt.child, realtimeProcess, adminURL+"/healthz", realtimeStartTimeout); err != nil {
		return nil, fmt.Errorf("%w; its log is %s", err, rt.log)
	}
	rt.restore = time.Since(rt.started)
	state, err := scrapeRealtime(ctx, client, rt.metricsURL)
	if err != nil {
		return nil, fmt.Errorf("realtime-service: %w", err)
	}
	rt.baseline = state.Goroutines
	logger.Printf("realtime-service is up on %s after %s with %s goroutines, its log is %s",
		cfg.RealtimeAddr, rt.restore.Round(time.Millisecond), number(rt.baseline), rt.log)

	for _, id := range players {
		rt.players[id] = &rtPlayer{id: id, rt: rt, conns: map[*rtConn]struct{}{}}
	}
	var group sync.WaitGroup
	var first error
	var mu sync.Mutex
	for _, p := range rt.players {
		group.Go(func() {
			if _, err := p.connect(ctx); err != nil {
				mu.Lock()
				first = errors.Join(first, err)
				mu.Unlock()
			}
		})
	}
	group.Wait()
	if first != nil {
		return nil, fmt.Errorf("connect the players to realtime-service: %w; its log is %s", first, rt.log)
	}
	for range guestClients {
		g, err := connectGuest(ctx, rt, bets.realm.brand)
		if err != nil {
			return nil, fmt.Errorf("connect a guest to realtime-service: %w; its log is %s", err, rt.log)
		}
		rt.guests = append(rt.guests, g)
	}
	chain.realtimeMetricsURL = rt.metricsURL
	logger.Printf("%d players and %d guests are connected to realtime-service", len(rt.players), len(rt.guests))
	return rt, nil
}

// rtGuest is the connection of a guest: subscribed to live, it counts
// every personal event it gets, which must be none.
type rtGuest struct {
	conn *websocket.Conn
	done chan struct{}
}

// connectGuest takes a ticket of a guest of the brand, connects, subscribes
// to live and reads until the connection ends.
func connectGuest(ctx context.Context, rt *realtimeRun, brand string) (*rtGuest, error) {
	signed, err := rt.tickets.guestTicket(ctx, brand)
	if err != nil {
		return nil, err
	}
	conn, err := dialRealtime(ctx, rt.wsURL, signed, false)
	if err != nil {
		return nil, err
	}
	if err := write(ctx, conn, `{"id":1,"op":"subscribe","topics":["live"]}`); err != nil {
		_ = conn.CloseNow()
		return nil, err
	}
	g := &rtGuest{conn: conn, done: make(chan struct{})}
	go func() {
		defer close(g.done)
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			var m serverMessage
			if json.Unmarshal(data, &m) == nil && m.Type == "event" {
				rt.tally.guestEvent()
			}
		}
	}()
	return g, nil
}

// run plays the scenario of the players and the probes until stop.
func (rt *realtimeRun) run() {
	var ctx context.Context
	ctx, rt.stopScenario = context.WithCancel(context.Background())
	rt.scenarioDone = make(chan struct{})
	go func() {
		defer close(rt.scenarioDone)
		var group sync.WaitGroup
		for _, p := range rt.players {
			group.Go(func() { p.run(ctx) })
		}
		group.Go(func() { rt.probeEvery(ctx, badProbeEvery, rt.badCommandProbe) })
		group.Go(func() { rt.probeEvery(ctx, slowProbeEvery, rt.slowProbe) })
		group.Wait()
	}()
}

// stop ends the scenario: no topic changes, no reconnection and no probe
// any more. The connections stay and go on reading.
func (rt *realtimeRun) stop() {
	if rt.stopScenario != nil {
		rt.stopScenario()
		<-rt.scenarioDone
		rt.stopScenario = nil
	}
}

// drain waits until every bet event the players have to get has come, or
// realtimeDrain has passed.
func (rt *realtimeRun) drain(ctx context.Context, accepted map[string]acceptedBet) {
	_ = until(ctx, realtimeDrain, func() bool {
		expected, missed, _ := rt.tally.missedEvents(accepted, rt.players)
		return expected > 0 && missed == 0
	}, func() error { return nil })
}

// finish ends the clients and stops the service: every connection of the
// players closes, the service must come back to no connection and to the
// goroutines it had before them; then shutdownClients clients connect and the
// service is stopped with SIGTERM, which must close each of them with 1001.
// It is called once the line has emptied.
func (rt *realtimeRun) finish(ctx context.Context, client *http.Client, logger *log.Logger) {
	rt.stop()
	fail := func(format string, args ...any) {
		rt.failures = append(rt.failures, fmt.Sprintf(format, args...))
	}
	var group sync.WaitGroup
	for _, p := range rt.players {
		group.Go(p.closeAll)
	}
	for _, g := range rt.guests {
		group.Go(func() {
			_ = g.conn.Close(websocket.StatusNormalClosure, "")
			<-g.done
		})
	}
	group.Wait()

	var state realtimeScraped
	var readErr error
	err := until(ctx, connectionsWait, func() bool {
		state, readErr = scrapeRealtime(ctx, client, rt.metricsURL)
		return readErr == nil && state.Connections == 0
	}, func() error { return nil })
	if errors.Is(err, errInterrupted) {
		return
	}
	if readErr != nil {
		fail("realtime-service: the end of its connections could not be read: %v", readErr)
		return
	}
	rt.connectionsEnd, rt.goroutinesEnd = state.Connections, state.Goroutines
	logger.Printf("the clients have gone: realtime-service has %s connections and %s goroutines, %s before the clients",
		number(state.Connections), number(state.Goroutines), number(rt.baseline))

	var last []*rtConn
	for _, p := range rt.players {
		if len(last) == shutdownClients {
			break
		}
		c, err := p.connect(ctx)
		if err != nil {
			fail("realtime-service: a client of its stop did not connect: %v", err)
			continue
		}
		c.mu.Lock()
		c.stopping = true
		c.mu.Unlock()
		last = append(last, c)
	}
	stopped := time.Now()
	rt.child.halt()
	rt.shutdown = time.Since(stopped)
	if code := rt.child.exitCode(); code != 0 {
		fail("realtime-service did not stop cleanly with clients connected: %s; its log is %s", rt.child.ending(), rt.log)
	}
	away := 0
	for _, c := range last {
		select {
		case <-c.ended:
		case <-time.After(hangAfter):
		}
		c.mu.Lock()
		if c.endCode == websocket.StatusGoingAway {
			away++
		}
		c.mu.Unlock()
	}
	if away != len(last) || len(last) != shutdownClients {
		fail("realtime-service closed %d of the %d clients of its stop with 1001, want all %d", away, len(last), shutdownClients)
	}
	logger.Printf("realtime-service stopped in %s and closed %d clients with 1001", rt.shutdown.Round(time.Millisecond), away)
}

// halt stops the service if it still runs and cuts every client.
func (rt *realtimeRun) halt() {
	rt.stop()
	for _, p := range rt.players {
		p.cut()
	}
	for _, g := range rt.guests {
		_ = g.conn.CloseNow()
	}
	if rt.child != nil {
		rt.child.halt()
	}
}

// probeEvery runs a probe at once and then every period until ctx is done.
func (rt *realtimeRun) probeEvery(ctx context.Context, period time.Duration, probe func(context.Context)) {
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		probe(ctx)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// badCommandProbe connects and sends a command the service does not have:
// the connection must be closed with 1008.
func (rt *realtimeRun) badCommandProbe(ctx context.Context) {
	conn, err := rt.dialProbe(ctx, false)
	if err != nil {
		rt.tally.probe(ctx, "unknown command", err)
		return
	}
	defer func() { _ = conn.CloseNow() }()
	if err := write(ctx, conn, `{"id":1,"op":"bet","topics":["live"]}`); err != nil {
		rt.tally.probe(ctx, "unknown command", err)
		return
	}
	code, closed := readUntilClosed(ctx, conn, hangAfter)
	switch {
	case !closed:
		rt.tally.probe(ctx, "unknown command", fmt.Errorf("not closed within %s", hangAfter))
	case code != websocket.StatusPolicyViolation:
		rt.tally.probe(ctx, "unknown command", fmt.Errorf("closed with %d, want 1008", code))
	default:
		rt.tally.probed(&rt.tally.badCommands)
	}
}

// slowProbe connects with a small receive buffer, subscribes to the topics
// with the largest snapshots, and then stops reading while it asks for them
// again and again: its queue in the service fills, and the service must
// close it with 1013. It reads again within the time a write of the service
// has, so that the close reaches it. A round in which the buffers of the
// sockets took everything is followed by another.
func (rt *realtimeRun) slowProbe(ctx context.Context) {
	conn, err := rt.dialProbe(ctx, true)
	if err != nil {
		rt.tally.probe(ctx, "slow client", err)
		return
	}
	defer func() { _ = conn.CloseNow() }()
	topics := rt.line.probeTopics(probeTopics)
	if len(topics) == 0 {
		rt.tally.probe(ctx, "slow client", errors.New("the line has no topic to subscribe to"))
		return
	}
	list, err := json.Marshal(topics)
	if err != nil {
		rt.tally.probe(ctx, "slow client", err)
		return
	}
	subscribe := `{"id":1,"op":"subscribe","topics":` + string(list) + `}`
	unsubscribe := `{"id":2,"op":"unsubscribe","topics":` + string(list) + `}`
	if err := write(ctx, conn, subscribe); err != nil {
		rt.tally.probe(ctx, "slow client", err)
		return
	}
	for round := range probeRounds {
		if round > 0 && !sleep(ctx, probeRefill) {
			return
		}
		started := time.Now()
		for i, at := range probeSchedule() {
			if !sleep(ctx, time.Until(started.Add(at))) {
				return
			}
			command := subscribe
			if i%2 == 0 {
				command = unsubscribe
			}
			if err := write(ctx, conn, command); err != nil {
				break
			}
		}
		code, closed := readUntilQuiet(ctx, conn, probeQuiet, 3*hangAfter)
		if !closed {
			continue
		}
		if code != websocket.StatusTryAgainLater {
			rt.tally.probe(ctx, "slow client", fmt.Errorf("closed with %d, want 1013", code))
			return
		}
		rt.tally.probed(&rt.tally.slowClients)
		return
	}
	rt.tally.probe(ctx, "slow client", fmt.Errorf("not closed after %d rounds of %d commands without reading", probeRounds, probeBurst+probePaced))
}

// probeSchedule is when the commands of a round of the slow probe go, from
// its start: probeBurst at once, then probePaced at probeCommandRate a
// second.
func probeSchedule() []time.Duration {
	schedule := make([]time.Duration, 0, probeBurst+probePaced)
	for range probeBurst {
		schedule = append(schedule, 0)
	}
	for i := 1; i <= probePaced; i++ {
		schedule = append(schedule, time.Duration(i)*time.Second/probeCommandRate)
	}
	return schedule
}

// dialProbe connects as the probe user; small asks for the small receive
// buffer of the slow probe.
func (rt *realtimeRun) dialProbe(ctx context.Context, small bool) (*websocket.Conn, error) {
	signed, _, err := rt.tickets.ticket(ctx, rt.probe)
	if err != nil {
		return nil, err
	}
	return dialRealtime(ctx, rt.wsURL, signed, small)
}

// dialRealtime opens a connection with the ticket. The address carries the
// ticket and is never part of an error.
func dialRealtime(ctx context.Context, wsURL, signed string, small bool) (*websocket.Conn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	dialer := &net.Dialer{}
	if small {
		dialer.Control = smallSocket
	}
	// A transport of its own for every connection: it is handed over to the
	// WebSocket and closed with it.
	client := &http.Client{Transport: &http.Transport{DialContext: dialer.DialContext}}
	conn, response, err := websocket.Dial(dialCtx, wsURL+"?ticket="+url.QueryEscape(signed), &websocket.DialOptions{HTTPClient: client})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		if response != nil {
			return nil, fmt.Errorf("the handshake was answered %d", response.StatusCode)
		}
		return nil, fmt.Errorf("dial realtime-service: %w", withoutURL(errors.Unwrap(err)))
	}
	conn.SetReadLimit(maxAnswerBytes)
	return conn, nil
}

// smallSocket gives the socket of the slow probe its small receive buffer
// and, on Linux, its small segments, before it connects. macOS refuses a
// segment set before the connection, and holds little without it.
func smallSocket(_, _ string, raw syscall.RawConn) error {
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, smallReceiveBuffer)
		if setErr == nil && runtime.GOOS == "linux" {
			setErr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, probeSegment)
		}
	}); err != nil {
		return err
	}
	return setErr
}

func write(ctx context.Context, conn *websocket.Conn, text string) error {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, []byte(text))
}

// readUntilClosed reads until the connection closes and returns its code;
// closed is false when it stays open for wait.
func readUntilClosed(ctx context.Context, conn *websocket.Conn, wait time.Duration) (websocket.StatusCode, bool) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	for {
		if _, _, err := conn.Read(ctx); err != nil {
			if ctx.Err() != nil {
				return 0, false
			}
			return websocket.CloseStatus(err), true
		}
	}
}

// readUntilQuiet reads until the connection closes, or no message comes for
// quiet, or limit passes.
func readUntilQuiet(ctx context.Context, conn *websocket.Conn, quiet, limit time.Duration) (websocket.StatusCode, bool) {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		readCtx, cancel := context.WithTimeout(ctx, quiet)
		_, _, err := conn.Read(readCtx)
		quietPassed := readCtx.Err() != nil
		cancel()
		if err == nil {
			continue
		}
		if quietPassed {
			return 0, false
		}
		return websocket.CloseStatus(err), true
	}
	return 0, false
}

// rtPlayer is a player of the run and its connections: one, or two while it
// connects again.
type rtPlayer struct {
	id string
	rt *realtimeRun

	mu    sync.Mutex
	conns map[*rtConn]struct{}
	// ready counts the connections that have their first ack; since is when
	// the first of them had it, gapFrom when the last one went.
	ready   int
	since   time.Time
	gapFrom time.Time
	gaps    []window
}

// run plays the scenario of the player until ctx is done: a topic swapped
// every topicChangeEvery, a new connection every reconnectEvery, the first
// of each at a moment of its own so that the players do not all come at
// once, and a new connection whenever the service closed the one there was.
func (p *rtPlayer) run(ctx context.Context) {
	current := p.current()
	change := time.NewTimer(rand.N(topicChangeEvery))
	defer change.Stop()
	reconnect := time.NewTimer(rand.N(reconnectEvery))
	defer reconnect.Stop()
	for {
		ended := closedChannel
		if current != nil {
			ended = current.ended
		}
		select {
		case <-ctx.Done():
			return
		case <-ended:
			next, err := p.connect(ctx)
			if err != nil {
				if !sleep(ctx, time.Second) {
					return
				}
				continue
			}
			current = next
		case <-change.C:
			current.swapTopic(ctx)
			change.Reset(topicChangeEvery)
		case <-reconnect.C:
			next, err := p.connect(ctx)
			if err == nil {
				if !sleep(ctx, reconnectOverlap) {
					return
				}
				current.close()
				current = next
			}
			reconnect.Reset(reconnectEvery)
		}
	}
}

// closedChannel stands for the end of a connection a player does not have.
var closedChannel = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// current is the newest connection of the player.
func (p *rtPlayer) current() *rtConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	var newest *rtConn
	for c := range p.conns {
		if newest == nil || c.opened.After(newest.opened) {
			newest = c
		}
	}
	return newest
}

// connect takes a ticket, connects and subscribes to live, playerEventTopics
// events and playerMarketTopics markets, and returns once the subscription
// is answered. A connection that cannot be made counts as an unexpected
// close.
func (p *rtPlayer) connect(ctx context.Context) (*rtConn, error) {
	signed, end, err := p.rt.tickets.ticket(ctx, p.id)
	if err == nil {
		var conn *websocket.Conn
		if conn, err = dialRealtime(ctx, p.rt.wsURL, signed, false); err == nil {
			c := newRTConn(p, conn, end)
			go c.read()
			topics := append([]string{"live"}, p.rt.line.someTopics(playerEventTopics, playerMarketTopics)...)
			if err = c.subscribe(ctx, topics); err == nil {
				select {
				case <-c.readyCh:
					return c, nil
				case <-c.ended:
					err = errors.New("the connection ended before its subscription was answered")
				case <-time.After(hangAfter):
					err = fmt.Errorf("the subscription was not answered within %s", hangAfter)
				case <-ctx.Done():
					c.cut()
					return nil, errInterrupted
				}
			}
			c.cut()
		}
	}
	if ctx.Err() != nil {
		return nil, errInterrupted
	}
	p.rt.tally.unexpectedClose(fmt.Sprintf("%s: a player could not connect: %v", stamp(), err))
	return nil, err
}

// closeAll closes every connection of the player with 1000, as a client that
// leaves does, and waits for them to end.
func (p *rtPlayer) closeAll() {
	p.mu.Lock()
	conns := make([]*rtConn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	for _, c := range conns {
		c.close()
	}
}

// cut drops every connection of the player without a close handshake.
func (p *rtPlayer) cut() {
	p.mu.Lock()
	conns := make([]*rtConn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	for _, c := range conns {
		c.cut()
	}
}

// noteReady and noteGone keep the times the player had no connection to get
// its events on.
func (p *rtPlayer) noteReady(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ready++
	if p.since.IsZero() {
		p.since = now
	}
	if p.ready == 1 && !p.gapFrom.IsZero() {
		p.gaps = append(p.gaps, window{from: p.gapFrom, to: now})
		p.gapFrom = time.Time{}
	}
}

func (p *rtPlayer) noteGone(c *rtConn, wasReady bool, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, c)
	if !wasReady {
		return
	}
	p.ready--
	if p.ready == 0 {
		p.gapFrom = now
	}
}

// expects tells whether the player had to get the event of a bet sent at
// sent: it had a connection from before then, and kept one for eventGrace.
func (p *rtPlayer) expects(sent time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.since.IsZero() || !p.since.Before(sent) {
		return false
	}
	excused := window{from: sent, to: sent.Add(eventGrace)}
	for _, gap := range p.gaps {
		if gap.from.Before(excused.to) && gap.to.After(excused.from) {
			return false
		}
	}
	return p.gapFrom.IsZero() || !p.gapFrom.Before(excused.to)
}

// rtConn is one connection of a player and what it was asked and answered.
type rtConn struct {
	player     *rtPlayer
	conn       *websocket.Conn
	sessionEnd time.Time
	opened     time.Time
	readyCh    chan struct{}
	ended      chan struct{}

	mu      sync.Mutex
	nextID  int64
	pending map[int64]pendingCommand
	topics  map[string]*topicSeq
	ready   bool
	// closing is set when the harness closes the connection, stopping when
	// the stop of the service is to close it; endCode is the code it ended
	// with.
	closing  bool
	stopping bool
	endCode  websocket.StatusCode
}

// pendingCommand is a subscription or an unsubscription waiting for its ack.
type pendingCommand struct {
	unsubscribe bool
	topics      []string
}

// topicSeq is a topic of a connection: whether its snapshot came, the last
// seq, and whether it is being left.
type topicSeq struct {
	snapshot bool
	seq      int64
	leaving  bool
}

func newRTConn(p *rtPlayer, conn *websocket.Conn, sessionEnd time.Time) *rtConn {
	c := &rtConn{
		player: p, conn: conn, sessionEnd: sessionEnd, opened: time.Now(),
		readyCh: make(chan struct{}), ended: make(chan struct{}),
		pending: map[int64]pendingCommand{}, topics: map[string]*topicSeq{},
	}
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
	return c
}

func (c *rtConn) subscribe(ctx context.Context, topics []string) error {
	return c.send(ctx, false, topics)
}

// swapTopic leaves one of the topics of events and markets and subscribes to
// another one of the line.
func (c *rtConn) swapTopic(ctx context.Context) {
	if c == nil {
		return
	}
	c.mu.Lock()
	var leave string
	for topic, state := range c.topics {
		if topic != "live" && !state.leaving {
			leave = topic
			break
		}
	}
	c.mu.Unlock()
	if leave == "" {
		return
	}
	events, markets := 1, 0
	if strings.HasPrefix(leave, "market:") {
		events, markets = 0, 1
	}
	if err := c.send(ctx, true, []string{leave}); err != nil {
		return
	}
	_ = c.send(ctx, false, c.player.rt.line.someTopics(events, markets))
}

// send sends a subscription, or an unsubscription, of the topics and notes
// it. A topic of a subscription that the connection has already is left out.
func (c *rtConn) send(ctx context.Context, unsubscribe bool, topics []string) error {
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	var named []string
	for _, topic := range topics {
		state, has := c.topics[topic]
		switch {
		case unsubscribe && has:
			state.leaving = true
			named = append(named, topic)
		case !unsubscribe && !has:
			c.topics[topic] = &topicSeq{}
			named = append(named, topic)
		}
	}
	c.pending[id] = pendingCommand{unsubscribe: unsubscribe, topics: named}
	c.mu.Unlock()
	op := "subscribe"
	if unsubscribe {
		op = "unsubscribe"
	}
	message, err := json.Marshal(map[string]any{"id": id, "op": op, "topics": named})
	if err != nil {
		return err
	}
	return write(ctx, c.conn, string(message))
}

// serverMessage is a message of the service as the harness reads it.
type serverMessage struct {
	ID    *int64          `json:"id"`
	Type  string          `json:"type"`
	Code  string          `json:"code"`
	Topic string          `json:"topic"`
	Seq   int64           `json:"seq"`
	Data  json.RawMessage `json:"data"`
}

// read reads the connection until it ends, checks every message against
// what was asked, and notes the deltas and the events.
func (c *rtConn) read() {
	defer close(c.ended)
	tally := c.player.rt.tally
	for {
		_, data, err := c.conn.Read(context.Background())
		now := time.Now()
		if err != nil {
			c.end(websocket.CloseStatus(err), err, now)
			return
		}
		var m serverMessage
		if err := json.Unmarshal(data, &m); err != nil {
			tally.violation(fmt.Sprintf("%s: a message that is no JSON", stamp()))
			continue
		}
		switch m.Type {
		case "ack":
			c.acked(m, now)
		case "snapshot", "delta":
			c.topicMessage(m, now)
		case "event":
			var event struct {
				Kind   string `json:"kind"`
				BetID  string `json:"bet_id"`
				Status string `json:"status"`
			}
			if json.Unmarshal(m.Data, &event) == nil && event.Kind == "bet" && event.Status == "accepted" {
				tally.event(event.BetID, now)
			}
		case "error":
			tally.violation(fmt.Sprintf("%s: a player got the error %s", stamp(), m.Code))
		}
	}
}

func (c *rtConn) acked(m serverMessage, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m.ID == nil {
		return
	}
	command, found := c.pending[*m.ID]
	delete(c.pending, *m.ID)
	if found && command.unsubscribe {
		for _, topic := range command.topics {
			delete(c.topics, topic)
		}
	}
	if !c.ready {
		c.ready = true
		close(c.readyCh)
		c.player.noteReady(now)
	}
}

// topicMessage checks a snapshot or a delta against the subscription: a
// snapshot comes once for a topic asked for, a delta after it with a larger
// seq; a delta of a topic being left is passed by.
func (c *rtConn) topicMessage(m serverMessage, now time.Time) {
	tally := c.player.rt.tally
	c.mu.Lock()
	state := c.topics[m.Topic]
	var problem string
	switch {
	case state == nil:
		problem = fmt.Sprintf("a %s of %s, a topic not subscribed to", m.Type, m.Topic)
	case m.Type == "snapshot" && state.snapshot:
		problem = "a second snapshot of " + m.Topic
	case m.Type == "snapshot":
		state.snapshot, state.seq = true, m.Seq
	case state.leaving:
	case !state.snapshot:
		problem = "a delta of " + m.Topic + " before its snapshot"
	case m.Seq <= state.seq:
		problem = fmt.Sprintf("a delta of %s with seq %d after %d", m.Topic, m.Seq, state.seq)
	default:
		state.seq = m.Seq
	}
	c.mu.Unlock()
	if problem != "" {
		tally.violation(stamp() + ": " + problem)
		return
	}
	if m.Type != "delta" || m.Topic == "live" {
		return
	}
	var delta struct {
		Selections []struct {
			SelectionID string `json:"selection_id"`
			Version     int64  `json:"version"`
			Removed     bool   `json:"removed"`
		} `json:"selections"`
	}
	if json.Unmarshal(m.Data, &delta) != nil {
		tally.violation(stamp() + ": a delta whose data is not selections")
		return
	}
	for _, s := range delta.Selections {
		if !s.Removed {
			tally.delta(s.SelectionID, s.Version, now)
		}
	}
}

// end notes how the connection ended: an end the harness asked for, the
// end of its session or the stop of the service is expected, any other one
// is not.
func (c *rtConn) end(code websocket.StatusCode, err error, now time.Time) {
	c.mu.Lock()
	c.endCode = code
	closing, stopping, wasReady := c.closing, c.stopping, c.ready
	c.mu.Unlock()
	c.player.noteGone(c, wasReady, now)
	switch {
	case closing:
	case stopping && code == websocket.StatusGoingAway:
	case code == websocket.StatusNormalClosure && !now.Before(c.sessionEnd.Add(-sessionSlack)):
	default:
		c.player.rt.tally.unexpectedClose(fmt.Sprintf("%s: a connection of a player ended with %d: %v", stamp(), code, withoutURL(err)))
	}
}

// close closes the connection with 1000 and waits for its end.
func (c *rtConn) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	_ = c.conn.Close(websocket.StatusNormalClosure, "")
	<-c.ended
}

// cut drops the connection and waits for its end.
func (c *rtConn) cut() {
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	_ = c.conn.CloseNow()
	<-c.ended
}

// realtimeTally is what the clients and the probes of a run came to.
type realtimeTally struct {
	mu sync.Mutex
	// deltas are the selections the deltas carried, with the moment they
	// came; their latency is counted at the end against the timestamps of
	// line.odds.
	deltas []deltaSeen
	// events has, by bet, the moment the first event of its acceptance
	// came to a connection of its player.
	events          map[string]time.Time
	violations      int
	firstViolation  string
	unexpected      int
	firstUnexpected string
	slowClients     int
	badCommands     int
	// guestEvents counts the personal events a guest got.
	guestEvents      int
	probeProblems    int
	firstProbeReport string
}

type deltaSeen struct {
	selection string
	version   int64
	at        time.Time
}

func newRealtimeTally() *realtimeTally {
	return &realtimeTally{events: map[string]time.Time{}}
}

func (t *realtimeTally) delta(selection string, version int64, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.deltas = append(t.deltas, deltaSeen{selection: selection, version: version, at: at})
}

func (t *realtimeTally) event(betID string, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, seen := t.events[betID]; !seen {
		t.events[betID] = at
	}
}

func (t *realtimeTally) guestEvent() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.guestEvents++
}

func (t *realtimeTally) violation(what string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.violations++
	if t.firstViolation == "" {
		t.firstViolation = what
	}
}

func (t *realtimeTally) unexpectedClose(what string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.unexpected++
	if t.firstUnexpected == "" {
		t.firstUnexpected = what
	}
}

// probe notes a probe that did not get its close; one cut short by the end
// of the scenario is not a problem.
func (t *realtimeTally) probe(ctx context.Context, which string, err error) {
	if ctx.Err() != nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.probeProblems++
	if t.firstProbeReport == "" {
		t.firstProbeReport = fmt.Sprintf("%s: the probe of the %s: %v", stamp(), which, err)
	}
}

func (t *realtimeTally) probed(counter *int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	*counter++
}

// missedEvents counts the accepted bets whose player had to get their event,
// and of those the ones whose event never came; excused are those whose
// player had no connection around the bet.
func (t *realtimeTally) missedEvents(accepted map[string]acceptedBet, players map[string]*rtPlayer) (expected, missed, excused int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, bet := range accepted {
		p := players[bet.player]
		if p == nil {
			continue
		}
		if !p.expects(bet.sent) {
			excused++
			continue
		}
		expected++
		if _, came := t.events[id]; !came {
			missed++
		}
	}
	return expected, missed, excused
}

// stamp is the time of day of a problem, as the other first problems of a
// report have it.
func stamp() string {
	return time.Now().UTC().Format("15:04:05.000")
}

// realtimeScraped is what one reading of the /metrics of realtime-service
// says.
type realtimeScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	Goroutines     float64
	Connections    float64
	LineSelections float64
	ProjectionLag  float64
	Skipped        float64
	WatchdogStalls float64
}

func scrapeRealtime(ctx context.Context, client *http.Client, metricsURL string) (realtimeScraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return realtimeScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseRealtimeMetrics(response.Body)
}

// parseRealtimeMetrics takes what the harness follows of realtime-service
// out of a response in the Prometheus text format. Every gauge must be
// there, as with the service.
func parseRealtimeMetrics(body io.Reader) (realtimeScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return realtimeScraped{}, err
	}
	var state realtimeScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"line_selections", &state.LineSelections},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return realtimeScraped{}, err
		}
	}
	// The connections of the guests and of the players, one series each
	// (DEC-100172).
	for _, kind := range []string{"guest", "player"} {
		connections, err := labeledGauge(families, "realtime_connections", "kind", kind)
		if err != nil {
			return realtimeScraped{}, err
		}
		state.Connections += connections
	}
	if state.ProjectionLag, err = labeledGauge(families, "projection_lag_seconds", "projection", "line"); err != nil {
		return realtimeScraped{}, err
	}
	// A message skipped has a series of its topic and its reason from then
	// on, and a loop its count of stalls from its first piece of work on:
	// none there is none.
	state.Skipped = sum(families["realtime_messages_skipped_total"])
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}
