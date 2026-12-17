package load

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

const (
	// RealtimeStartTimeout is how long the service may take to read its
	// line back and answer its first 200 on /healthz.
	RealtimeStartTimeout = 30 * time.Second
	// guestClients is how many guests read the line beside the players.
	guestClients = 20
	// realtimeDrain is how long after the load the events of the last bets
	// are waited for on the connections.
	realtimeDrain = 10 * time.Second
	// connectionsWait is how long the service has to come back to no
	// connection once the clients have gone.
	connectionsWait = 10 * time.Second
)

// Realtime is realtime-service in a run and its clients.
type Realtime struct {
	Child      *chain.Child
	log        string
	wsURL      string
	metricsURL string
	started    time.Time
	// Restore is how long the service took to read its line back and
	// answer 200 on /healthz.
	Restore time.Duration
	// baseline is go_goroutines of the service before the first client.
	baseline float64

	tickets *ticketDesk
	line    *measure.LineWatch
	tally   *realtimeTally
	// bets is the tally of the bets whose events the clients have to get.
	bets    *betTally
	players map[string]*rtPlayer
	// guests are the connections the guests of the brand hold.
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

// StartRealtime starts realtime-service, waits for it to read its line back,
// notes its goroutines, and connects every player of the run. From then on
// the samples of the chain read it too. On an error nothing of it is left
// running.
func StartRealtime(
	ctx context.Context, cfg chain.Config, client *http.Client, base string, bets *Bets,
	feed *chain.Run, players []string, probe string, logger *log.Logger,
) (started *Realtime, err error) {
	wsBase, err := chain.LocalURL(cfg.RealtimeAddr)
	if err != nil {
		return nil, err
	}
	adminURL, err := chain.LocalURL(cfg.RealtimeAdminAddr)
	if err != nil {
		return nil, err
	}
	rt := &Realtime{
		log:        base + "-realtime.log",
		wsURL:      "ws" + strings.TrimPrefix(wsBase, "http") + "/ws",
		metricsURL: adminURL + "/metrics",
		tickets:    &ticketDesk{url: bets.BFFURL, client: bets.bffClient, realm: bets.realm},
		line:       feed.Watch(),
		tally:      newRealtimeTally(),
		bets:       bets.tally,
		players:    map[string]*rtPlayer{},
		probe:      probe,
	}
	defer func() {
		if err != nil {
			rt.Halt()
		}
	}()
	if harness.Answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, fmt.Errorf("something already answers at %s: stop the realtime-service running there", adminURL)
	}
	if err := rt.start(ctx, cfg, client, adminURL, logger); err != nil {
		return nil, err
	}
	if err := rt.connectClients(ctx, players, bets.realm.Brand); err != nil {
		return nil, err
	}
	feed.SampleRealtime(rt.metricsURL)
	logger.Printf("%d players and %d guests are connected to realtime-service", len(rt.players), len(rt.guests))
	return rt, nil
}

// start starts the process of the service, waits for its /healthz and notes
// the goroutines it holds before the first client.
func (rt *Realtime) start(ctx context.Context, cfg chain.Config, client *http.Client, adminURL string, logger *log.Logger) error {
	var err error
	rt.started = time.Now()
	if rt.Child, err = chain.StartChild(rt.log, chain.StopGrace, cfg.OwnGroups, chain.RealtimeEnv(cfg), cfg.RealtimePath); err != nil {
		return err
	}
	if err := chain.WaitReady(ctx, client, rt.Child, measure.RealtimeProcess, adminURL+"/healthz", RealtimeStartTimeout); err != nil {
		return fmt.Errorf("%w; its log is %s", err, rt.log)
	}
	rt.Restore = time.Since(rt.started)
	state, err := measure.ScrapeRealtime(ctx, client, rt.metricsURL)
	if err != nil {
		return fmt.Errorf("realtime-service: %w", err)
	}
	rt.baseline = state.Goroutines
	logger.Printf("realtime-service is up on %s after %s with %s goroutines, its log is %s",
		cfg.RealtimeAddr, rt.Restore.Round(time.Millisecond), measure.Format(rt.baseline), rt.log)
	return nil
}

// connectClients connects every player of the run, all at once, and then the
// guests of its brand, one after another.
func (rt *Realtime) connectClients(ctx context.Context, players []string, brand string) error {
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
		return fmt.Errorf("connect the players to realtime-service: %w; its log is %s", first, rt.log)
	}
	for range guestClients {
		g, err := connectGuest(ctx, rt, brand)
		if err != nil {
			return fmt.Errorf("connect a guest to realtime-service: %w; its log is %s", err, rt.log)
		}
		rt.guests = append(rt.guests, g)
	}
	return nil
}

// Run plays the scenario of the players and the probes until stop.
func (rt *Realtime) Run() {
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

// Stop ends the scenario: no topic changes, no reconnection and no probe
// any more. The connections stay and go on reading.
func (rt *Realtime) Stop() {
	if rt.stopScenario != nil {
		rt.stopScenario()
		<-rt.scenarioDone
		rt.stopScenario = nil
	}
}

// Drain waits until every bet event the players have to get, for the bets
// accepted so far, has come, or realtimeDrain has passed.
func (rt *Realtime) Drain(ctx context.Context) {
	accepted := rt.bets.acceptedByPlayers()
	_ = harness.Until(ctx, realtimeDrain, func() bool {
		expected, missed, _ := rt.tally.missedEvents(accepted, rt.players)
		return expected > 0 && missed == 0
	}, func() error { return nil })
}

// Finish ends the clients and stops the service: every connection of the
// players closes, the service must come back to no connection and to the
// goroutines it had before them; then profile.ShutdownClients clients connect and the
// service is stopped with SIGTERM, which must close each of them with 1001.
// It is called once the line has emptied.
func (rt *Realtime) Finish(ctx context.Context, client *http.Client, logger *log.Logger) {
	rt.Stop()
	fail := func(format string, args ...any) {
		rt.failures = append(rt.failures, fmt.Sprintf(format, args...))
	}
	rt.closeClients()
	if !rt.cameBackToNoConnection(ctx, client, logger, fail) {
		return
	}
	rt.stopWithClients(ctx, logger, fail)
}

// closeClients closes every connection of the players and of the guests with
// 1000, as a client that leaves does, and waits for them to end.
func (rt *Realtime) closeClients() {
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
}

// cameBackToNoConnection waits for the service to hold no connection once
// the clients have gone and notes the goroutines it is left with. It reports
// whether the run goes on to the stop of the service.
func (rt *Realtime) cameBackToNoConnection(ctx context.Context, client *http.Client, logger *log.Logger, fail func(string, ...any)) bool {
	var state measure.RealtimeScraped
	var readErr error
	err := harness.Until(ctx, connectionsWait, func() bool {
		state, readErr = measure.ScrapeRealtime(ctx, client, rt.metricsURL)
		return readErr == nil && state.Connections == 0
	}, func() error { return nil })
	if errors.Is(err, harness.ErrInterrupted) {
		return false
	}
	if readErr != nil {
		fail("realtime-service: the end of its connections could not be read: %v", readErr)
		return false
	}
	rt.connectionsEnd, rt.goroutinesEnd = state.Connections, state.Goroutines
	logger.Printf("the clients have gone: realtime-service has %s connections and %s goroutines, %s before the clients",
		measure.Format(state.Connections), measure.Format(state.Goroutines), measure.Format(rt.baseline))
	return true
}

// stopWithClients connects profile.ShutdownClients clients again and stops the
// service, which must close each of them with 1001.
func (rt *Realtime) stopWithClients(ctx context.Context, logger *log.Logger, fail func(string, ...any)) {
	var last []*rtConn
	for _, p := range rt.players {
		if len(last) == profile.ShutdownClients {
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
	rt.Child.Halt()
	rt.shutdown = time.Since(stopped)
	if code := rt.Child.ExitCode(); code != 0 {
		fail("realtime-service did not stop cleanly with clients connected: %s; its log is %s", rt.Child.Ending(), rt.log)
	}
	away := 0
	for _, c := range last {
		select {
		case <-c.ended:
		case <-time.After(harness.HangAfter):
		}
		c.mu.Lock()
		if c.endCode == websocket.StatusGoingAway {
			away++
		}
		c.mu.Unlock()
	}
	if away != len(last) || len(last) != profile.ShutdownClients {
		fail("realtime-service closed %d of the %d clients of its stop with 1001, want all %d", away, len(last), profile.ShutdownClients)
	}
	logger.Printf("realtime-service stopped in %s and closed %d clients with 1001", rt.shutdown.Round(time.Millisecond), away)
}

// Halt stops the service if it still runs and cuts every client.
func (rt *Realtime) Halt() {
	rt.Stop()
	for _, p := range rt.players {
		p.cut()
	}
	for _, g := range rt.guests {
		_ = g.conn.CloseNow()
	}
	if rt.Child != nil {
		rt.Child.Halt()
	}
}
