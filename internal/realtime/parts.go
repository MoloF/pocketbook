package realtime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/internal/realtime/events"
	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/wsapi"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// The stop is cut in shares of REALTIME_SHUTDOWN_TIMEOUT: the clients have
// the first eight tenths to answer 1001, and the Kafka readers the shorter of
// that and 5 s to leave their groups; a connection still open then is cut,
// and the connections', readers' and servers' goroutines end by nine tenths;
// the spans still queued are exported in the last tenth.
const (
	closeShare = 8
	stopShare  = 9
	tenths     = 10
)

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	line     *line.Line
	hub      *hub.Hub
	endpoint *wsapi.Endpoint
	lines    *events.LineReader
	personal *events.PersonalReader
	logger   *slog.Logger
}

// open prepares the service: the copy of the line, the hub, the clients'
// endpoint, the two Kafka readers and the watchdog over them, with the
// metrics on /metrics. Nothing is connected yet.
func open(cfg Config, telemetry *obs.Telemetry) (*parts, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	signer, err := ticket.NewSigner([]byte(cfg.TicketKey))
	if err != nil {
		return nil, fmt.Errorf("REALTIME_TICKET_KEY: %w", err)
	}
	logger := telemetry.Logger
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return nil, err
	}
	now := cfg.clock()
	p := &parts{line: line.New(now), logger: logger}
	p.hub = hub.New(p.line, hub.Limits{Connections: cfg.MaxConnections, Guests: cfg.MaxGuestConnections, Topics: cfg.MaxTopics})

	topics := cfg.topicsOrStand()
	readers := events.Config{
		Brokers:   cfg.KafkaBrokers,
		SASL:      cfg.kafkaSASL(),
		LineTopic: topics.line, BetTopic: topics.bets, WalletTopic: topics.wallet,
		// The readers leave their groups while the clients close, and are
		// done by the time the connections have to be.
		LeaveWithin: min(events.LeaveTimeout, cfg.ShutdownTimeout*closeShare/tenths),
	}
	skipped := events.NewSkippedCounter()
	p.lines = events.NewLineReader(readers, p.line, p.hub, skipped, logger, watchdog)
	p.personal = events.NewPersonalReader(readers, p.hub, skipped, logger, watchdog)

	p.endpoint = wsapi.New(wsapi.Config{
		AllowedOrigins:    cfg.AllowedOrigins,
		QueueFrames:       cfg.QueueFrames,
		MaxFrameBytes:     cfg.MaxFrameBytes,
		CommandsPerSecond: cfg.CommandsPerSecond,
		CommandBurst:      cfg.CommandBurst,
		WriteTimeout:      cfg.WriteTimeout,
		PingInterval:      cfg.PingInterval,
	}, signer, p.hub, p.ready, now, telemetry)

	metrics := slices.Concat(p.gauges(), []prometheus.Collector{skipped}, p.endpoint.Collectors(), watchdog.Collectors())
	if err := telemetry.Register(metrics...); err != nil {
		return nil, err
	}
	return p, nil
}

// ready is the instance's readiness, which /healthz and every handshake
// answer by: the line read back up to the ends its partitions had at the
// start, and the ends the personal events start at taken. Before, a snapshot
// would show a line that is not there, and an event written then could fall
// before the start.
func (p *parts) ready() bool {
	return p.line.IsReady() && p.personal.IsReady()
}

// gauges are the metrics read from the hub and the copy at every scrape.
func (p *parts) gauges() []prometheus.Collector {
	// One series for the guests, one for the players: the guests may take
	// REALTIME_MAX_GUEST_CONNECTIONS of them at the most.
	connections := func(kind string, guest bool) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "realtime_connections",
			Help:        "WebSocket connections open on the instance, of guests and of players.",
			ConstLabels: prometheus.Labels{"kind": kind},
		}, func() float64 { return float64(p.hub.ConnectionsOf(guest)) })
	}
	return []prometheus.Collector{
		connections("guest", true),
		connections("player", false),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "line_selections",
			Help: "Selections the copy of the line holds in memory, bounded by the tombstones line-service writes.",
		}, func() float64 { return float64(p.line.Selections()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "projection_lag_seconds",
			Help: "How far behind its topic a projection is: the time since the last message read of the partition furthest behind, " +
				"zero when the reader is at the end of every partition.",
			ConstLabels: prometheus.Labels{"projection": "line"},
		}, func() float64 { return p.line.Lag().Seconds() }),
	}
}

// serve reads Kafka and serves the two servers until ctx is cancelled, then
// stops: it takes no connection any more, closes every one with 1001, waits
// for their goroutines and cuts what has not ended in time.
func (p *parts) serve(ctx context.Context, cfg Config, telemetry *obs.Telemetry, apiListener, adminListener net.Listener) error {
	errorLog := slog.NewLogLogger(p.logger.Handler(), slog.LevelWarn)
	apiServer := newAPIServer(cfg, p.endpoint, errorLog)
	adminServer := newAdminServer(cfg, svc.AdminHandler(telemetry, p.ready), errorLog)

	readersCtx, stopReaders := context.WithCancel(context.Background())
	defer stopReaders()
	var readers sync.WaitGroup
	readers.Go(func() { p.lines.Run(readersCtx) })
	readers.Go(func() { p.personal.Run(readersCtx) })
	readers.Go(func() { p.noteReady(readersCtx) })

	var apiErr, adminErr error
	apiServed, adminServed := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(apiServed)
		apiErr = apiServer.Serve(apiListener)
	}()
	go func() {
		defer close(adminServed)
		adminErr = adminServer.Serve(adminListener)
	}()
	p.logger.Info("realtime started", "addr", apiListener.Addr().String(), "admin_addr", adminListener.Addr().String())

	select {
	case <-ctx.Done():
	case <-apiServed:
	case <-adminServed:
	}
	p.logger.Info("realtime stopping", "connections", p.hub.Connections())

	stopStarted := time.Now()
	stopReaders()
	p.stop(stopStarted, cfg.ShutdownTimeout, &readers, apiServer, adminServer)
	<-apiServed
	<-adminServed
	p.logger.Info("realtime stopped", "took", time.Since(stopStarted).String())

	for _, err := range []error{apiErr, adminErr} {
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve http: %w", err)
		}
	}
	return nil
}

// newAPIServer serves GET /ws. A handshake has REALTIME_READ_HEADER_TIMEOUT
// for its whole request, a body it declares included: after a refusal
// net/http reads that body before it closes the connection, and without
// ReadTimeout it would wait for it with no deadline at all. The deadline does
// not reach a WebSocket: net/http clears a connection's deadlines when it
// hands it over, and a connection's message has a time of its own,
// REALTIME_WRITE_TIMEOUT, so there is no WriteTimeout.
func newAPIServer(cfg Config, endpoint *wsapi.Endpoint, errorLog *log.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("GET /ws", endpoint)
	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadHeaderTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}
	// A handshake is its connection's one request: one that was refused does
	// not keep the connection, and its goroutine, waiting for another.
	server.SetKeepAlivesEnabled(false)
	return server
}

// newAdminServer serves /healthz and /metrics. Without keep-alive a scrape
// every few seconds keeps no connection, and no goroutine, from one scrape to
// the next: the service's goroutines are its clients' and its loops' only.
func newAdminServer(cfg Config, handler http.Handler, errorLog *log.Logger) *http.Server {
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}
	server.SetKeepAlivesEnabled(false)
	return server
}

// stop runs the stop from started on, with the readers already told to
// leave. Every connection is told 1001 first and no new one is let in; the
// API server stops beside it: Shutdown closes the listener and waits for the
// handshakes in flight, one of them maybe a client still sending its headers,
// and leaves alone the connections handed over. A handshake or a scrape that
// has not ended by the deadline is cut, as a connection is: the stop takes
// its time and no more.
func (p *parts) stop(started time.Time, timeout time.Duration, readers *sync.WaitGroup, apiServer, adminServer *http.Server) {
	stopCtx, cancel := context.WithDeadline(context.Background(), started.Add(timeout*stopShare/tenths))
	defer cancel()
	p.hub.CloseAll()
	apiShutdown := make(chan error, 1)
	go func() { apiShutdown <- apiServer.Shutdown(stopCtx) }()
	if !p.hub.WaitUntil(started.Add(timeout * closeShare / tenths)) {
		p.logger.Warn("connections did not close in time and are cut", "connections", p.hub.Connections())
		p.hub.DropAll()
		p.hub.WaitUntil(started.Add(timeout * stopShare / tenths))
	}
	readers.Wait()
	stopServer(<-apiShutdown, apiServer, "GET /ws", p.logger)
	stopServer(adminServer.Shutdown(stopCtx), adminServer, "/healthz and /metrics", p.logger)
}

// stopServer closes the server whose Shutdown failed, and says why it
// failed: requests still running at the deadline, which are cut, or a
// listener that did not close.
func stopServer(shutdown error, server *http.Server, what string, logger *slog.Logger) {
	switch {
	case shutdown == nil:
		return
	case errors.Is(shutdown, context.DeadlineExceeded):
		logger.Warn("requests of "+what+" did not end in time and are cut", "error", shutdown.Error())
	default:
		logger.Warn("the listener of "+what+" did not close", "error", shutdown.Error())
	}
	_ = server.Close()
}

// noteReady writes one line once the line is read back.
func (p *parts) noteReady(ctx context.Context) {
	started := time.Now()
	select {
	case <-p.line.Ready():
		p.logger.Info("the line is read back from line.odds", "selections", p.line.Selections(), "took", time.Since(started).String())
	case <-ctx.Done():
	}
}
