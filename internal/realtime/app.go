// Package realtime is realtime-service, the one service of the outer contour
// (MEC-CONTOURS, MEC-REALTIME): it shows the clients the line and their own
// events over WebSocket and takes nothing but the commands of subscription.
// A client comes in with a ticket of BFF. The service reads line.odds,
// bet.events and wallet.events and writes nowhere: it has no database, no
// Redis and no gRPC, and the core neither calls it nor waits for it.
package realtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// serviceName is the service.name of the spans.
const serviceName = "realtime"

// The stop is cut in three parts of REALTIME_SHUTDOWN_TIMEOUT
// (DEC-100090): the clients have the first eight tenths to answer 1001, and
// the readers of Kafka the shorter of that and 5 s to leave their groups; a
// connection still open then is cut, and the goroutines of the connections,
// the readers and the servers end by nine tenths; the spans still queued are
// exported in the last tenth.
const (
	closeShare = 8
	stopShare  = 9
	tenths     = 10
)

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	var listenConfig net.ListenConfig
	apiListener, err := listenConfig.Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", cfg.HTTPAddr, err)
	}
	adminListener, err := listenConfig.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		_ = apiListener.Close()
		return fmt.Errorf("listen on %q: %w", cfg.AdminAddr, err)
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{ServiceName: serviceName, TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		_ = apiListener.Close()
		_ = adminListener.Close()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	serveErr := Serve(ctx, cfg, telemetry, apiListener, adminListener)

	stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout/tenths)
	defer cancel()
	if err := stopTelemetry(stopCtx); err != nil {
		telemetry.Logger.Warn("spans not exported before shutdown", "error", err.Error())
	}
	return serveErr
}

// Serve runs the service on the two listeners with the telemetry it is
// given, until ctx is cancelled, then stops and closes the listeners. GET
// /ws is served on api; /healthz and /metrics on admin.
func Serve(ctx context.Context, cfg Config, telemetry *obs.Telemetry, api, admin net.Listener) error {
	p, err := open(cfg, telemetry)
	if err != nil {
		_ = api.Close()
		_ = admin.Close()
		return err
	}
	return p.serve(ctx, cfg, telemetry, api, admin)
}

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	hub      *hub
	endpoint *endpoint
	line     *lineReader
	events   *eventReader
	ready    func() bool
	logger   *slog.Logger
}

// readiness is what the instance waits for before it takes a client, and
// both /healthz and every handshake answer by it: the line read back up to
// the ends its partitions had at the start, and the ends the personal events
// start at taken. Before, a snapshot would show a line that is not there,
// and an event written then could fall before the start.
type readiness struct {
	line   *Line
	events *eventReader
}

func (r readiness) ready() bool {
	return r.line.isReady() && r.events.isReady()
}

// open prepares the service: the copy of the line, the hub, the endpoint of
// the clients, the two readers of Kafka and the watchdog over them, with
// the metrics on /metrics. Nothing is connected yet.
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
	line := NewLine(now)
	h := newHub(line, cfg.MaxConnections, cfg.MaxGuestConnections, cfg.MaxTopics)
	skipped := newSkippedCounter()
	topics := cfg.topicsToRead()
	// The readers leave their groups while the clients close, and are done
	// by the time the connections have to be.
	leaveWithin := min(leaveTimeout, cfg.ShutdownTimeout*closeShare/tenths)
	events := newEventReader(cfg.KafkaBrokers, topics.bets, topics.wallet, h, logger, watchdog, skipped, leaveWithin)
	ready := readiness{line: line, events: events}.ready
	p := &parts{
		hub:      h,
		endpoint: newEndpoint(cfg, signer, h, ready, logger, telemetry.Tracer()),
		line: &lineReader{
			brokers: cfg.KafkaBrokers, topic: topics.line, hub: h, logger: logger, watchdog: watchdog, skipped: skipped,
			hubTurn: hubTurnTimeout, leaveWithin: leaveWithin,
		},
		events: events,
		ready:  ready,
		logger: logger,
	}
	metrics := slices.Concat(
		[]prometheus.Collector{
			// One series for the guests, one for the players: the guests may
			// take REALTIME_MAX_GUEST_CONNECTIONS of them at the most.
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "realtime_connections",
				Help:        "WebSocket connections open on the instance, of guests and of players.",
				ConstLabels: prometheus.Labels{"kind": "guest"},
			}, func() float64 { return float64(h.connectionsOf(true)) }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "realtime_connections",
				Help:        "WebSocket connections open on the instance, of guests and of players.",
				ConstLabels: prometheus.Labels{"kind": "player"},
			}, func() float64 { return float64(h.connectionsOf(false)) }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "line_selections",
				Help: "Selections the copy of the line holds in memory, bounded by the tombstones line-service writes.",
			}, func() float64 { return float64(line.Selections()) }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "projection_lag_seconds",
				Help:        "How far behind its topic a projection is: the time since the last message read of the partition furthest behind, zero when the reader is at the end of every partition.",
				ConstLabels: prometheus.Labels{"projection": "line"},
			}, func() float64 { return line.Lag().Seconds() }),
			skipped,
		},
		p.endpoint.collectors(),
		watchdog.Collectors(),
	)
	if err := telemetry.Register(metrics...); err != nil {
		return nil, err
	}
	return p, nil
}

// serve reads Kafka and serves the two servers until ctx is cancelled, then
// stops (DEC-100090): it takes no connection any more, closes every one
// with 1001, waits for their goroutines and cuts what has not ended in
// time.
func (p *parts) serve(ctx context.Context, cfg Config, telemetry *obs.Telemetry, apiListener, adminListener net.Listener) error {
	logger := p.logger
	errorLog := slog.NewLogLogger(logger.Handler(), slog.LevelWarn)
	apiMux := http.NewServeMux()
	apiMux.Handle("GET /ws", p.endpoint)
	// A handshake has REALTIME_READ_HEADER_TIMEOUT for the whole of its
	// request, the body it may declare included: after a refusal net/http
	// reads that body before it closes the connection, and without
	// ReadTimeout it would wait for it with no deadline at all. The
	// deadline does not reach a WebSocket: net/http clears the deadlines of
	// a connection when it hands it over. A message of a connection has a
	// time of its own (REALTIME_WRITE_TIMEOUT), so there is no WriteTimeout.
	apiServer := &http.Server{
		Handler:           apiMux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadHeaderTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}
	// A handshake is the one request of its connection: one that was
	// refused does not keep the connection, and its goroutine, waiting for
	// another.
	apiServer.SetKeepAlivesEnabled(false)
	adminMux := http.NewServeMux()
	adminMux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", http.HandlerFunc(p.healthz)))
	adminMux.Handle("GET /metrics", telemetry.MetricsHandler())
	adminServer := &http.Server{
		Handler:           adminMux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}
	// A scrape every few seconds would otherwise keep a connection, and a
	// goroutine, from one scrape to the next: the goroutines of the service
	// are the ones of its clients and of its loops only.
	adminServer.SetKeepAlivesEnabled(false)

	readersCtx, stopReaders := context.WithCancel(context.Background())
	defer stopReaders()
	var readers sync.WaitGroup
	readers.Go(func() { p.line.run(readersCtx) })
	readers.Go(func() { p.events.run(readersCtx) })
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
	logger.Info("realtime started", "addr", apiListener.Addr().String(), "admin_addr", adminListener.Addr().String())

	select {
	case <-ctx.Done():
	case <-apiServed:
	case <-adminServed:
	}
	logger.Info("realtime stopping", "connections", p.hub.connections())

	stopStarted := time.Now()
	stopCtx, cancel := context.WithDeadline(context.Background(), stopStarted.Add(cfg.ShutdownTimeout*stopShare/tenths))
	defer cancel()
	stopReaders()
	// Every connection is told 1001 first, and no new one is let in. The
	// server stops beside it: Shutdown closes the listener and waits for
	// the handshakes in flight, one of them may be a client still sending
	// its headers, and leaves alone the connections handed over.
	p.hub.closeAll()
	apiShutdown := make(chan error, 1)
	go func() { apiShutdown <- apiServer.Shutdown(stopCtx) }()
	if !p.hub.waitUntil(stopStarted.Add(cfg.ShutdownTimeout * closeShare / tenths)) {
		logger.Warn("connections did not close in time and are cut", "connections", p.hub.connections())
		p.hub.dropAll()
		p.hub.waitUntil(stopStarted.Add(cfg.ShutdownTimeout * stopShare / tenths))
	}
	readers.Wait()
	// A handshake or a scrape that has not ended by the deadline is cut,
	// as a connection is: the stop takes its time and no more.
	stopServer(<-apiShutdown, apiServer, "GET /ws", logger)
	stopServer(adminServer.Shutdown(stopCtx), adminServer, "/healthz and /metrics", logger)
	<-apiServed
	<-adminServed
	logger.Info("realtime stopped", "took", time.Since(stopStarted).String())

	for _, err := range []error{apiErr, adminErr} {
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve http: %w", err)
		}
	}
	return nil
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

// noteReady writes one line when the line is read back.
func (p *parts) noteReady(ctx context.Context) {
	started := time.Now()
	select {
	case <-p.hub.line.Ready():
		p.logger.Info("the line is read back from line.odds", "selections", p.hub.line.Selections(), "took", time.Since(started).String())
	case <-ctx.Done():
	}
}

// healthz answers 200 once the instance is ready (readiness), 503 until
// then.
func (p *parts) healthz(w http.ResponseWriter, _ *http.Request) {
	if !p.ready() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}
