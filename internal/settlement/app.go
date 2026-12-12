// Package settlement is settlement-service (MEC-SETTLEMENT): it keeps the
// results of the feed with their versions and the accepted bets from
// bet.events, settles the bets of a market by every new version of its
// result, a page at a time, and writes BetSettled through the outbox to
// settlement.events, where wallet-service moves the money. It calls no
// service and serves no API: Kafka in, Kafka out, its own schema between.
package settlement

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

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// serviceName is the service.name of the spans.
const serviceName = "settlement"

// Timeouts of the HTTP server of /healthz and /metrics. Without them a
// client that stops sending its request or reading its response holds a
// connection and a goroutine for as long as it likes.
const (
	readTimeout  = 5 * time.Second
	writeTimeout = 10 * time.Second
	idleTimeout  = time.Minute
)

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout;
// a database that hangs can add poolCloseTimeout to that.
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	var listenConfig net.ListenConfig
	admin, err := listenConfig.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", cfg.AdminAddr, err)
	}
	return serve(ctx, cfg, admin)
}

// serve runs the service with /healthz and /metrics on admin, and closes
// the listener before returning. Run is split in two so that a test can
// listen on a free port and know its number.
func serve(ctx context.Context, cfg Config, admin net.Listener) error {
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{ServiceName: serviceName, TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		_ = admin.Close()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	logger := telemetry.Logger
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := stopTelemetry(stopCtx); err != nil {
			logger.Warn("spans not exported before shutdown", "error", err.Error())
		}
	}()

	p, err := open(ctx, cfg, telemetry)
	if err != nil {
		_ = admin.Close()
		return err
	}

	// The background has a context of its own: it also has to stop when
	// the server fails and ctx is never cancelled.
	backgroundCtx, stopBackground := context.WithCancel(ctx)
	backgroundDone := p.startBackground(backgroundCtx)

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// The service keeps nothing in memory it could lose or still have
		// to read: it is ready as long as it runs.
		w.WriteHeader(http.StatusOK)
	})))
	mux.Handle("GET /metrics", telemetry.MetricsHandler())
	server := &http.Server{
		Handler:      mux,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		IdleTimeout:  idleTimeout,
		ErrorLog:     slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	var serveErr error
	served := make(chan struct{})
	go func() {
		defer close(served)
		serveErr = server.Serve(admin)
	}()
	logger.Info("settlement-service started", "admin_addr", admin.Addr().String())

	select {
	case <-ctx.Done():
	case <-served:
		// Serve returns before ctx is cancelled only if it has failed.
	}
	logger.Info("settlement-service stopping")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = server.Close()
	}
	<-served

	// The work in flight is cancelled with its query and its transaction
	// rolled back; the consumers commit what they processed and leave their
	// groups. The pool closes only after them: every connection has to be
	// back.
	stopBackground()
	<-backgroundDone
	p.close()

	if !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", serveErr)
	}
	if shutdownErr != nil {
		return fmt.Errorf("stop http server: %w", shutdownErr)
	}
	return nil
}

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	pool     *pgxpool.Pool
	producer *kafkax.Producer
	relay    *outbox.Relay
	results  *kafkax.Consumer
	bets     *kafkax.Consumer
	logger   *slog.Logger
}

// open connects the service to its database, checks that the tables of the
// shared packages are in its schema, and prepares everything else, with the
// metrics on /metrics and a watchdog over every loop. Nothing runs yet. On
// an error nothing is left open.
func open(ctx context.Context, cfg Config, telemetry *obs.Telemetry) (p *parts, err error) {
	logger := telemetry.Logger
	p = &parts{logger: logger}
	defer func() {
		if err != nil {
			p.close()
			p = nil
		}
	}()

	if p.pool, err = openPool(ctx, cfg.PostgresDSN, cfg.PostgresPoolMaxConns); err != nil {
		return p, err
	}
	checkCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := errors.Join(inbox.Check(checkCtx, p.pool), outbox.Check(checkCtx, p.pool)); err != nil {
		return p, err
	}

	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return p, err
	}
	topics := cfg.topicsOrStand()
	leftOut := newLeftOutCounter()
	settled := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "settlement_bets_settled_total",
		Help: "BetSettled written: a bet settled by a version of its result, by the job of the result or at the arrival of a late bet.",
	})

	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers}); err != nil {
		return p, err
	}
	if p.relay, err = outbox.NewRelay(outbox.DefaultRelayConfig(), p.pool, p.producer, logger, watchdog); err != nil {
		return p, err
	}

	resultsInbox, err := inbox.New(topics.resultsGroup)
	if err != nil {
		return p, err
	}
	res := &results{
		pool: p.pool, inbox: resultsInbox, topic: topics.settlements, pageSize: cfg.BatchSize,
		logger: logger, watchdog: watchdog, settled: settled, leftOut: leftOut,
	}
	if p.results, err = newConsumer(cfg.KafkaBrokers, topics.resultsGroup, topics.results, logger, watchdog); err != nil {
		return p, err
	}
	resultTurns := make(chan struct{}, cfg.ResultHandlers)
	if err := handle(p.results, resultTurns, res.Apply); err != nil {
		return p, err
	}

	betsInbox, err := inbox.New(topics.betsGroup)
	if err != nil {
		return p, err
	}
	bs := &bets{pool: p.pool, inbox: betsInbox, topic: topics.settlements, settled: settled, leftOut: leftOut, logger: logger}
	if p.bets, err = newConsumer(cfg.KafkaBrokers, topics.betsGroup, topics.bets, logger, watchdog); err != nil {
		return p, err
	}
	// The two events of a bet share the turns: no more than BetHandlers
	// connections go to bet.events.
	betTurns := make(chan struct{}, cfg.BetHandlers)
	if err := errors.Join(
		handle(p.bets, betTurns, bs.Accepted),
		handle(p.bets, betTurns, bs.Voided),
	); err != nil {
		return p, err
	}

	metrics := slices.Concat(
		[]prometheus.Collector{settled, leftOut},
		poolMetrics(p.pool),
		p.relay.Collectors(),
		p.results.Collectors(),
		p.bets.Collectors(),
		resultsInbox.Collectors(),
		betsInbox.Collectors(),
		watchdog.Collectors(),
	)
	if err := telemetry.Register(metrics...); err != nil {
		return p, err
	}
	return p, nil
}

// newConsumer returns a consumer of one topic in its group, with the limits
// of the package: four workers a partition, a queue of 64 and a fetch of
// 256 KiB (MEC-KAFKA, DEC-100137).
func newConsumer(brokers []string, group, topic string, logger *slog.Logger, watchdog *obs.Watchdog) (*kafkax.Consumer, error) {
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.Group, cfg.Topics = brokers, group, []string{topic}
	return kafkax.NewConsumer(cfg, logger, watchdog)
}

// handle registers the handler of the events of type E. A handler works on
// the database only with a turn: the turns are the connections of the pool
// its consumer may take, and the workers above them wait here, not in the
// pool. An invalid message goes to the dead-letter topic.
func handle[E proto.Message](consumer *kafkax.Consumer, turns chan struct{}, apply func(ctx context.Context, event E) error) error {
	return kafkax.Handle(consumer, func(ctx context.Context, event E) error {
		select {
		case turns <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		defer func() { <-turns }()
		err := apply(ctx, event)
		if isInvalid(err) {
			return kafkax.Permanent(err)
		}
		return err
	})
}

// startBackground starts the relay and the two consumers, each in a
// goroutine of its own, and returns a channel that is closed when all of
// them have returned after ctx is cancelled.
func (p *parts) startBackground(ctx context.Context) <-chan struct{} {
	var group sync.WaitGroup
	group.Go(func() { p.relay.Run(ctx) })
	group.Go(func() {
		if err := p.results.Run(ctx); err != nil {
			p.logger.Error("the consumer of feed.results did not start", "error", err.Error())
		}
	})
	group.Go(func() {
		if err := p.bets.Run(ctx); err != nil {
			p.logger.Error("the consumer of bet.events did not start", "error", err.Error())
		}
	})
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()
	return done
}

// close closes what open opened, the producer and the pool; what was never
// opened is skipped.
func (p *parts) close() {
	if p.producer != nil {
		p.producer.Close()
	}
	if p.pool != nil && !closePool(p.pool) {
		p.logger.Warn("PostgreSQL connections not closed before shutdown", "pool", poolName, "waited", poolCloseTimeout.String())
	}
}
