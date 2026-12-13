package line

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// serviceName is the service.name of the spans.
const serviceName = "line"

// Timeouts of the HTTP server, as in wallet-service: without them a client
// that stops sending its request or reading its response holds a
// connection and a goroutine for as long as it likes.
const (
	readTimeout  = 5 * time.Second
	writeTimeout = 10 * time.Second
	idleTimeout  = time.Minute
)

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", cfg.HTTPAddr, err)
	}
	return serve(ctx, cfg, listener)
}

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	line     *Line
	producer *kafkax.Producer
	consumer *kafkax.Consumer
	writer   *writer
	redis    *redis.Client
	catalog  *catalog
	watchdog *obs.Watchdog
	logger   *slog.Logger
	// restore reads the line back from line.odds and consume reads the
	// feed; fields, so that a test can see the order they run in.
	restore func(ctx context.Context) error
	consume func(ctx context.Context) error
	// restored is set once the line is read back: /healthz answers 200 from
	// then on.
	restored atomic.Bool
}

// serve runs the service on the listener and closes it before returning.
// Run is split in two so that a test can listen on a free port and know its
// number.
func serve(ctx context.Context, cfg Config, listener net.Listener) error {
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{ServiceName: serviceName, TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("set up telemetry: %w", err)
	}

	p, err := openParts(cfg, telemetry)
	if err != nil {
		_ = listener.Close()
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stopCtx)
		return err
	}
	return p.serve(ctx, cfg, listener, telemetry, stopTelemetry)
}

// serve runs the parts and the HTTP server on the listener until ctx is
// cancelled or a part the service cannot run without fails, then stops
// within cfg.ShutdownTimeout and closes the parts, the listener and the
// telemetry. It returns the error of such a part: the process then exits
// with a code that is not zero.
func (p *parts) serve(ctx context.Context, cfg Config, listener net.Listener, telemetry *obs.Telemetry, stopTelemetry func(context.Context) error) error {
	logger := telemetry.Logger
	backgroundCtx, stopBackground := context.WithCancel(ctx)
	backgroundDone, failed := p.startBackground(backgroundCtx)

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", http.HandlerFunc(p.healthz)))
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
		serveErr = server.Serve(listener)
	}()
	logger.Info("line-service started", "addr", listener.Addr().String())

	var runErr error
	select {
	case <-served:
	case <-ctx.Done():
	case runErr = <-failed:
		logger.Error("line-service cannot run", "error", runErr.Error())
	}
	logger.Info("line-service stopping")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = server.Close()
	}
	<-served

	// The consumer commits what its handlers finished and leaves its group;
	// a write in flight is cut off by its context, and its message comes
	// again to the next run.
	stopBackground()
	<-backgroundDone
	p.close()

	if err := stopTelemetry(shutdownCtx); err != nil {
		logger.Warn("spans not exported before shutdown", "error", err.Error())
	}
	if runErr != nil {
		return runErr
	}
	if !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", serveErr)
	}
	if shutdownErr != nil {
		return fmt.Errorf("stop http server: %w", shutdownErr)
	}
	return nil
}

// openParts prepares everything the service runs, with the metrics on /metrics
// and a watchdog over every loop. Nothing runs and nothing connects yet.
func openParts(cfg Config, telemetry *obs.Telemetry) (p *parts, err error) {
	logger := telemetry.Logger
	p = &parts{logger: logger}
	defer func() {
		if err != nil {
			p.close()
			p = nil
		}
	}()
	topics := cfg.topicsOrStand()

	margin, err := cfg.margin()
	if err != nil {
		return p, err
	}
	if p.watchdog, err = obs.NewWatchdog(logger, obs.DefaultWatchdogConfig()); err != nil {
		return p, err
	}
	p.line = NewLine(margin, cfg.SuspendAfter, cfg.RemoveAfter, cfg.ForgetAfter)
	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers}); err != nil {
		return p, err
	}
	p.writer = newWriter(p.line, p.producer, topics.line, logger, p.watchdog)

	consumerConfig := kafkax.DefaultConsumerConfig()
	consumerConfig.Brokers, consumerConfig.Group = cfg.KafkaBrokers, topics.group
	consumerConfig.Topics = []string{topics.odds, topics.results, topics.events}
	if p.consumer, err = kafkax.NewConsumer(consumerConfig, logger, p.watchdog); err != nil {
		return p, err
	}
	if err := p.writer.handlers(p.consumer); err != nil {
		return p, err
	}
	// The line first, then the descriptions: a description of a match the
	// line has is kept, one of a match it does not have only while the feed
	// may still bring its odds.
	p.restore = func(ctx context.Context) error {
		if err := restore(ctx, cfg.KafkaBrokers, topics.line, p.line, time.Now, logger, p.watchdog); err != nil {
			return err
		}
		return restoreDescriptions(ctx, cfg.KafkaBrokers, topics.events, p.line, time.Now, logger, p.watchdog)
	}
	p.consume = p.consumer.Run

	p.redis = newRedisClient(cfg)
	p.catalog = newCatalog(p.line, p.redis, cfg.CatalogSyncInterval, cfg.NamesTTL, cfg.RedisTimeout, logger, p.watchdog)

	metrics := slices.Concat(
		[]prometheus.Collector{prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "line_selections",
			Help: "Selections the line holds in memory: those of the live matches and of the markets closed a moment ago.",
		}, func() float64 { return float64(p.line.Selections()) })},
		p.writer.collectors(),
		p.catalog.collectors(),
		p.consumer.Collectors(),
		p.watchdog.Collectors(),
	)
	if err := telemetry.Register(metrics...); err != nil {
		return p, err
	}
	return p, nil
}

// newRedisClient returns the client of the shared Redis as the user of
// the service.
func newRedisClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Username: cfg.RedisUser,
		Password: cfg.RedisPassword,
		// The pool is the share of the service in the connections of the
		// shared Redis, a hard limit: no connection is opened beyond it.
		PoolSize:       cfg.RedisPoolSize,
		MaxActiveConns: cfg.RedisPoolSize,
		// go-redis keeps a second pool for pipelines, ten connections by
		// default, outside MaxActiveConns, and a sync of the catalog is a
		// pipeline. Without that pool pipelines run on the pool above.
		PipelinePoolSize: -1,
		PoolTimeout:      cfg.RedisTimeout,
		DialTimeout:      cfg.RedisTimeout,
		ReadTimeout:      cfg.RedisTimeout,
		WriteTimeout:     cfg.RedisTimeout,
		// The deadline of a sync ends its commands too.
		ContextTimeoutEnabled: true,
		// A sync that failed is done again by the next one.
		MaxRetries: -1,
		// Commands the ACL user of the service has no right to, and no use
		// for: CLIENT SETINFO and CLIENT MAINT_NOTIFICATIONS.
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
}

// startBackground reads the line back from line.odds and the descriptions
// from feed.events, writes the whole catalog, and then starts the consumer
// of the feed, the passes over the
// line and the syncs of the catalog, each in a goroutine of its own
// (MEC-LINE). The first channel is closed when all of them have returned
// after ctx is cancelled. The second one gets the error of a part the
// service cannot run without: the reading back, or the consumer, failed to
// start; the service then has to stop, not stand there unready, or ready
// with no feed.
//
// The feed is read only once the line is: an update of the feed is applied
// over the state the line had, and a repeat of the feed after a restart is
// dropped by the version of the feed it brings back (AC-04).
func (p *parts) startBackground(ctx context.Context) (<-chan struct{}, <-chan error) {
	done := make(chan struct{})
	failed := make(chan error, 2)
	go func() {
		defer close(done)
		started := time.Now()
		if err := p.restore(ctx); err != nil {
			if ctx.Err() == nil {
				failed <- fmt.Errorf("read the line back: %w", err)
			}
			return
		}
		p.restored.Store(true)
		p.logger.Info("the line is read back from line.odds and feed.events", "selections", p.line.Selections(), "took", time.Since(started).String())
		whole := p.catalog.first(ctx)

		var group sync.WaitGroup
		group.Go(func() {
			if err := p.consume(ctx); err != nil {
				failed <- fmt.Errorf("read the feed: %w", err)
			}
		})
		group.Go(func() { p.writer.passEvery(ctx) })
		group.Go(func() { p.catalog.run(ctx, whole) })
		group.Wait()
	}()
	return done, failed
}

// healthz answers 200 once the line is read back, 503 until then: the
// service writes nothing before.
func (p *parts) healthz(w http.ResponseWriter, _ *http.Request) {
	if !p.restored.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// close closes what open opened; what was never opened is skipped.
func (p *parts) close() {
	if p.producer != nil {
		p.producer.Close()
	}
	if p.redis != nil {
		if err := p.redis.Close(); err != nil {
			p.logger.Warn("the connections to Redis not closed", "error", err.Error())
		}
	}
}
