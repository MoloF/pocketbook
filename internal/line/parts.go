package line

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/MoloF/pocketbook/internal/line/app"
	"github.com/MoloF/pocketbook/internal/line/catalog"
	"github.com/MoloF/pocketbook/internal/line/events"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	line     *line.Line
	producer *kafkax.Producer
	consumer *kafkax.Consumer
	writer   *app.Writer
	catalog  *catalog.Catalog
	watchdog *obs.Watchdog
	logger   *slog.Logger
	// restore reads the line back and consume reads the feed: fields, so
	// that a test can see the order they run in.
	restore func(ctx context.Context) error
	consume func(ctx context.Context) error
	// restored is set once the line is read back: /healthz answers 200
	// from then on.
	restored atomic.Bool
}

// openParts prepares everything the service runs, with the metrics on
// /metrics and a watchdog over every loop. Nothing runs and nothing
// connects yet. On an error nothing is left open.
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
	p.line = line.New(margin, cfg.SuspendAfter, cfg.RemoveAfter, cfg.ForgetAfter)
	sasl := cfg.kafkaSASL()
	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers, SASL: sasl}); err != nil {
		return p, err
	}
	p.writer = app.NewWriter(p.line, p.producer, topics.line, logger, p.watchdog)
	feed := []string{topics.odds, topics.results, topics.events}
	if p.consumer, err = events.NewFeedConsumer(cfg.KafkaBrokers, sasl, topics.group, feed, p.writer, logger, p.watchdog); err != nil {
		return p, err
	}
	p.restore = func(ctx context.Context) error {
		return events.Restore(ctx, cfg.KafkaBrokers, sasl, topics.line, topics.events, p.line, logger, p.watchdog)
	}
	p.consume = p.consumer.Run
	p.catalog = catalog.New(catalog.Config{
		Addr:     cfg.RedisAddr,
		User:     cfg.RedisUser,
		Password: cfg.RedisPassword,
		PoolSize: cfg.RedisPoolSize,
		Timeout:  cfg.RedisTimeout,
		Interval: cfg.CatalogSyncInterval,
		NamesTTL: cfg.NamesTTL,
	}, p.line, logger, p.watchdog)

	return p, telemetry.Register(slices.Concat(
		[]prometheus.Collector{prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "line_selections",
			Help: "Selections the line holds in memory: those of the live matches and of the markets closed a moment ago.",
		}, func() float64 { return float64(p.line.Selections()) })},
		p.writer.Collectors(),
		p.catalog.Collectors(),
		p.consumer.Collectors(),
		p.watchdog.Collectors(),
	)...)
}

// serve runs the parts, with /healthz and /metrics on the listener, until
// ctx is cancelled or a part the service cannot run without fails, then
// stops within cfg.ShutdownTimeout and closes the parts, the listener and
// the telemetry. It returns such a part's error: the process then exits
// with a code that is not zero.
func (p *parts) serve(ctx context.Context, cfg Config, listener net.Listener, telemetry *obs.Telemetry, stopTelemetry func(context.Context) error) error {
	return svc.Serve(ctx, svc.Process{
		Name:            "line-service",
		StartAttrs:      []any{"addr", listener.Addr().String()},
		Telemetry:       telemetry,
		StopTelemetry:   stopTelemetry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Admin:           listener,
		// The service writes nothing before the line is read back.
		Ready:      p.restored.Load,
		Background: p.run,
		// The consumer has committed what its handlers finished and left its
		// group by now; a write that was in flight comes again to the next
		// run.
		Close: func(context.Context) { p.close() },
	})
}

// run reads the line and the descriptions back, writes the whole catalog,
// and then runs the feed's consumer, the passes over the line and the
// catalog's syncs until ctx is cancelled. A part the service cannot run
// without that fails ends it with an error: the reading back, or the
// consumer's start. The service then stops instead of standing there
// unready, or ready with no feed.
//
// The feed is read only once the line is: an update of the feed is applied
// over the state the line had, and a repeat of the feed after a restart is
// dropped by the feed's version it brings back.
func (p *parts) run(ctx context.Context) error {
	started := time.Now()
	if err := p.restore(ctx); err != nil {
		return fmt.Errorf("read the line back: %w", err)
	}
	p.restored.Store(true)
	p.logger.Info("the line is read back from line.odds and feed.events", "selections", p.line.Selections(), "took", time.Since(started).String())
	p.catalog.First(ctx)

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		if err := p.consume(ctx); err != nil {
			return fmt.Errorf("read the feed: %w", err)
		}
		return nil
	})
	group.Go(func() error { p.writer.PassEvery(ctx); return nil })
	group.Go(func() error { p.catalog.Run(ctx); return nil })
	return group.Wait()
}

// close closes what openParts opened; what was never opened is skipped.
func (p *parts) close() {
	if p.producer != nil {
		p.producer.Close()
	}
	if p.catalog != nil {
		if err := p.catalog.Close(); err != nil {
			p.logger.Warn("the connections to Redis not closed", "error", err.Error())
		}
	}
}
