package app

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/grpcx"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/pgpool"
)

// playerHandlers is how many handlers of player.events may work on the
// database at once: two of the four connections of the pool of the
// background, so that the relay and the checks always find theirs
// (DEC-100110).
const playerHandlers = 2

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	// requests is the pool of the gRPC API; worker the pool of everything
	// in the background but the settlements; settlement the pool of the
	// handlers of settlement.events. Each leads to an alias of PgBouncer of
	// its own.
	requests   *pgxpool.Pool
	worker     *pgxpool.Pool
	settlement *pgxpool.Pool

	grpc *grpcx.Server

	line       *betting.Line
	lineReader *lineReader
	producer   *kafkax.Producer
	relay      *outbox.Relay
	players    *kafkax.Consumer
	settler    *betting.Settler
	settled    *kafkax.Consumer
	checks     *reconciler
	keys       *keyCleanup
	logger     *slog.Logger
}

// The names of the three pools of the service in the label pool of their
// metrics.
const (
	requestsPool   = "requests"
	workerPool     = "worker"
	settlementPool = "settlement"
)

// open connects the service to its database, checks that the tables of the
// shared packages are in its schema, and prepares everything else, the gRPC
// server on grpcListener among it, with the metrics on /metrics and a
// watchdog over every loop. Nothing runs yet. On an error nothing is left
// open.
func open(ctx context.Context, cfg Config, telemetry *obs.Telemetry, grpcListener net.Listener) (p *parts, err error) {
	logger := telemetry.Logger
	p = &parts{logger: logger}
	defer func() {
		if err != nil {
			p.close(logger)
			p = nil
		}
	}()

	pools := []struct {
		pool  **pgxpool.Pool
		dsn   string
		conns int32
		name  string
	}{
		{&p.requests, cfg.PostgresDSN, cfg.PostgresPoolMaxConns, "WALLET_POSTGRES_DSN"},
		{&p.worker, cfg.WorkerPostgresDSN, cfg.WorkerPostgresPoolMaxConns, "WALLET_WORKER_POSTGRES_DSN"},
		{&p.settlement, cfg.SettlementPostgresDSN, cfg.SettlementPostgresPoolMaxConns, "WALLET_SETTLEMENT_POSTGRES_DSN"},
	}
	for _, pool := range pools {
		if *pool.pool, err = pgpool.Open(ctx, pgpool.Config{DSN: pool.dsn, Variable: pool.name, MaxConns: pool.conns}); err != nil {
			return p, err
		}
	}
	checkCtx, cancel := context.WithTimeout(ctx, pgpool.ConnectTimeout)
	defer cancel()
	if err := errors.Join(idem.Check(checkCtx, p.requests), inbox.Check(checkCtx, p.requests), outbox.Check(checkCtx, p.requests)); err != nil {
		return p, err
	}

	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return p, err
	}
	topics := cfg.topicsOrStand()
	bettingConfig, err := cfg.betting()
	if err != nil {
		return p, err
	}

	p.line = betting.NewLine(cfg.LineStaleAfter, time.Now)
	if p.lineReader, err = newLineReader(cfg.KafkaBrokers, topics.line, p.line, logger, watchdog); err != nil {
		return p, err
	}
	api, err := betting.NewServer(bettingConfig, p.requests, p.line, logger)
	if err != nil {
		return p, err
	}
	if p.grpc, err = NewGRPCServer(grpcListener, api, logger, telemetry.Tracer(), cfg.GRPCDefaultTimeout, cfg.GRPCMaxConcurrentStreams); err != nil {
		return p, err
	}

	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers}); err != nil {
		return p, err
	}
	if p.relay, err = outbox.NewRelay(outbox.DefaultRelayConfig(), p.worker, p.producer, logger, watchdog); err != nil {
		return p, err
	}
	if p.players, err = newPlayerConsumer(cfg.KafkaBrokers, topics, p.worker, logger, watchdog); err != nil {
		return p, err
	}
	betTopics := betting.Topics{Bets: topics.bets, Wallet: topics.wallet}
	if p.settler, err = betting.NewSettler(betTopics, p.settlement, logger); err != nil {
		return p, err
	}
	if p.settled, err = newSettlementConsumer(cfg.KafkaBrokers, topics, p.settler, settlementHandlers(cfg.SettlementPostgresPoolMaxConns), logger, watchdog); err != nil {
		return p, err
	}
	p.checks = newReconciler(p.worker, cfg.ReconcileInterval, cfg.ReconcileTimeout, logger, watchdog)
	p.keys = newKeyCleanup(p.worker, cfg.keyCleanupEvery(), logger, watchdog)

	metrics := slices.Concat(
		p.checks.metrics(),
		pgpool.Collectors(p.requests, requestsPool),
		pgpool.Collectors(p.worker, workerPool),
		pgpool.Collectors(p.settlement, settlementPool),
		api.Collectors(),
		p.relay.Collectors(),
		p.players.Collectors(),
		p.settler.Collectors(),
		p.settled.Collectors(),
		p.lineReader.collectors(),
		[]prometheus.Collector{lineLag(p.line), lineSelections(p.line)},
		watchdog.Collectors(),
	)
	if err := telemetry.Register(metrics...); err != nil {
		return p, err
	}
	return p, nil
}

// newPlayerConsumer returns the consumer of player.events: the group of the
// service, which applies every state of a player to its projection.
func newPlayerConsumer(brokers []string, topics topics, pool *pgxpool.Pool, logger *slog.Logger, watchdog *obs.Watchdog) (*kafkax.Consumer, error) {
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.Group, cfg.Topics = brokers, topics.playersGroup, []string{topics.players}
	consumer, err := kafkax.NewConsumer(cfg, logger, watchdog)
	if err != nil {
		return nil, err
	}
	turns := kafkax.NewTurns(playerHandlers)
	err = kafkax.Handle(consumer, func(ctx context.Context, event *playerv1.PlayerUpdated) error {
		return turns.Run(ctx, func() error {
			_, err := betting.ApplyPlayer(ctx, pool, event)
			if errors.Is(err, betting.ErrInvalidPlayer) {
				return kafkax.Permanent(err)
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	return consumer, nil
}

// settlementHandlers is how many handlers of settlement.events work on the
// database at once: one fewer than the connections of the pool of the
// settlements. Only the handlers take its connections, so the pool is never
// full while each holds one; it fills only when a connection is held past
// its handler, the leak a stalled transaction would be, and the share of the
// pool in use the soak judges shows that. DEC-100137 caps the handlers at 4,
// the size of the pool.
func settlementHandlers(poolSize int32) int {
	return int(poolSize) - 1
}

// newSettlementConsumer returns the consumer of settlement.events: the group
// of the service, which applies the settlements to the bets. No more than
// handlers of them work at once, one connection of the pool of the
// settlements each; the others wait here, not in the pool.
func newSettlementConsumer(brokers []string, topics topics, settler *betting.Settler, handlers int, logger *slog.Logger, watchdog *obs.Watchdog) (*kafkax.Consumer, error) {
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.Group, cfg.Topics = brokers, topics.settlementsGroup, []string{topics.settlements}
	consumer, err := kafkax.NewConsumer(cfg, logger, watchdog)
	if err != nil {
		return nil, err
	}
	turns := kafkax.NewTurns(handlers)
	err = kafkax.Handle(consumer, func(ctx context.Context, event *settlementv1.BetSettled) error {
		return turns.Run(ctx, func() error {
			err := settler.Apply(ctx, event)
			if errors.Is(err, betting.ErrInvalidSettlement) {
				return kafkax.Permanent(err)
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	return consumer, nil
}

// lineLag is projection_lag_seconds of the copy of the line, read from it at
// every scrape.
func lineLag(line *betting.Line) prometheus.Collector {
	return prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "projection_lag_seconds",
		Help:        "How far behind its topic a projection is: the time since the last message read of the partition furthest behind, zero when the reader is at the end of every partition.",
		ConstLabels: prometheus.Labels{"projection": "line"},
	}, func() float64 { return line.Lag().Seconds() })
}

// lineSelections is line_selections of the copy of the line: what it holds
// in memory, bounded by the tombstones line-service writes.
func lineSelections(line *betting.Line) prometheus.Collector {
	return prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "line_selections",
		Help: "Selections the copy of the line holds in memory.",
	}, func() float64 { return float64(line.Selections()) })
}

// run runs the loops of the background, each on a goroutine of its own,
// until ctx is cancelled. A consumer that does not start is logged, and the
// rest go on.
func (p *parts) run(ctx context.Context) error {
	var group sync.WaitGroup
	group.Go(func() { p.lineReader.run(ctx) })
	group.Go(func() { p.waitForTheLine(ctx) })
	group.Go(func() { p.relay.Run(ctx) })
	group.Go(func() {
		if err := p.players.Run(ctx); err != nil {
			p.logger.Error("the consumer of player.events did not start", "error", err.Error())
		}
	})
	group.Go(func() {
		if err := p.settled.Run(ctx); err != nil {
			p.logger.Error("the consumer of settlement.events did not start", "error", err.Error())
		}
	})
	group.Go(func() { p.checks.run(ctx) })
	group.Go(func() { p.keys.run(ctx) })
	group.Wait()
	return nil
}

// waitForTheLine opens the API to bets once the copy of the line has caught
// up with its topic: until then the gRPC health service answers NOT_SERVING
// and PlaceBet UNAVAILABLE (DEC-100112).
func (p *parts) waitForTheLine(ctx context.Context) {
	select {
	case <-p.line.Ready():
		p.grpc.SetServing(true)
		p.logger.Info("the line is read up to date: the service takes bets")
	case <-ctx.Done():
	}
}

// close closes what open opened, the producer and the pools; what was never
// opened is skipped.
func (p *parts) close(logger *slog.Logger) {
	if p.producer != nil {
		p.producer.Close()
	}
	for _, pool := range []struct {
		pool *pgxpool.Pool
		name string
	}{{p.requests, requestsPool}, {p.worker, workerPool}, {p.settlement, settlementPool}} {
		if pool.pool != nil && !pgpool.Close(pool.pool) {
			logger.Warn("PostgreSQL connections not closed before shutdown", "pool", pool.name, "waited", pgpool.CloseTimeout.String())
		}
	}
}
