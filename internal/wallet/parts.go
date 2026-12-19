package wallet

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/events"
	"github.com/MoloF/pocketbook/internal/wallet/grpcapi"
	"github.com/MoloF/pocketbook/pkg/grpcx"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/pgpool"
)

// playerHandlers is how many handlers of player.events may work on the
// database at once: two of the background pool's four connections, so the
// relay and the checks always find theirs.
const playerHandlers = 2

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	// requests is the gRPC API's pool, worker the pool of the background but
	// the settlements, settlement the pool of the handlers of
	// settlement.events. Each leads to a PgBouncer alias of its own.
	requests   *pgxpool.Pool
	worker     *pgxpool.Pool
	settlement *pgxpool.Pool

	grpc *grpcx.Server

	line       *betting.Line
	lineReader *events.LineReader
	producer   *kafkax.Producer
	relay      *outbox.Relay
	players    *kafkax.Consumer
	settled    *kafkax.Consumer
	checks     *reconciler
	keys       *keyCleanup
	logger     *slog.Logger
}

// The pools' names in the label pool of their metrics.
const (
	requestsPool   = "requests"
	workerPool     = "worker"
	settlementPool = "settlement"
)

// open connects the service to its database, checks that the shared
// packages' tables are in its schema, and prepares the rest: the gRPC
// server on grpcListener, the metrics on /metrics and a watchdog over every
// loop. Nothing runs yet. On an error nothing is left open.
func open(ctx context.Context, cfg Config, telemetry *obs.Telemetry, grpcListener net.Listener) (p *parts, err error) {
	logger := telemetry.Logger
	p = &parts{logger: logger}
	defer func() {
		if err != nil {
			p.close(logger)
			p = nil
		}
	}()

	if err := p.openPools(ctx, cfg); err != nil {
		return p, err
	}
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return p, err
	}
	appConfig, err := cfg.app()
	if err != nil {
		return p, err
	}

	p.line = betting.NewLine(cfg.LineStaleAfter, time.Now)
	ledgerMetrics := app.NewLedgerMetrics()
	wallet, err := app.NewWallet(appConfig, p.requests, p.line, ledgerMetrics)
	if err != nil {
		return p, err
	}
	api := grpcapi.NewServer(wallet, logger)
	if p.grpc, err = grpcapi.NewGRPCServer(grpcListener, api, logger, telemetry.Tracer(), cfg.GRPCDefaultTimeout, cfg.GRPCMaxConcurrentStreams); err != nil {
		return p, err
	}
	settler, err := p.openBackground(cfg, ledgerMetrics, logger, watchdog)
	if err != nil {
		return p, err
	}

	return p, telemetry.Register(slices.Concat(
		p.checks.metrics(),
		pgpool.Collectors(p.requests, requestsPool),
		pgpool.Collectors(p.worker, workerPool),
		pgpool.Collectors(p.settlement, settlementPool),
		wallet.Collectors(),
		ledgerMetrics.Collectors(),
		p.relay.Collectors(),
		p.players.Collectors(),
		settler.Collectors(),
		p.settled.Collectors(),
		p.lineReader.Collectors(),
		watchdog.Collectors(),
	)...)
}

// openPools opens the three pools and checks that the shared packages'
// tables are where their queries look for them.
func (p *parts) openPools(ctx context.Context, cfg Config) error {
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
		var err error
		if *pool.pool, err = pgpool.Open(ctx, pgpool.Config{DSN: pool.dsn, Variable: pool.name, MaxConns: pool.conns}); err != nil {
			return err
		}
	}
	checkCtx, cancel := context.WithTimeout(ctx, pgpool.ConnectTimeout)
	defer cancel()
	return errors.Join(idem.Check(checkCtx, p.requests), inbox.Check(checkCtx, p.requests), outbox.Check(checkCtx, p.requests))
}

// openBackground prepares the background's loops: the line's reader, the
// outbox relay, the consumers of player.events and settlement.events, the
// ledger's check and the keys' cleanup. It returns the settlements' applier,
// whose metrics are registered with the rest.
func (p *parts) openBackground(cfg Config, ledgerMetrics *app.LedgerMetrics, logger *slog.Logger, watchdog *obs.Watchdog) (*app.Settler, error) {
	topics := cfg.topicsOrStand()
	sasl := cfg.kafkaSASL()
	var err error
	if p.lineReader, err = events.NewLineReader(cfg.KafkaBrokers, sasl, topics.line, p.line, logger, watchdog); err != nil {
		return nil, err
	}
	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers, SASL: sasl}); err != nil {
		return nil, err
	}
	if p.relay, err = outbox.NewRelay(outbox.DefaultRelayConfig(), p.worker, p.producer, logger, watchdog); err != nil {
		return nil, err
	}
	players := events.Topic{Name: topics.players, Group: topics.playersGroup}
	if p.players, err = events.NewPlayerConsumer(cfg.KafkaBrokers, sasl, players, app.NewPlayers(p.worker), playerHandlers, logger, watchdog); err != nil {
		return nil, err
	}
	settler, err := app.NewSettler(app.Topics{Bets: topics.bets, Wallet: topics.wallet}, p.settlement, ledgerMetrics, logger)
	if err != nil {
		return nil, err
	}
	settlements := events.Topic{Name: topics.settlements, Group: topics.settlementsGroup}
	handlers := settlementHandlers(cfg.SettlementPostgresPoolMaxConns)
	if p.settled, err = events.NewSettlementConsumer(cfg.KafkaBrokers, sasl, settlements, settler, handlers, logger, watchdog); err != nil {
		return nil, err
	}
	p.checks = newReconciler(p.worker, cfg.ReconcileInterval, cfg.ReconcileTimeout, logger, watchdog)
	p.keys = newKeyCleanup(p.worker, cfg.keyCleanupEvery(), logger, watchdog)
	return settler, nil
}

// settlementHandlers is how many handlers of settlement.events work on the
// database at once: one fewer than the settlements pool's connections. Only
// the handlers take them, so the pool is never full while each holds one;
// it fills only when a connection is held past its handler, the leak a
// stalled transaction would be, and the soak judges the share in use.
func settlementHandlers(poolSize int32) int {
	return int(poolSize) - 1
}

// run runs the background's loops, each on its own goroutine, until ctx is
// cancelled. A consumer that does not start is logged, and the rest go on.
func (p *parts) run(ctx context.Context) error {
	var group sync.WaitGroup
	group.Go(func() { p.lineReader.Run(ctx) })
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
// up with its topic: until then gRPC health answers NOT_SERVING and
// PlaceBet UNAVAILABLE.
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
