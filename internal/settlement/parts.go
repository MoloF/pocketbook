package settlement

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/internal/settlement/app"
	"github.com/MoloF/pocketbook/internal/settlement/events"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/pgpool"
)

// poolName is the pool label of the pool's metrics, as wallet-service names
// its pools.
const poolName = "settlement"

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

// open connects the service to its database, checks that the shared
// packages' tables are in its schema, and prepares the rest, with the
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

	if err := p.openPool(ctx, cfg); err != nil {
		return p, err
	}
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return p, err
	}
	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers, SASL: cfg.kafkaSASL()}); err != nil {
		return p, err
	}
	if p.relay, err = outbox.NewRelay(outbox.DefaultRelayConfig(), p.pool, p.producer, logger, watchdog); err != nil {
		return p, err
	}
	topics := cfg.topicsOrStand()
	settler := app.NewSettler(topics.settlements, logger)
	results, err := app.NewResults(p.pool, settler, topics.resultsGroup, cfg.BatchSize, watchdog)
	if err != nil {
		return p, err
	}
	bets, err := app.NewBets(p.pool, settler, topics.betsGroup)
	if err != nil {
		return p, err
	}
	if p.results, p.bets, err = openConsumers(cfg, topics, results, bets, logger, watchdog); err != nil {
		return p, err
	}

	return p, telemetry.Register(slices.Concat(
		settler.Collectors(),
		pgpool.Collectors(p.pool, poolName),
		p.relay.Collectors(),
		p.results.Collectors(),
		p.bets.Collectors(),
		results.Collectors(),
		bets.Collectors(),
		watchdog.Collectors(),
	)...)
}

// openPool opens the pool and checks that the shared packages' tables are
// where their queries look for them.
func (p *parts) openPool(ctx context.Context, cfg Config) error {
	var err error
	p.pool, err = pgpool.Open(ctx, pgpool.Config{DSN: cfg.PostgresDSN, Variable: "SETTLEMENT_POSTGRES_DSN", MaxConns: cfg.PostgresPoolMaxConns})
	if err != nil {
		return err
	}
	checkCtx, cancel := context.WithTimeout(ctx, pgpool.ConnectTimeout)
	defer cancel()
	return errors.Join(inbox.Check(checkCtx, p.pool), outbox.Check(checkCtx, p.pool))
}

// openConsumers returns the consumers of feed.results and bet.events, each
// handing its records to its scenario.
func openConsumers(
	cfg Config, topics topics, results *app.Results, bets *app.Bets, logger *slog.Logger, watchdog *obs.Watchdog,
) (resultConsumer, betConsumer *kafkax.Consumer, err error) {
	sasl := cfg.kafkaSASL()
	resultTopic := events.Topic{Name: topics.results, Group: topics.resultsGroup}
	if resultConsumer, err = events.NewResultConsumer(cfg.KafkaBrokers, sasl, resultTopic, results, cfg.ResultHandlers, logger, watchdog); err != nil {
		return nil, nil, err
	}
	betTopic := events.Topic{Name: topics.bets, Group: topics.betsGroup}
	if betConsumer, err = events.NewBetConsumer(cfg.KafkaBrokers, sasl, betTopic, bets, cfg.BetHandlers, logger, watchdog); err != nil {
		return nil, nil, err
	}
	return resultConsumer, betConsumer, nil
}

// run runs the relay and the two consumers, each on its own goroutine,
// until ctx is cancelled. A consumer that does not start is logged, and the
// rest go on.
func (p *parts) run(ctx context.Context) error {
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
	group.Wait()
	return nil
}

// close closes what open opened, the producer and the pool; what was never
// opened is skipped.
func (p *parts) close() {
	if p.producer != nil {
		p.producer.Close()
	}
	if p.pool != nil && !pgpool.Close(p.pool) {
		p.logger.Warn("PostgreSQL connections not closed before shutdown", "pool", poolName, "waited", pgpool.CloseTimeout.String())
	}
}
