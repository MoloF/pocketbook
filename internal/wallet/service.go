// Package wallet assembles and runs wallet-service: its configuration, the
// wiring of its parts and its run through pkg/svc. It is the service layer,
// above the others: the domain in betting and ledger, the scenarios in app,
// the store, and the transport in grpcapi and events.
package wallet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the spans' service.name, which Tempo finds the service by.
const serviceName = "wallet"

// Config is wallet-service's configuration. cmd/wallet fills it from the
// environment by the tags: env names a field's variable, and envDefault the
// value it gets when the variable is unset or empty. The defaults are
// .env.example's.
//
// The connection strings have no default: they hold a password, which is
// not written in the code, not even the local stand's. Without any of them
// the service does not start.
type Config struct {
	// HTTPAddr is where /healthz and /metrics are served.
	HTTPAddr string `env:"WALLET_HTTP_ADDR" envDefault:"127.0.0.1:8081"`
	// GRPCAddr is where WalletService is served, with gRPC health beside it.
	GRPCAddr string `env:"WALLET_GRPC_ADDR" envDefault:"127.0.0.1:9081"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ProfilesAddress is the URL of Pyroscope, where the service pushes its
	// profiles; empty, the default, profiles nothing.
	ProfilesAddress string `env:"PYROSCOPE_SERVER_ADDRESS"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"WALLET_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// PostgresDSN leads the requests to their PgBouncer alias, under the
	// role that owns the service's schemas: a URL or the key=value form. It
	// never reaches a log line, a span or an error.
	PostgresDSN string `env:"WALLET_POSTGRES_DSN,notEmpty"`
	// PostgresPoolMaxConns is the requests' share of the clients PgBouncer
	// lets in under their alias.
	PostgresPoolMaxConns int32 `env:"WALLET_POSTGRES_POOL_MAX_CONNS" envDefault:"10"`
	// WorkerPostgresDSN leads the background to an alias of its own: the
	// outbox relay, the ledger's check, the handlers of player.events and
	// the keys' cleanup. So the background cannot take the connections bets
	// are placed with. Kept like PostgresDSN.
	WorkerPostgresDSN string `env:"WALLET_WORKER_POSTGRES_DSN,notEmpty"`
	// WorkerPostgresPoolMaxConns is the background pool's size.
	WorkerPostgresPoolMaxConns int32 `env:"WALLET_WORKER_POSTGRES_POOL_MAX_CONNS" envDefault:"4"`
	// SettlementPostgresDSN leads the handlers of settlement.events to an
	// alias of their own, so a burst of settlements after a large match
	// takes neither the requests' connections nor the background's. Kept
	// like PostgresDSN.
	SettlementPostgresDSN string `env:"WALLET_SETTLEMENT_POSTGRES_DSN,notEmpty"`
	// SettlementPostgresPoolMaxConns is the settlements pool's size; one
	// connection fewer is the most handlers at work at once
	// (settlementHandlers).
	SettlementPostgresPoolMaxConns int32 `env:"WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS" envDefault:"4"`
	// ReconcileInterval is how often the ledger's invariants are checked.
	ReconcileInterval time.Duration `env:"WALLET_RECONCILE_INTERVAL" envDefault:"1m"`
	// ReconcileTimeout is how long one check may take before it is given up.
	ReconcileTimeout time.Duration `env:"WALLET_RECONCILE_TIMEOUT" envDefault:"30s"`
	// KafkaBrokers are the addresses Kafka's clients first connect to,
	// separated by commas.
	KafkaBrokers []string `env:"WALLET_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// KafkaSASLUsername and KafkaSASLPassword are the account Kafka's
	// clients sign in with, by SCRAM-SHA-512: both or neither. Without them
	// the clients speak PLAINTEXT, as to the broker of the compose stand.
	KafkaSASLUsername string `env:"WALLET_KAFKA_SASL_USERNAME"`
	KafkaSASLPassword string `env:"WALLET_KAFKA_SASL_PASSWORD"`
	// Currencies are the currencies the service takes, separated by commas.
	Currencies []string `env:"WALLET_CURRENCIES" envDefault:"USD,EUR,USDT"`
	// StakeMin and StakeMax bound a stake as decimal numbers, the same in
	// every currency, for a brand without settings.
	StakeMin string `env:"WALLET_STAKE_MIN" envDefault:"1"`
	StakeMax string `env:"WALLET_STAKE_MAX" envDefault:"1000"`
	// LineStaleAfter is how far behind the copy of the line may be before
	// bets on a selection are refused with LINE_STALE.
	LineStaleAfter time.Duration `env:"WALLET_LINE_STALE_AFTER" envDefault:"5s"`
	// IdempotencyWait is how long a request waits for another one with the
	// same key before it is answered ABORTED.
	IdempotencyWait time.Duration `env:"WALLET_IDEMPOTENCY_WAIT" envDefault:"100ms"`
	// IdempotencyTTL is how long a key is kept.
	IdempotencyTTL time.Duration `env:"WALLET_IDEMPOTENCY_TTL" envDefault:"24h"`
	// GRPCDefaultTimeout is the deadline of a gRPC call whose caller set
	// none: no call waits for ever.
	GRPCDefaultTimeout time.Duration `env:"WALLET_GRPC_DEFAULT_TIMEOUT" envDefault:"5s"`
	// GRPCMaxConcurrentStreams is the most calls the server handles at once
	// on one connection; a call above it waits at its client, within its
	// deadline. Without it the server takes every call a client opens.
	GRPCMaxConcurrentStreams uint32 `env:"WALLET_GRPC_MAX_CONCURRENT_STREAMS" envDefault:"64"`

	// topics are the stand's when the zero value; a test puts its own here.
	// No variable sets them.
	topics topics
	// keyCleanup is the keys' cleanup interval, keyCleanupInterval when
	// zero; a test that waits for the cleanup sets a short one. No variable
	// sets it.
	keyCleanup time.Duration
}

func (c Config) keyCleanupEvery() time.Duration {
	if c.keyCleanup > 0 {
		return c.keyCleanup
	}
	return keyCleanupInterval
}

// topics are the Kafka topics the service reads and writes, and the consumer
// groups of player.events and settlement.events.
type topics struct {
	bets, wallet, line, players, playersGroup, settlements, settlementsGroup string
}

func standTopics() topics {
	defaults := app.DefaultTopics()
	return topics{
		bets:             defaults.Bets,
		wallet:           defaults.Wallet,
		line:             "line.odds",
		players:          "player.events",
		playersGroup:     "wallet-player",
		settlements:      "settlement.events",
		settlementsGroup: app.InboxSettlements,
	}
}

// kafkaSASL is the account of Kafka's clients.
func (c Config) kafkaSASL() kafkax.SASL {
	return kafkax.SASL{Username: c.KafkaSASLUsername, Password: c.KafkaSASLPassword}
}

func (c Config) topicsOrStand() topics {
	if c.topics == (topics{}) {
		return standTopics()
	}
	return c.topics
}

// Validate checks what the types of the fields do not. A broken rule is
// reported under its variable's name.
func (c Config) Validate() error {
	// With no time to stop, every request in flight would be cut off and
	// every queued span lost the moment the service is asked to stop.
	if c.ShutdownTimeout <= 0 {
		return errors.New("WALLET_SHUTDOWN_TIMEOUT: must be positive")
	}
	// No ticker takes such an interval, and a check with no time to run
	// would fail every time: the ledger would never be checked.
	if c.ReconcileInterval <= 0 {
		return errors.New("WALLET_RECONCILE_INTERVAL: must be positive")
	}
	if c.ReconcileTimeout <= 0 {
		return errors.New("WALLET_RECONCILE_TIMEOUT: must be positive")
	}
	// The driver takes a size of zero or less for "not set" and picks one
	// of its own, unrelated to PgBouncer's limits.
	if c.PostgresPoolMaxConns <= 0 {
		return errors.New("WALLET_POSTGRES_POOL_MAX_CONNS: must be positive")
	}
	if c.WorkerPostgresPoolMaxConns <= 0 {
		return errors.New("WALLET_WORKER_POSTGRES_POOL_MAX_CONNS: must be positive")
	}
	// One connection for a handler and one kept free (settlementHandlers).
	if c.SettlementPostgresPoolMaxConns < 2 {
		return errors.New("WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS: must be at least 2")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("WALLET_KAFKA_BROKERS: at least one address is needed")
	}
	if err := c.kafkaSASL().Validate(); err != nil {
		return fmt.Errorf("WALLET_KAFKA_SASL_USERNAME, WALLET_KAFKA_SASL_PASSWORD: %w", err)
	}
	if c.LineStaleAfter <= 0 {
		return errors.New("WALLET_LINE_STALE_AFTER: must be positive")
	}
	if c.GRPCDefaultTimeout <= 0 {
		return errors.New("WALLET_GRPC_DEFAULT_TIMEOUT: must be positive")
	}
	// grpc-go takes zero for "no limit".
	if c.GRPCMaxConcurrentStreams == 0 {
		return errors.New("WALLET_GRPC_MAX_CONCURRENT_STREAMS: must be positive")
	}
	_, err := c.app()
	return err
}

// app returns the scenarios' configuration, with a broken rule under its
// variables' names.
func (c Config) app() (app.Config, error) {
	stakeMin, err := money.Parse(c.StakeMin)
	if err != nil {
		return app.Config{}, fmt.Errorf("WALLET_STAKE_MIN: %w", err)
	}
	stakeMax, err := money.Parse(c.StakeMax)
	if err != nil {
		return app.Config{}, fmt.Errorf("WALLET_STAKE_MAX: %w", err)
	}
	currencies, err := app.ParseCurrencies(c.Currencies)
	if err != nil {
		return app.Config{}, fmt.Errorf("%s: %w", appVariables, err)
	}
	cfg := app.Config{
		Currencies: currencies,
		StakeMin:   stakeMin,
		StakeMax:   stakeMax,
		Topics:     app.Topics{Bets: c.topicsOrStand().bets, Wallet: c.topicsOrStand().wallet},
	}
	cfg.Keys.TTL, cfg.Keys.Wait = c.IdempotencyTTL, c.IdempotencyWait
	if err := cfg.Validate(); err != nil {
		return app.Config{}, fmt.Errorf("%s: %w", appVariables, err)
	}
	return cfg, nil
}

// appVariables are the variables app.Config is made of, which its rules are
// reported under.
const appVariables = "WALLET_CURRENCIES, WALLET_STAKE_MIN, WALLET_STAKE_MAX, WALLET_IDEMPOTENCY_TTL or WALLET_IDEMPOTENCY_WAIT"

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout;
// a database that hangs can add pgpool.CloseTimeout to that.
func Run(ctx context.Context, cfg Config) error {
	listeners, err := svc.Listen(ctx, cfg.HTTPAddr, cfg.GRPCAddr)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, listeners[0], listeners[1])
}

// serve runs the service on the two listeners and closes them before it
// returns: a test listens on free ports and knows their numbers.
func serve(ctx context.Context, cfg Config, httpListener, grpcListener net.Listener) error {
	closeListeners := func() {
		_ = httpListener.Close()
		_ = grpcListener.Close()
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:     serviceName,
		TracesEndpoint:  cfg.TracesEndpoint,
		ProfilesAddress: cfg.ProfilesAddress,
	})
	if err != nil {
		closeListeners()
		return fmt.Errorf("set up telemetry: %w", err)
	}

	parts, err := open(ctx, cfg, telemetry, grpcListener)
	if err != nil {
		closeListeners()
		// No request was traced: there is nothing to export, only the
		// exporter to stop.
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stopCtx)
		return err
	}
	// The calls stop first, then the background, then the pools they read
	// through: work in flight is cancelled with its query, and every
	// connection is back before its pool closes.
	return svc.Serve(ctx, svc.Process{
		Name:            "wallet-service",
		StartAttrs:      []any{"addr", httpListener.Addr().String(), "grpc_addr", grpcListener.Addr().String()},
		Telemetry:       telemetry,
		StopTelemetry:   stopTelemetry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Admin:           httpListener,
		Servers:         []svc.Server{parts.grpc},
		Background:      parts.run,
		Close:           func(context.Context) { parts.close(telemetry.Logger) },
	})
}
