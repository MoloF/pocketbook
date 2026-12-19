// Package line assembles and runs line-service: its configuration, the
// wiring of its parts and its run through pkg/svc. It is the service layer,
// above the others: the domain in line, the scenarios in app, the catalog
// in Redis in catalog and the Kafka transport in events.
package line

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/shopspring/decimal"

	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the spans' service.name.
const serviceName = "line"

// Config is line-service's configuration. cmd/line fills it from the
// environment by the tags: env names a field's variable, and envDefault the
// value it gets when the variable is unset or empty. The defaults are
// .env.example's.
//
// Redis's password has no default: a password is not written in the code,
// not even the local stand's. Without it the service does not start.
type Config struct {
	// HTTPAddr is where /healthz and /metrics are served.
	HTTPAddr string `env:"LINE_HTTP_ADDR" envDefault:"127.0.0.1:8082"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ProfilesAddress is the URL of Pyroscope, where the service pushes its
	// profiles; empty, the default, profiles nothing.
	ProfilesAddress string `env:"PYROSCOPE_SERVER_ADDRESS"`
	// ShutdownTimeout is the time the service has to stop.
	ShutdownTimeout time.Duration `env:"LINE_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// KafkaBrokers are the addresses Kafka's clients first connect to,
	// separated by commas.
	KafkaBrokers []string `env:"LINE_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// KafkaSASLUsername and KafkaSASLPassword are the account Kafka's
	// clients sign in with, by SCRAM-SHA-512: both or neither. Without them
	// the clients speak PLAINTEXT, as to the broker of the compose stand.
	KafkaSASLUsername string `env:"LINE_KAFKA_SASL_USERNAME"`
	KafkaSASLPassword string `env:"LINE_KAFKA_SASL_PASSWORD"`

	// Margin is the house's margin, a decimal number: the line offers
	// raw / (1 + margin), rounded down to two places. A new margin holds
	// from each selection's next update.
	Margin string `env:"LINE_MARGIN" envDefault:"0.05"`
	// SuspendAfter is how long the feed may be silent about a match before
	// its open selections are suspended.
	SuspendAfter time.Duration `env:"LINE_SUSPEND_AFTER" envDefault:"10s"`
	// RemoveAfter is how long a closed market stays in the line before it
	// is forgotten, its selections with a tombstone each.
	RemoveAfter time.Duration `env:"LINE_REMOVE_AFTER" envDefault:"30s"`
	// ForgetAfter is how long the feed may be silent about a match before
	// the match is forgotten, its selections with a tombstone each: a match
	// that never gets its result would stay suspended for ever. The feed
	// must not be silent about a live match for so long: longer than
	// feed-simulator's FEED_SILENCE.
	ForgetAfter time.Duration `env:"LINE_FORGET_AFTER" envDefault:"10m"`

	// CatalogSyncInterval is how often the line's changes are written to
	// the catalog in Redis.
	CatalogSyncInterval time.Duration `env:"LINE_CATALOG_SYNC_INTERVAL" envDefault:"1s"`
	// NamesTTL is how long the names of a match and of its selections stay
	// in Redis for the bet history once they are written. Thirty days in
	// the code; the stand, whose Redis is small and shared, keeps them six
	// hours.
	NamesTTL time.Duration `env:"LINE_NAMES_TTL" envDefault:"720h"`
	// RedisAddr is the address of the stand's shared Redis.
	RedisAddr string `env:"LINE_REDIS_ADDR" envDefault:"localhost:6379"`
	// RedisUser is the service's ACL user: it may touch the catalog's keys
	// with the commands the catalog needs and nothing else.
	RedisUser string `env:"LINE_REDIS_USER" envDefault:"line"`
	// RedisPassword is RedisUser's password. The value never reaches a log
	// line, a span or an error.
	RedisPassword string `env:"LINE_REDIS_PASSWORD,notEmpty"`
	// RedisPoolSize is the most connections the service opens to Redis:
	// its share of the shared Redis's maxclients (redis.conf), which every
	// user's pool fits into.
	RedisPoolSize int `env:"LINE_REDIS_POOL_SIZE" envDefault:"4"`
	// RedisTimeout is the time one connection, read or write to Redis has.
	RedisTimeout time.Duration `env:"LINE_REDIS_TIMEOUT" envDefault:"2s"`

	// topics are the stand's when the zero value; a test puts its own here.
	// No variable sets them.
	topics topics
}

// topics are the Kafka topics the service reads and writes, and the
// consumer group it reads the feed in.
type topics struct {
	odds, results, events, line, group string
}

func standTopics() topics {
	return topics{odds: "feed.odds", results: "feed.results", events: "feed.events", line: "line.odds", group: "line"}
}

func (c Config) topicsOrStand() topics {
	if c.topics == (topics{}) {
		return standTopics()
	}
	return c.topics
}

// kafkaSASL is the account of Kafka's clients.
func (c Config) kafkaSASL() kafkax.SASL {
	return kafkax.SASL{Username: c.KafkaSASLUsername, Password: c.KafkaSASLPassword}
}

// Validate checks what the types of the fields do not. A broken rule is
// reported under its variable's name.
func (c Config) Validate() error {
	if c.ShutdownTimeout <= 0 {
		return errors.New("LINE_SHUTDOWN_TIMEOUT: must be positive")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("LINE_KAFKA_BROKERS: at least one address is needed")
	}
	if err := c.kafkaSASL().Validate(); err != nil {
		return fmt.Errorf("LINE_KAFKA_SASL_USERNAME, LINE_KAFKA_SASL_PASSWORD: %w", err)
	}
	if _, err := c.margin(); err != nil {
		return err
	}
	if err := c.validatePauses(); err != nil {
		return err
	}
	return c.validateCatalog()
}

// validatePauses checks the pauses of the line against each other and
// against the pass and the feed's consumer.
func (c Config) validatePauses() error {
	// A shorter silence would be judged a pass late all the same.
	if c.SuspendAfter < line.PassInterval {
		return fmt.Errorf("LINE_SUSPEND_AFTER: must be at least %s", line.PassInterval)
	}
	// After a failure the feed's consumer brings again what it had not
	// committed: what came in the last commit interval, and in the time a
	// commit may take. A market forgotten sooner than that could be brought
	// back by such a repeat.
	consumer := kafkax.DefaultConsumerConfig()
	if repeat := consumer.CommitInterval + consumer.CommitTimeout; c.RemoveAfter <= repeat {
		return fmt.Errorf("LINE_REMOVE_AFTER: must be longer than %s, the commit interval and the commit timeout of the consumer of the feed", repeat)
	}
	// A silent match is suspended first and forgotten long after; and a
	// closed market goes by its own pause, not by the silence that follows
	// its match's end.
	if c.ForgetAfter <= c.SuspendAfter || c.ForgetAfter <= c.RemoveAfter {
		return errors.New("LINE_FORGET_AFTER: must be longer than LINE_SUSPEND_AFTER and LINE_REMOVE_AFTER")
	}
	return nil
}

// validateCatalog checks the catalog's syncs and its Redis.
func (c Config) validateCatalog() error {
	switch {
	case c.CatalogSyncInterval <= 0:
		return errors.New("LINE_CATALOG_SYNC_INTERVAL: must be positive")
	// Redis keeps a time to live in whole milliseconds; a name that lived
	// less than a second would be gone before a page asked for it.
	case c.NamesTTL < time.Second:
		return errors.New("LINE_NAMES_TTL: must be at least 1s")
	case c.RedisAddr == "":
		return errors.New("LINE_REDIS_ADDR: must not be empty")
	case c.RedisUser == "":
		return errors.New("LINE_REDIS_USER: must not be empty")
	case c.RedisPoolSize < 1:
		return errors.New("LINE_REDIS_POOL_SIZE: must be at least 1")
	case c.RedisTimeout <= 0:
		return errors.New("LINE_REDIS_TIMEOUT: must be positive")
	}
	return nil
}

func (c Config) margin() (decimal.Decimal, error) {
	margin, err := line.ParseMargin(c.Margin)
	if err != nil {
		return decimal.Decimal{}, fmt.Errorf("LINE_MARGIN: %w", err)
	}
	return margin, nil
}

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	listeners, err := svc.Listen(ctx, cfg.HTTPAddr)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, listeners[0])
}

// serve runs the service on the listener and closes it before returning: a
// test listens on a free port and knows its number.
func serve(ctx context.Context, cfg Config, listener net.Listener) error {
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:     serviceName,
		TracesEndpoint:  cfg.TracesEndpoint,
		ProfilesAddress: cfg.ProfilesAddress,
	})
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
