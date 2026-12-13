package line

import (
	"errors"
	"fmt"
	"time"

	"github.com/shopspring/decimal"

	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// Config is the configuration of line-service. cmd/line fills it from the
// environment by the tags: env names the variable of a field and envDefault
// the value the field gets when the variable is unset or empty. The defaults
// are the values of .env.example.
//
// The password of Redis has no default: a password is not written in the
// code, not even the one of the local stand. Without it the service does not
// start.
type Config struct {
	// HTTPAddr is the address /healthz and /metrics are served on.
	HTTPAddr string `env:"LINE_HTTP_ADDR" envDefault:"127.0.0.1:8082"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop.
	ShutdownTimeout time.Duration `env:"LINE_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// KafkaBrokers are the addresses the clients of Kafka first connect to,
	// separated by commas.
	KafkaBrokers []string `env:"LINE_KAFKA_BROKERS" envDefault:"localhost:9092"`

	// Margin is the margin of the house, a decimal number: the line offers
	// raw / (1 + margin), rounded down to two places. A new margin holds from
	// the next update of each selection.
	Margin string `env:"LINE_MARGIN" envDefault:"0.05"`
	// SuspendAfter is how long the feed may be silent about a match before
	// its open selections are suspended.
	SuspendAfter time.Duration `env:"LINE_SUSPEND_AFTER" envDefault:"10s"`
	// RemoveAfter is how long a closed market stays in the line before it
	// is forgotten, its selections with a tombstone each.
	RemoveAfter time.Duration `env:"LINE_REMOVE_AFTER" envDefault:"30s"`
	// ForgetAfter is how long the feed may be silent about a match before
	// the match is forgotten, its selections with a tombstone each: a match
	// that never gets its result would stay suspended for ever (DEC-100118).
	// The feed must not be silent about a live match for so long: longer
	// than FEED_SILENCE of feed-simulator.
	ForgetAfter time.Duration `env:"LINE_FORGET_AFTER" envDefault:"10m"`

	// CatalogSyncInterval is how often the changes of the line are written
	// to the catalog in Redis.
	CatalogSyncInterval time.Duration `env:"LINE_CATALOG_SYNC_INTERVAL" envDefault:"1s"`
	// NamesTTL is how long the names of a match and of its selections stay
	// in Redis for the history of bets once they are written (DEC-100165).
	// Thirty days in the code; the stand, whose Redis is small and shared,
	// keeps them six hours (DEC-100174).
	NamesTTL time.Duration `env:"LINE_NAMES_TTL" envDefault:"720h"`
	// RedisAddr is the address of the shared Redis of the stand.
	RedisAddr string `env:"LINE_REDIS_ADDR" envDefault:"localhost:6379"`
	// RedisUser is the ACL user of the service: it may touch the keys of the
	// catalog with the commands the catalog needs and nothing else.
	RedisUser string `env:"LINE_REDIS_USER" envDefault:"line"`
	// RedisPassword is the password of RedisUser. The value never reaches a
	// log line, a span or an error.
	RedisPassword string `env:"LINE_REDIS_PASSWORD,notEmpty"`
	// RedisPoolSize is the most connections the service opens to Redis: its
	// share of the maxclients of the shared Redis (redis.conf), which the
	// pools of all the users fit into.
	RedisPoolSize int `env:"LINE_REDIS_POOL_SIZE" envDefault:"4"`
	// RedisTimeout is the time one connection, read or write to Redis has.
	RedisTimeout time.Duration `env:"LINE_REDIS_TIMEOUT" envDefault:"2s"`

	// topics are the topics of the stand when the zero value; a test puts
	// topics of its own here. No variable sets them.
	topics topics
}

// topics are the Kafka topics the service reads and writes, and the
// consumer group it reads the feed with.
type topics struct {
	odds, results, events, line, group string
}

// standTopics are the topics of MEC-KAFKA.
func standTopics() topics {
	return topics{odds: "feed.odds", results: "feed.results", events: "feed.events", line: "line.odds", group: "line"}
}

func (c Config) topicsOrStand() topics {
	if c.topics == (topics{}) {
		return standTopics()
	}
	return c.topics
}

// Validate checks the rules a value has to hold beyond having the type of its
// field. A broken rule is reported under the name of the environment variable.
func (c Config) Validate() error {
	if c.ShutdownTimeout <= 0 {
		return errors.New("LINE_SHUTDOWN_TIMEOUT: must be positive")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("LINE_KAFKA_BROKERS: at least one address is needed")
	}
	if _, err := c.margin(); err != nil {
		return err
	}
	// The line is looked over once a second: a shorter silence would be
	// judged a second late all the same.
	if c.SuspendAfter < passInterval {
		return fmt.Errorf("LINE_SUSPEND_AFTER: must be at least %s", passInterval)
	}
	// After a failure the consumer of the feed brings again what it had not
	// committed: what came in the last commit interval, and in the time a
	// commit may take. A market forgotten sooner than that could be brought
	// back by such a repeat.
	consumer := kafkax.DefaultConsumerConfig()
	if repeat := consumer.CommitInterval + consumer.CommitTimeout; c.RemoveAfter <= repeat {
		return fmt.Errorf("LINE_REMOVE_AFTER: must be longer than %s, the commit interval and the commit timeout of the consumer of the feed", repeat)
	}
	// A silent match is suspended first and forgotten long after; and a
	// closed market goes by its own pause, not by the silence that follows
	// the end of its match.
	if c.ForgetAfter <= c.SuspendAfter || c.ForgetAfter <= c.RemoveAfter {
		return errors.New("LINE_FORGET_AFTER: must be longer than LINE_SUSPEND_AFTER and LINE_REMOVE_AFTER")
	}
	if c.CatalogSyncInterval <= 0 {
		return errors.New("LINE_CATALOG_SYNC_INTERVAL: must be positive")
	}
	// Redis keeps a time to live in whole milliseconds; a name that lived
	// less than a second would be gone before a page asked for it.
	if c.NamesTTL < time.Second {
		return errors.New("LINE_NAMES_TTL: must be at least 1s")
	}
	if c.RedisAddr == "" {
		return errors.New("LINE_REDIS_ADDR: must not be empty")
	}
	if c.RedisUser == "" {
		return errors.New("LINE_REDIS_USER: must not be empty")
	}
	if c.RedisPoolSize < 1 {
		return errors.New("LINE_REDIS_POOL_SIZE: must be at least 1")
	}
	if c.RedisTimeout <= 0 {
		return errors.New("LINE_REDIS_TIMEOUT: must be positive")
	}
	return nil
}

func (c Config) margin() (decimal.Decimal, error) {
	margin, err := parseMargin(c.Margin)
	if err != nil {
		return decimal.Decimal{}, fmt.Errorf("LINE_MARGIN: %w", err)
	}
	return margin, nil
}
