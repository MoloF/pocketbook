// Package feedsim assembles and runs feed-simulator, the service that
// publishes a reproducible feed of odds, results and match descriptions to
// Kafka: its configuration, the publisher that paces the scenario at the
// configured rate, and its run through pkg/svc. It is the service layer,
// above the domain in scenario.
package feedsim

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/MoloF/pocketbook/internal/feedsim/scenario"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the spans' service.name: the name Tempo finds the service
// by.
const serviceName = "feed-simulator"

// maxRate is the highest rate the service takes. At this rate one slot of
// the publisher owes 100 messages; a higher one would ask a single send to
// do more than fits into its slot.
const maxRate = 10000

// Config is feed-simulator's configuration. cmd/feed-simulator fills it from
// the environment by the tags: env names a field's variable, and envDefault
// the value it gets when the variable is unset or empty. The defaults are
// .env.example's.
//
// One field has no default: without FEED_SEED there is no scenario to
// publish, and a seed of the code's choosing would make a run that nobody
// asked for look reproducible. The service does not start without it.
type Config struct {
	// Seed is the scenario's seed: one number names a run's whole feed.
	Seed uint64 `env:"FEED_SEED,notEmpty"`
	// Rate is how many updates of odds the feed publishes a second. The
	// results of an event that ends come on top of them.
	Rate int `env:"FEED_RATE" envDefault:"100"`
	// Events is how many events the feed keeps live, Markets how many
	// markets an event has, Selections how many selections a market has.
	Events     int `env:"FEED_EVENTS" envDefault:"50"`
	Markets    int `env:"FEED_MARKETS" envDefault:"5"`
	Selections int `env:"FEED_SELECTIONS" envDefault:"2"`
	// EventLifetime is how long an event lives before its results are
	// published and a new event takes its place. It becomes steps by the
	// rate, as every duration of the scenario does.
	EventLifetime time.Duration `env:"FEED_EVENT_LIFETIME" envDefault:"120s"`
	// SilentShare is the share of events the feed goes silent about once,
	// and Silence is how long such a window lasts. A decimal number
	// between 0 and 1, never a float in the code.
	SilentShare string        `env:"FEED_SILENT_SHARE" envDefault:"0.10"`
	Silence     time.Duration `env:"FEED_SILENCE" envDefault:"20s"`
	// RepeatShare is the share of updates that send their selection's last
	// message again, StaleShare the share that send the version before the
	// current one. Written like SilentShare.
	RepeatShare string `env:"FEED_REPEAT_SHARE" envDefault:"0.05"`
	StaleShare  string `env:"FEED_STALE_SHARE" envDefault:"0.05"`
	// ResultCorrectionShare is the share of markets whose result the feed
	// corrects once: ResultCorrectionDelay after the result's first version
	// it publishes a second one with another outcome, which
	// settlement-service settles again. Written like SilentShare; with 0
	// the feed corrects nothing.
	ResultCorrectionShare string        `env:"FEED_RESULT_CORRECTION_SHARE" envDefault:"0"`
	ResultCorrectionDelay time.Duration `env:"FEED_RESULT_CORRECTION_DELAY" envDefault:"10s"`
	// RawOddsMin and RawOddsMax bound an update's raw odds, both included:
	// decimal numbers with at most two decimals, as the contract carries
	// them.
	RawOddsMin string `env:"FEED_RAW_ODDS_MIN" envDefault:"1.10"`
	RawOddsMax string `env:"FEED_RAW_ODDS_MAX" envDefault:"8.00"`
	// KafkaBrokers are the addresses Kafka's client first connects to,
	// separated by commas.
	KafkaBrokers []string `env:"FEED_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// KafkaSASLUsername and KafkaSASLPassword are the account Kafka's
	// client signs in with, by SCRAM-SHA-512: both or neither. Without them
	// the client speaks PLAINTEXT, as to the broker of the compose stand.
	KafkaSASLUsername string `env:"FEED_KAFKA_SASL_USERNAME"`
	KafkaSASLPassword string `env:"FEED_KAFKA_SASL_PASSWORD"`
	// HTTPAddr is where /healthz and /metrics are served.
	HTTPAddr string `env:"FEED_HTTP_ADDR" envDefault:"127.0.0.1:8083"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"FEED_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces
	// receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ProfilesAddress is the URL of Pyroscope, where the service pushes its
	// profiles; empty, the default, profiles nothing.
	ProfilesAddress string `env:"PYROSCOPE_SERVER_ADDRESS"`

	// topics are the stand's when the zero value; a test puts its own here.
	// No variable sets them.
	topics scenario.Topics
}

func standTopics() scenario.Topics {
	return scenario.Topics{Odds: "feed.odds", Results: "feed.results", Events: "feed.events"}
}

func (c Config) topicsOrStand() scenario.Topics {
	if c.topics == (scenario.Topics{}) {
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
		return errors.New("FEED_SHUTDOWN_TIMEOUT: must be positive")
	}
	// A feed of no updates a second publishes nothing at all, and a slot's
	// quota is counted with the rate.
	if c.Rate < 1 {
		return errors.New("FEED_RATE: must be at least 1")
	}
	if c.Rate > maxRate {
		return fmt.Errorf("FEED_RATE: must be at most %d", maxRate)
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("FEED_KAFKA_BROKERS: at least one address is needed")
	}
	if err := c.kafkaSASL().Validate(); err != nil {
		return fmt.Errorf("FEED_KAFKA_SASL_USERNAME, FEED_KAFKA_SASL_PASSWORD: %w", err)
	}
	_, err := c.params()
	return err
}

// kafkaSASL is the account of Kafka's client.
func (c Config) kafkaSASL() kafkax.SASL {
	return kafkax.SASL{Username: c.KafkaSASLUsername, Password: c.KafkaSASLPassword}
}

// params turns the configuration into the scenario's parameters, with every
// broken rule under its variable's name: the durations become steps by the
// rate, and the shares and the odds become integers, because nothing of the
// feed is a float.
func (c Config) params() (scenario.Params, error) {
	switch {
	case c.Events < 1:
		return scenario.Params{}, errors.New("FEED_EVENTS: must be at least 1")
	case c.Markets < 1:
		return scenario.Params{}, errors.New("FEED_MARKETS: must be at least 1")
	case c.Selections < 1:
		return scenario.Params{}, errors.New("FEED_SELECTIONS: must be at least 1")
	case c.EventLifetime <= 0:
		return scenario.Params{}, errors.New("FEED_EVENT_LIFETIME: must be positive")
	case c.Silence <= 0:
		return scenario.Params{}, errors.New("FEED_SILENCE: must be positive")
	case c.ResultCorrectionDelay <= 0:
		return scenario.Params{}, errors.New("FEED_RESULT_CORRECTION_DELAY: must be positive")
	}

	p := scenario.Params{
		Events:     c.Events,
		Markets:    c.Markets,
		Selections: c.Selections,
		Lifetime:   scenario.Steps(c.EventLifetime, c.Rate),
		// A silence shorter than one step of the rate is no silence: the
		// window is then empty and the feed stays silent about nobody.
		Silence:         scenario.Steps(c.Silence, c.Rate),
		CorrectionDelay: scenario.Steps(c.ResultCorrectionDelay, c.Rate),
	}
	if p.Lifetime < 1 {
		return scenario.Params{}, errors.New("FEED_EVENT_LIFETIME: must be at least one step of FEED_RATE")
	}
	// A correction comes at a step after its result's first version, never
	// with it.
	if p.CorrectionDelay < 1 {
		return scenario.Params{}, errors.New("FEED_RESULT_CORRECTION_DELAY: must be at least one step of FEED_RATE")
	}
	if err := c.parseNumbers(&p); err != nil {
		return scenario.Params{}, err
	}
	return p, nil
}

// parseNumbers reads the shares and the bounds of the raw odds into p.
func (c Config) parseNumbers(p *scenario.Params) error {
	numbers := []struct {
		name, value string
		parse       func(string) (int, error)
		into        *int
	}{
		{"FEED_SILENT_SHARE", c.SilentShare, scenario.ParseShare, &p.SilentParts},
		{"FEED_REPEAT_SHARE", c.RepeatShare, scenario.ParseShare, &p.RepeatParts},
		{"FEED_STALE_SHARE", c.StaleShare, scenario.ParseShare, &p.StaleParts},
		{"FEED_RESULT_CORRECTION_SHARE", c.ResultCorrectionShare, scenario.ParseShare, &p.CorrectionParts},
		{"FEED_RAW_ODDS_MIN", c.RawOddsMin, scenario.ParseOdds, &p.RawOddsMin},
		{"FEED_RAW_ODDS_MAX", c.RawOddsMax, scenario.ParseOdds, &p.RawOddsMax},
	}
	for _, n := range numbers {
		value, err := n.parse(n.value)
		if err != nil {
			return fmt.Errorf("%s: %w", n.name, err)
		}
		*n.into = value
	}
	// Odds of 1 pay the stake back and nothing more; below 1 they pay less
	// than the stake. Neither is odds a book would offer.
	if p.RawOddsMin <= scenario.OddsScale {
		return errors.New("FEED_RAW_ODDS_MIN: must be above 1")
	}
	if p.RawOddsMax < p.RawOddsMin {
		return errors.New("FEED_RAW_ODDS_MAX: must not be below FEED_RAW_ODDS_MIN")
	}
	return nil
}

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	listeners, err := svc.Listen(ctx, cfg.HTTPAddr)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, listeners[0])
}

// feed are the pieces of the service that run between its start and its
// stop.
type feed struct {
	producer  *kafkax.Producer
	publisher *publisher
}

// open prepares the scenario, Kafka's client and the publisher, with the
// metrics on /metrics and a watchdog over every send. Nothing runs yet. On
// an error nothing is left open.
func open(cfg Config, telemetry *obs.Telemetry) (*feed, error) {
	params, err := cfg.params()
	if err != nil {
		return nil, err
	}
	watchdog, err := obs.NewWatchdog(telemetry.Logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return nil, err
	}
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers, SASL: cfg.kafkaSASL()})
	if err != nil {
		return nil, err
	}

	topics := cfg.topicsOrStand()
	publisher := newPublisher(scenario.New(cfg.Seed, params, topics), producer, topics, cfg.Rate, telemetry.Logger, watchdog)
	if err := telemetry.Register(slices.Concat(publisher.collectors(), watchdog.Collectors())...); err != nil {
		producer.Close()
		return nil, err
	}
	return &feed{producer: producer, publisher: publisher}, nil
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

	feed, err := open(cfg, telemetry)
	if err != nil {
		_ = listener.Close()
		// No request was traced: there is nothing to export, only the
		// exporter to stop.
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stopCtx)
		return err
	}
	return svc.Serve(ctx, svc.Process{
		Name:            "feed-simulator",
		StartAttrs:      []any{"addr", listener.Addr().String(), "seed", cfg.Seed, "rate", cfg.Rate},
		Telemetry:       telemetry,
		StopTelemetry:   stopTelemetry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Admin:           listener,
		Background: func(ctx context.Context) error {
			feed.publisher.run(ctx)
			return nil
		},
		// A send in flight is cut off with its context. Once the slots have
		// stopped, the results of the events still live go out in one send,
		// within what is left of the stop's deadline, and Kafka's client
		// closes after it.
		Close: func(ctx context.Context) {
			feed.publisher.finish(ctx)
			feed.producer.Close()
		},
	})
}
