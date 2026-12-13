// Package feedsim assembles and runs feed-simulator: the service that
// publishes a reproducible feed of odds, results and descriptions of the
// matches to Kafka.
package feedsim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// serviceName is the service.name of the spans: the name the service is
// searched by in Tempo.
const serviceName = "feed-simulator"

// Timeouts of the HTTP server. Without them a client that stops sending its
// request or reading its response holds a connection and a goroutine for as
// long as it likes.
const (
	// readTimeout covers the whole request, headers and body.
	readTimeout = 5 * time.Second
	// writeTimeout covers the response, from the end of the request headers.
	writeTimeout = 10 * time.Second
	// idleTimeout is how long a kept-alive connection may wait for its next
	// request.
	idleTimeout = time.Minute
)

// maxRate is the highest rate the service takes. At this rate one slot of
// the publisher owes 100 messages; a higher one would ask a single send to
// do more than fits into its slot.
const maxRate = 10000

// The topics of the feed (MEC-KAFKA). The feed carries no status of a
// market: line-service decides the status itself, from the silence of the
// feed and from the result of the market (DEC-100114).
const (
	oddsTopic    = "feed.odds"
	resultsTopic = "feed.results"
	eventsTopic  = "feed.events"
)

// Config is the configuration of feed-simulator. cmd/feed-simulator fills it
// from the environment by the tags: env names the variable of a field and
// envDefault the value the field gets when the variable is unset or empty.
// The defaults are the values of .env.example.
//
// One field has no default: without FEED_SEED there is no scenario to
// publish, and a seed of the code's choosing would make a run that nobody
// asked for look reproducible. The service does not start without it.
type Config struct {
	// Seed is the seed of the scenario: one number names the whole feed of
	// a run.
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
	// RepeatShare is the share of updates that send the last message of
	// their selection again, StaleShare the share that send the version
	// before the current one. Written like SilentShare.
	RepeatShare string `env:"FEED_REPEAT_SHARE" envDefault:"0.05"`
	StaleShare  string `env:"FEED_STALE_SHARE" envDefault:"0.05"`
	// ResultCorrectionShare is the share of markets whose result the feed
	// corrects once: ResultCorrectionDelay after the first version of the
	// result it publishes a second one with another outcome, which
	// settlement-service settles again. Written like SilentShare; with 0
	// the feed corrects nothing.
	ResultCorrectionShare string        `env:"FEED_RESULT_CORRECTION_SHARE" envDefault:"0"`
	ResultCorrectionDelay time.Duration `env:"FEED_RESULT_CORRECTION_DELAY" envDefault:"10s"`
	// RawOddsMin and RawOddsMax bound the raw odds of an update, both
	// included: decimal numbers with at most two decimals, as the contract
	// carries them.
	RawOddsMin string `env:"FEED_RAW_ODDS_MIN" envDefault:"1.10"`
	RawOddsMax string `env:"FEED_RAW_ODDS_MAX" envDefault:"8.00"`
	// KafkaBrokers are the addresses the client of Kafka first connects to,
	// separated by commas.
	KafkaBrokers []string `env:"FEED_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// HTTPAddr is the address /healthz and /metrics are served on.
	HTTPAddr string `env:"FEED_HTTP_ADDR" envDefault:"127.0.0.1:8083"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"FEED_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces
	// receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`

	// topics are the topics of the stand when the zero value; a test puts
	// topics of its own here. No variable sets them.
	topics topics
}

// topics are the three Kafka topics the feed writes.
type topics struct {
	odds, results, events string
}

// standTopics are the topics of MEC-KAFKA.
func standTopics() topics {
	return topics{odds: oddsTopic, results: resultsTopic, events: eventsTopic}
}

func (c Config) topicsOrStand() topics {
	if c.topics == (topics{}) {
		return standTopics()
	}
	return c.topics
}

// Validate checks the rules a value has to hold beyond having the type of
// its field. A broken rule is reported under the name of the environment
// variable.
func (c Config) Validate() error {
	// With no time to stop, every request in flight would be cut off and
	// every queued span lost the moment the service is asked to stop.
	if c.ShutdownTimeout <= 0 {
		return errors.New("FEED_SHUTDOWN_TIMEOUT: must be positive")
	}
	// A feed of no updates a second publishes nothing at all, and the
	// quota of a slot is counted with the rate.
	if c.Rate < 1 {
		return errors.New("FEED_RATE: must be at least 1")
	}
	if c.Rate > maxRate {
		return fmt.Errorf("FEED_RATE: must be at most %d", maxRate)
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("FEED_KAFKA_BROKERS: at least one address is needed")
	}
	_, err := c.params()
	return err
}

// params turns the configuration into the parameters of the scenario, with
// every broken rule under the name of its variable: the durations become
// steps by the rate, and the shares and the odds become integers, because
// nothing of the feed is a float.
func (c Config) params() (params, error) {
	switch {
	case c.Events < 1:
		return params{}, errors.New("FEED_EVENTS: must be at least 1")
	case c.Markets < 1:
		return params{}, errors.New("FEED_MARKETS: must be at least 1")
	case c.Selections < 1:
		return params{}, errors.New("FEED_SELECTIONS: must be at least 1")
	case c.EventLifetime <= 0:
		return params{}, errors.New("FEED_EVENT_LIFETIME: must be positive")
	case c.Silence <= 0:
		return params{}, errors.New("FEED_SILENCE: must be positive")
	case c.ResultCorrectionDelay <= 0:
		return params{}, errors.New("FEED_RESULT_CORRECTION_DELAY: must be positive")
	}

	p := params{
		Events:     c.Events,
		Markets:    c.Markets,
		Selections: c.Selections,
		Lifetime:   steps(c.EventLifetime, c.Rate),
		// A silence shorter than one step of the rate is no silence: the
		// window is then empty and the feed stays silent about nobody.
		Silence:         steps(c.Silence, c.Rate),
		CorrectionDelay: steps(c.ResultCorrectionDelay, c.Rate),
	}
	if p.Lifetime < 1 {
		return params{}, errors.New("FEED_EVENT_LIFETIME: must be at least one step of FEED_RATE")
	}
	// A correction comes at a step after the first version of its result,
	// never with it.
	if p.CorrectionDelay < 1 {
		return params{}, errors.New("FEED_RESULT_CORRECTION_DELAY: must be at least one step of FEED_RATE")
	}

	var err error
	if p.SilentParts, err = parseShare("FEED_SILENT_SHARE", c.SilentShare); err != nil {
		return params{}, err
	}
	if p.RepeatParts, err = parseShare("FEED_REPEAT_SHARE", c.RepeatShare); err != nil {
		return params{}, err
	}
	if p.StaleParts, err = parseShare("FEED_STALE_SHARE", c.StaleShare); err != nil {
		return params{}, err
	}
	if p.CorrectionParts, err = parseShare("FEED_RESULT_CORRECTION_SHARE", c.ResultCorrectionShare); err != nil {
		return params{}, err
	}
	if p.RawOddsMin, err = parseOdds("FEED_RAW_ODDS_MIN", c.RawOddsMin); err != nil {
		return params{}, err
	}
	if p.RawOddsMax, err = parseOdds("FEED_RAW_ODDS_MAX", c.RawOddsMax); err != nil {
		return params{}, err
	}
	// Odds of 1 pay the stake back and nothing more; below 1 they pay less
	// than the stake. Neither is odds a book would offer.
	if p.RawOddsMin <= oddsScale {
		return params{}, errors.New("FEED_RAW_ODDS_MIN: must be above 1")
	}
	if p.RawOddsMax < p.RawOddsMin {
		return params{}, errors.New("FEED_RAW_ODDS_MAX: must not be below FEED_RAW_ODDS_MIN")
	}
	return p, nil
}

// steps turns a duration into steps of the feed: the rate counts steps a
// second, so 120s at 100 steps a second is 12 000 steps. The seconds and
// the rest of the duration are multiplied apart, so that a long duration at
// a high rate does not overflow.
func steps(d time.Duration, rate int) int {
	return int(int64(d/time.Second)*int64(rate) + int64(d%time.Second)*int64(rate)/int64(time.Second))
}

// parseShare reads a share of the configuration as parts per shareScale:
// "0.10" is 1000.
func parseShare(name, value string) (int, error) {
	parts, err := parseScaled(value, shareScale)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	if parts > shareScale {
		return 0, fmt.Errorf("%s: must be between 0 and 1", name)
	}
	return parts, nil
}

// parseOdds reads a bound of the raw odds as hundredths: "1.85" is 185.
func parseOdds(name, value string) (int, error) {
	hundredths, err := parseScaled(value, oddsScale)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return hundredths, nil
}

// parseScaled reads a decimal number without a sign as a whole number of
// the smallest unit of scale: with scale 100, "1.85" is 185 and "2" is 200.
// A number with more decimals than the scale holds is an error and not a
// rounded value: a feed that rounds its own parameters cannot be explained.
func parseScaled(value string, scale int) (int, error) {
	decimals := 0
	for unit := scale; unit > 1; unit /= 10 {
		decimals++
	}

	integer, fraction, hasPoint := strings.Cut(value, ".")
	if !isDigits(integer) || (hasPoint && !isDigits(fraction)) {
		return 0, fmt.Errorf("%q is not a decimal number", value)
	}
	if len(fraction) > decimals {
		return 0, fmt.Errorf("%q has more than %d digits after the point", value, decimals)
	}

	scaled, err := strconv.Atoi(integer + fraction + strings.Repeat("0", decimals-len(fraction)))
	if err != nil {
		return 0, fmt.Errorf("%q is not a number this machine can hold", value)
	}
	return scaled, nil
}

// isDigits reports whether s is one or more of the characters 0 to 9.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", cfg.HTTPAddr, err)
	}
	return serve(ctx, cfg, listener)
}

// feed are the pieces of the service that run between its start and its
// stop.
type feed struct {
	producer  *kafkax.Producer
	publisher *publisher
}

// open prepares the scenario, the client of Kafka and the publisher, with
// the metrics on /metrics and a watchdog over every send. Nothing runs yet.
// On an error nothing is left open.
func open(cfg Config, telemetry *obs.Telemetry) (*feed, error) {
	params, err := cfg.params()
	if err != nil {
		return nil, err
	}
	watchdog, err := obs.NewWatchdog(telemetry.Logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return nil, err
	}
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers})
	if err != nil {
		return nil, err
	}

	topics := cfg.topicsOrStand()
	publisher := newPublisher(newScenario(cfg.Seed, params, topics), producer, topics, cfg.Rate, telemetry.Logger, watchdog)
	if err := telemetry.Register(slices.Concat(publisher.collectors(), watchdog.Collectors())...); err != nil {
		producer.Close()
		return nil, err
	}
	return &feed{producer: producer, publisher: publisher}, nil
}

// serve runs the service on the listener and closes it before returning.
// Run is split in two so that a test can listen on a free port and know its
// number.
func serve(ctx context.Context, cfg Config, listener net.Listener) error {
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:    serviceName,
		TracesEndpoint: cfg.TracesEndpoint,
	})
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	logger := telemetry.Logger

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

	// The publisher has a context of its own: it also has to stop when the
	// server fails and ctx is never cancelled.
	publishCtx, stopPublishing := context.WithCancel(ctx)
	published := make(chan struct{})
	go func() {
		defer close(published)
		feed.publisher.run(publishCtx)
	}()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", http.HandlerFunc(healthz)))
	mux.Handle("GET /metrics", telemetry.MetricsHandler())

	server := &http.Server{
		Handler:      mux,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		IdleTimeout:  idleTimeout,
		// net/http reports its own errors as plain text on stderr unless it
		// is given a logger; the service has one JSON log stream.
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	// serveErr is written by the goroutine below and read only after served
	// is closed.
	var serveErr error
	served := make(chan struct{})
	go func() {
		defer close(served)
		serveErr = server.Serve(listener)
	}()
	logger.Info("feed-simulator started", "addr", listener.Addr().String(), "seed", cfg.Seed, "rate", cfg.Rate)

	select {
	case <-served:
		// Serve returns before ctx is cancelled only if it has failed.
	case <-ctx.Done():
	}
	logger.Info("feed-simulator stopping")

	// ctx is already cancelled, so the shutdown runs on a deadline of its
	// own, shared by the server and the telemetry.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		// The deadline passed with requests still in flight. Their
		// connections are closed so that nothing outlives the service.
		_ = server.Close()
	}
	<-served

	// A send in flight is cut off with its context and returns at once.
	// Once the slots have stopped, the results of the events that were
	// still live go out in one send, within what is left of the deadline of
	// the shutdown. The client of Kafka closes after it.
	stopPublishing()
	<-published
	feed.publisher.finish(shutdownCtx)
	feed.producer.Close()

	// Spans that could not be exported in time are lost. That is reported
	// but is not a failure of the service: it has stopped as asked.
	if err := stopTelemetry(shutdownCtx); err != nil {
		logger.Warn("spans not exported before shutdown", "error", err.Error())
	}

	// Serve returns http.ErrServerClosed when it is stopped by Shutdown.
	if !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", serveErr)
	}
	if shutdownErr != nil {
		return fmt.Errorf("stop http server: %w", shutdownErr)
	}
	return nil
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}
