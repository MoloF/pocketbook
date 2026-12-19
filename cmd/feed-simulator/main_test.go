package main

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/internal/feedsim"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// seedOfTheTest is the seed of the scenario for the tests that only read the
// configuration: nothing is published from it.
const seedOfTheTest = "12345"

// theSeed sets the seed and nothing else: it is the one variable without a
// default.
var theSeed = []string{"FEED_SEED=" + seedOfTheTest}

// withSeed is theSeed and more variables.
func withSeed(variables ...string) []string {
	return append(append([]string{}, theSeed...), variables...)
}

// defaultConfig is what the service runs with when the seed is the only
// variable set: the values of .env.example.
var defaultConfig = feedsim.Config{
	Seed:                  12345,
	Rate:                  100,
	Events:                50,
	Markets:               5,
	Selections:            2,
	EventLifetime:         120 * time.Second,
	SilentShare:           "0.10",
	Silence:               20 * time.Second,
	RepeatShare:           "0.05",
	StaleShare:            "0.05",
	ResultCorrectionShare: "0",
	ResultCorrectionDelay: 10 * time.Second,
	RawOddsMin:            "1.10",
	RawOddsMax:            "8.00",
	KafkaBrokers:          []string{"localhost:9092"},
	HTTPAddr:              "127.0.0.1:8083",
	ShutdownTimeout:       10 * time.Second,
	TracesEndpoint:        "http://localhost:4318/v1/traces",
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name string
		// environ is the whole environment the configuration is read from.
		environ []string
		want    feedsim.Config
		wantErr bool
		// wantInErr are the parts the text of the error has to contain.
		wantInErr []string
	}{
		{
			name:    "the seed alone keeps the defaults",
			environ: theSeed,
			want:    defaultConfig,
		},
		{
			name: "empty values keep the defaults",
			environ: withSeed(
				"FEED_RATE=",
				"FEED_EVENTS=",
				"FEED_MARKETS=",
				"FEED_SELECTIONS=",
				"FEED_EVENT_LIFETIME=",
				"FEED_SILENT_SHARE=",
				"FEED_SILENCE=",
				"FEED_REPEAT_SHARE=",
				"FEED_STALE_SHARE=",
				"FEED_RESULT_CORRECTION_SHARE=",
				"FEED_RESULT_CORRECTION_DELAY=",
				"FEED_RAW_ODDS_MIN=",
				"FEED_RAW_ODDS_MAX=",
				"FEED_KAFKA_BROKERS=",
				"FEED_HTTP_ADDR=",
				"FEED_SHUTDOWN_TIMEOUT=",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=",
			),
			want: defaultConfig,
		},
		{
			name: "every variable set",
			environ: []string{
				"FEED_SEED=18446744073709551615",
				"FEED_RATE=250",
				"FEED_EVENTS=4",
				"FEED_MARKETS=3",
				"FEED_SELECTIONS=2",
				"FEED_EVENT_LIFETIME=90s",
				"FEED_SILENT_SHARE=0.2",
				"FEED_SILENCE=15s",
				"FEED_REPEAT_SHARE=0",
				"FEED_STALE_SHARE=1",
				"FEED_RESULT_CORRECTION_SHARE=0.05",
				"FEED_RESULT_CORRECTION_DELAY=3s",
				"FEED_RAW_ODDS_MIN=1.01",
				"FEED_RAW_ODDS_MAX=100",
				"FEED_KAFKA_BROKERS=kafka-1:9092,kafka-2:9092",
				"FEED_HTTP_ADDR=:9000",
				"FEED_SHUTDOWN_TIMEOUT=2s500ms",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://collector:4318/v1/traces",
			},
			want: feedsim.Config{
				// The largest seed a uint64 holds: every number of the
				// range names a scenario.
				Seed:                  18446744073709551615,
				Rate:                  250,
				Events:                4,
				Markets:               3,
				Selections:            2,
				EventLifetime:         90 * time.Second,
				SilentShare:           "0.2",
				Silence:               15 * time.Second,
				RepeatShare:           "0",
				StaleShare:            "1",
				ResultCorrectionShare: "0.05",
				ResultCorrectionDelay: 3 * time.Second,
				RawOddsMin:            "1.01",
				RawOddsMax:            "100",
				KafkaBrokers:          []string{"kafka-1:9092", "kafka-2:9092"},
				HTTPAddr:              ":9000",
				ShutdownTimeout:       2500 * time.Millisecond,
				TracesEndpoint:        "http://collector:4318/v1/traces",
			},
		},
		{
			// The one variable without a default: the error names it.
			name:      "no seed",
			environ:   []string{},
			wantErr:   true,
			wantInErr: []string{`"FEED_SEED"`, "should not be empty"},
		},
		{
			name:      "empty seed",
			environ:   []string{"FEED_SEED="},
			wantErr:   true,
			wantInErr: []string{`"FEED_SEED"`, "should not be empty"},
		},
		{
			name:      "a Kafka user without a password",
			environ:   []string{"FEED_SEED=1", "FEED_KAFKA_SASL_USERNAME=feed-simulator"},
			wantErr:   true,
			wantInErr: []string{"FEED_KAFKA_SASL_USERNAME, FEED_KAFKA_SASL_PASSWORD"},
		},
		{
			// The library reports the field of feedsim.Config, not the
			// variable, next to the value it could not read.
			name:      "a seed that is not a number",
			environ:   []string{"FEED_SEED=the first run"},
			wantErr:   true,
			wantInErr: []string{"Seed", `"the first run"`},
		},
		{
			name:      "a negative seed",
			environ:   []string{"FEED_SEED=-1"},
			wantErr:   true,
			wantInErr: []string{"Seed", `"-1"`},
		},
		{
			name:      "zero timeout",
			environ:   withSeed("FEED_SHUTDOWN_TIMEOUT=0s"),
			wantErr:   true,
			wantInErr: []string{"FEED_SHUTDOWN_TIMEOUT: must be positive"},
		},
		{
			name:      "negative timeout",
			environ:   withSeed("FEED_SHUTDOWN_TIMEOUT=-1s"),
			wantErr:   true,
			wantInErr: []string{"FEED_SHUTDOWN_TIMEOUT: must be positive"},
		},
		{
			name:      "timeout that is not a duration",
			environ:   withSeed("FEED_SHUTDOWN_TIMEOUT=ten seconds"),
			wantErr:   true,
			wantInErr: []string{"ShutdownTimeout", `"ten seconds"`},
		},
		{
			name:      "no rate",
			environ:   withSeed("FEED_RATE=0"),
			wantErr:   true,
			wantInErr: []string{"FEED_RATE: must be at least 1"},
		},
		{
			name:      "negative rate",
			environ:   withSeed("FEED_RATE=-1"),
			wantErr:   true,
			wantInErr: []string{"FEED_RATE: must be at least 1"},
		},
		{
			name:      "a rate above what a slot can send",
			environ:   withSeed("FEED_RATE=10001"),
			wantErr:   true,
			wantInErr: []string{"FEED_RATE: must be at most 10000"},
		},
		{
			name:      "no events",
			environ:   withSeed("FEED_EVENTS=0"),
			wantErr:   true,
			wantInErr: []string{"FEED_EVENTS: must be at least 1"},
		},
		{
			name:      "no markets",
			environ:   withSeed("FEED_MARKETS=0"),
			wantErr:   true,
			wantInErr: []string{"FEED_MARKETS: must be at least 1"},
		},
		{
			name:      "no selections",
			environ:   withSeed("FEED_SELECTIONS=0"),
			wantErr:   true,
			wantInErr: []string{"FEED_SELECTIONS: must be at least 1"},
		},
		{
			name:      "no lifetime",
			environ:   withSeed("FEED_EVENT_LIFETIME=0s"),
			wantErr:   true,
			wantInErr: []string{"FEED_EVENT_LIFETIME: must be positive"},
		},
		{
			// A life shorter than one step of the rate: the events would
			// end before the feed ever said anything about them.
			name:      "a lifetime shorter than a step",
			environ:   withSeed("FEED_RATE=10", "FEED_EVENT_LIFETIME=50ms"),
			wantErr:   true,
			wantInErr: []string{"FEED_EVENT_LIFETIME: must be at least one step of FEED_RATE"},
		},
		{
			name:      "no silence",
			environ:   withSeed("FEED_SILENCE=0s"),
			wantErr:   true,
			wantInErr: []string{"FEED_SILENCE: must be positive"},
		},
		{
			name:      "a share above one",
			environ:   withSeed("FEED_SILENT_SHARE=1.5"),
			wantErr:   true,
			wantInErr: []string{"FEED_SILENT_SHARE: must be between 0 and 1"},
		},
		{
			name:      "a share that is not a number",
			environ:   withSeed("FEED_REPEAT_SHARE=a tenth"),
			wantErr:   true,
			wantInErr: []string{"FEED_REPEAT_SHARE", `"a tenth" is not a decimal number`},
		},
		{
			name:      "a negative share",
			environ:   withSeed("FEED_STALE_SHARE=-0.1"),
			wantErr:   true,
			wantInErr: []string{"FEED_STALE_SHARE", `"-0.1" is not a decimal number`},
		},
		{
			// Parts per ten thousand are what a share is held in: a digit
			// beyond them is refused and not rounded away.
			name:      "a share with more digits than the parts hold",
			environ:   withSeed("FEED_SILENT_SHARE=0.00001"),
			wantErr:   true,
			wantInErr: []string{"FEED_SILENT_SHARE", `"0.00001" has more than 4 digits after the point`},
		},
		{
			name:      "a correction share above one",
			environ:   withSeed("FEED_RESULT_CORRECTION_SHARE=2"),
			wantErr:   true,
			wantInErr: []string{"FEED_RESULT_CORRECTION_SHARE: must be between 0 and 1"},
		},
		{
			name:      "a correction share that is not a number",
			environ:   withSeed("FEED_RESULT_CORRECTION_SHARE=some"),
			wantErr:   true,
			wantInErr: []string{"FEED_RESULT_CORRECTION_SHARE", `"some" is not a decimal number`},
		},
		{
			name:      "no correction delay",
			environ:   withSeed("FEED_RESULT_CORRECTION_DELAY=0s"),
			wantErr:   true,
			wantInErr: []string{"FEED_RESULT_CORRECTION_DELAY: must be positive"},
		},
		{
			// A correction would come with the first version of its
			// result, in the same step.
			name:      "a correction delay shorter than a step",
			environ:   withSeed("FEED_RATE=10", "FEED_RESULT_CORRECTION_DELAY=50ms"),
			wantErr:   true,
			wantInErr: []string{"FEED_RESULT_CORRECTION_DELAY: must be at least one step of FEED_RATE"},
		},
		{
			name:      "odds of one",
			environ:   withSeed("FEED_RAW_ODDS_MIN=1.00"),
			wantErr:   true,
			wantInErr: []string{"FEED_RAW_ODDS_MIN: must be above 1"},
		},
		{
			name:      "odds below one",
			environ:   withSeed("FEED_RAW_ODDS_MIN=0.50"),
			wantErr:   true,
			wantInErr: []string{"FEED_RAW_ODDS_MIN: must be above 1"},
		},
		{
			name:      "the bounds of the odds the wrong way round",
			environ:   withSeed("FEED_RAW_ODDS_MIN=5.00", "FEED_RAW_ODDS_MAX=2.00"),
			wantErr:   true,
			wantInErr: []string{"FEED_RAW_ODDS_MAX: must not be below FEED_RAW_ODDS_MIN"},
		},
		{
			// Hundredths are what the odds are held in, and the two
			// decimals of the contract.
			name:      "odds with more than two decimals",
			environ:   withSeed("FEED_RAW_ODDS_MAX=8.001"),
			wantErr:   true,
			wantInErr: []string{"FEED_RAW_ODDS_MAX", `"8.001" has more than 2 digits after the point`},
		},
		{
			name:      "odds that are not a number",
			environ:   withSeed("FEED_RAW_ODDS_MIN=evens"),
			wantErr:   true,
			wantInErr: []string{"FEED_RAW_ODDS_MIN", `"evens" is not a decimal number`},
		},
		{
			// A value is everything after the first "=" of its line, and a
			// "$" in it refers to nothing: HOST stays unread.
			name: "values are taken as they are",
			environ: withSeed(
				"HOST=collector",
				"FEED_HTTP_ADDR=$HOST:9000",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://${HOST}:4318/v1/traces?tenant=a=b",
			),
			want: func() feedsim.Config {
				cfg := defaultConfig
				cfg.HTTPAddr = "$HOST:9000"
				cfg.TracesEndpoint = "http://${HOST}:4318/v1/traces?tenant=a=b"
				return cfg
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.ConfigFromEnv[feedsim.Config](tt.environ)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ConfigFromEnv error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ConfigFromEnv = %+v, want %+v", got, tt.want)
			}
			for _, part := range tt.wantInErr {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("ConfigFromEnv error = %q, want it to contain %s", err.Error(), part)
				}
			}
		})
	}
}

// The addresses of the brokers cannot be emptied through the environment: an
// empty value keeps the default. Their rule is checked on the configuration
// itself.
func TestValidate_noBrokers(t *testing.T) {
	cfg := defaultConfig
	cfg.KafkaBrokers = nil

	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate of a configuration without brokers = nil, want an error")
	}
	if !strings.Contains(err.Error(), "FEED_KAFKA_BROKERS") {
		t.Errorf("Validate error = %q, want it to name FEED_KAFKA_BROKERS", err.Error())
	}
}

// The configuration comes from the list given to ConfigFromEnv and from
// nowhere else. An empty list is the case to guard: the library behind
// ConfigFromEnv reads the environment of the process when it is given no
// environment of its own.
func TestConfigFromEnv_onlyItsArgument(t *testing.T) {
	// Valid values that are not the defaults: read by mistake, they would
	// show in the result instead of failing it.
	t.Setenv("FEED_SEED", "999")
	t.Setenv("FEED_RATE", "42")
	t.Setenv("FEED_EVENTS", "7")
	t.Setenv("FEED_KAFKA_BROKERS", "process-environment:9092")
	t.Setenv("FEED_HTTP_ADDR", "127.0.0.1:9999")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://process-environment:4318/v1/traces")

	// The seed has no default to fall back to: with a list that does not
	// set it, the only way to a configuration is the environment of the
	// process.
	for _, tt := range []struct {
		name    string
		environ []string
	}{
		{name: "nil list", environ: nil},
		{name: "empty list", environ: []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := svc.ConfigFromEnv[feedsim.Config](tt.environ); err == nil {
				t.Errorf("ConfigFromEnv = %+v, want an error: the environment of the process must not be read", got)
			}
		})
	}

	t.Run("list with the seed alone", func(t *testing.T) {
		got, err := svc.ConfigFromEnv[feedsim.Config](theSeed)
		if err != nil {
			t.Fatalf("ConfigFromEnv: %v", err)
		}
		if !reflect.DeepEqual(got, defaultConfig) {
			t.Errorf("ConfigFromEnv = %+v, want the defaults %+v: the environment of the process must not be read", got, defaultConfig)
		}
	})
}
