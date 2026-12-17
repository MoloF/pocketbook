package main

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/internal/line"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// thePassword sets the password of Redis and nothing else: nothing connects
// with it in these tests.
var thePassword = []string{"LINE_REDIS_PASSWORD=secret"}

// defaultConfig is what the service runs with when the password is the only
// variable set: the values of .env.example. The password has no default.
var defaultConfig = line.Config{
	HTTPAddr:            "127.0.0.1:8082",
	TracesEndpoint:      "http://localhost:4318/v1/traces",
	ShutdownTimeout:     10 * time.Second,
	KafkaBrokers:        []string{"localhost:9092"},
	Margin:              "0.05",
	SuspendAfter:        10 * time.Second,
	RemoveAfter:         30 * time.Second,
	ForgetAfter:         10 * time.Minute,
	CatalogSyncInterval: time.Second,
	NamesTTL:            30 * 24 * time.Hour,
	RedisAddr:           "localhost:6379",
	RedisUser:           "line",
	RedisPassword:       "secret",
	RedisPoolSize:       4,
	RedisTimeout:        2 * time.Second,
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		environ   []string
		want      line.Config
		wantInErr string
	}{
		{name: "the password alone keeps the defaults", environ: thePassword, want: defaultConfig},
		{name: "no password", environ: nil, wantInErr: "LINE_REDIS_PASSWORD"},
		{name: "a pause the feed could outlast", environ: append([]string{"LINE_REMOVE_AFTER=5s"}, thePassword...), wantInErr: "LINE_REMOVE_AFTER"},
		{name: "a margin that is no number", environ: append([]string{"LINE_MARGIN=5%"}, thePassword...), wantInErr: "LINE_MARGIN"},
		{name: "a silent match forgotten before its markets", environ: append([]string{"LINE_FORGET_AFTER=30s"}, thePassword...), wantInErr: "LINE_FORGET_AFTER"},
		{name: "a silent match forgotten before it is suspended", environ: append([]string{"LINE_SUSPEND_AFTER=20m"}, thePassword...), wantInErr: "LINE_FORGET_AFTER"},
		{name: "a pool that is no number", environ: append([]string{"LINE_REDIS_POOL_SIZE=four"}, thePassword...), wantInErr: "RedisPoolSize"},
		{name: "names that live less than a second", environ: append([]string{"LINE_NAMES_TTL=500ms"}, thePassword...), wantInErr: "LINE_NAMES_TTL"},
		{
			name:    "every value set",
			environ: append([]string{"LINE_MARGIN=0.1", "LINE_REDIS_POOL_SIZE=2", "LINE_KAFKA_BROKERS=a:1,b:2", "LINE_SUSPEND_AFTER=3s"}, thePassword...),
			want: func() line.Config {
				c := defaultConfig
				c.Margin, c.RedisPoolSize, c.KafkaBrokers, c.SuspendAfter = "0.1", 2, []string{"a:1", "b:2"}, 3*time.Second
				return c
			}(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.ConfigFromEnv[line.Config](tt.environ)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("ConfigFromEnv = %v, want an error about %s", err, tt.wantInErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ConfigFromEnv = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The configuration comes from the argument, never from the environment of
// the process.
func TestConfigFromEnv_onlyItsArgument(t *testing.T) {
	t.Setenv("LINE_REDIS_PASSWORD", "from-the-process")
	t.Setenv("LINE_MARGIN", "0.2")
	got, err := svc.ConfigFromEnv[line.Config](thePassword)
	if err != nil {
		t.Fatal(err)
	}
	if got.RedisPassword != "secret" || got.Margin != "0.05" {
		t.Errorf("ConfigFromEnv read the environment of the process: %+v", got)
	}
}

// The service's defaults are the values of .env.example, which sets every
// variable the service has. Two are the exceptions: the password
// has no default in the code, and the names of the history live thirty days
// in the code and six hours on the stand, whose shared Redis is small.
func TestConfigFromEnv_envExample(t *testing.T) {
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	example := map[string]string{}
	var environ []string
	for _, l := range strings.Split(string(data), "\n") {
		if key, value, found := strings.Cut(l, "="); found && !strings.HasPrefix(l, "#") {
			example[key] = value
			environ = append(environ, l)
		}
	}
	defaults, err := svc.ConfigFromEnv[line.Config]([]string{"LINE_REDIS_PASSWORD=" + example["LINE_REDIS_PASSWORD"]})
	if err != nil {
		t.Fatal(err)
	}
	fromExample, err := svc.ConfigFromEnv[line.Config](environ)
	if err != nil {
		t.Fatal(err)
	}
	for _, variable := range []string{
		"LINE_HTTP_ADDR", "LINE_SHUTDOWN_TIMEOUT", "LINE_KAFKA_BROKERS", "LINE_MARGIN",
		"LINE_SUSPEND_AFTER", "LINE_REMOVE_AFTER", "LINE_FORGET_AFTER", "LINE_CATALOG_SYNC_INTERVAL", "LINE_NAMES_TTL",
		"LINE_REDIS_ADDR", "LINE_REDIS_USER", "LINE_REDIS_PASSWORD", "LINE_REDIS_POOL_SIZE", "LINE_REDIS_TIMEOUT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
	} {
		if example[variable] == "" {
			t.Errorf(".env.example does not set %s", variable)
		}
	}
	if defaults.NamesTTL != 30*24*time.Hour || fromExample.NamesTTL != 6*time.Hour {
		t.Errorf("LINE_NAMES_TTL is %s in the code and %s in .env.example, want 30 days and 6 hours", defaults.NamesTTL, fromExample.NamesTTL)
	}
	defaults.NamesTTL, fromExample.NamesTTL = 0, 0
	if !reflect.DeepEqual(defaults, fromExample) {
		t.Errorf("defaults in the code = %+v, .env.example gives %+v", defaults, fromExample)
	}
	// The stand forgets no live match of its feed: the longest silence
	// feed-simulator keeps about one is shorter than the pause.
	silence, err := time.ParseDuration(example["FEED_SILENCE"])
	if err != nil {
		t.Fatalf("FEED_SILENCE of .env.example: %v", err)
	}
	if fromExample.ForgetAfter <= silence {
		t.Errorf("LINE_FORGET_AFTER %s is not longer than FEED_SILENCE %s: the stand would forget a live match", fromExample.ForgetAfter, silence)
	}
}
