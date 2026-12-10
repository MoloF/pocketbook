package main

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/app"
)

// dsnOfTheTest is a connection string for the tests that only read the
// configuration: nothing connects by it.
const dsnOfTheTest = "postgres://wallet:secret@db.example:5432/pocketbook"

// defaultConfig is what the service runs with when the connection string is
// the only variable set: the values of .env.example. The connection string
// has no default.
var defaultConfig = app.Config{
	HTTPAddr:             "127.0.0.1:8081",
	TracesEndpoint:       "http://localhost:4318/v1/traces",
	ShutdownTimeout:      10 * time.Second,
	PostgresDSN:          dsnOfTheTest,
	PostgresPoolMaxConns: 10,
	ReconcileInterval:    time.Minute,
	ReconcileTimeout:     30 * time.Second,
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name string
		// environ is the whole environment the configuration is read from.
		environ []string
		want    app.Config
		wantErr bool
		// wantInErr are the parts the text of the error has to contain.
		wantInErr []string
	}{
		{
			name:    "the connection string alone keeps the defaults",
			environ: []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest},
			want:    defaultConfig,
		},
		{
			name: "empty values keep the defaults",
			environ: []string{
				"WALLET_POSTGRES_DSN=" + dsnOfTheTest,
				"WALLET_HTTP_ADDR=",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=",
				"WALLET_SHUTDOWN_TIMEOUT=",
				"WALLET_POSTGRES_POOL_MAX_CONNS=",
				"WALLET_RECONCILE_INTERVAL=",
				"WALLET_RECONCILE_TIMEOUT=",
			},
			want: defaultConfig,
		},
		{
			name: "every variable set",
			environ: []string{
				"WALLET_HTTP_ADDR=:9000",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://collector:4318/v1/traces",
				"WALLET_SHUTDOWN_TIMEOUT=2s500ms",
				"WALLET_POSTGRES_DSN=host=db user=wallet password=secret dbname=pocketbook",
				"WALLET_POSTGRES_POOL_MAX_CONNS=3",
				"WALLET_RECONCILE_INTERVAL=5s",
				"WALLET_RECONCILE_TIMEOUT=2s",
			},
			want: app.Config{
				HTTPAddr:             ":9000",
				TracesEndpoint:       "http://collector:4318/v1/traces",
				ShutdownTimeout:      2500 * time.Millisecond,
				PostgresDSN:          "host=db user=wallet password=secret dbname=pocketbook",
				PostgresPoolMaxConns: 3,
				ReconcileInterval:    5 * time.Second,
				ReconcileTimeout:     2 * time.Second,
			},
		},
		{
			// A value is everything after the first "=" of its line, and a
			// "$" in it refers to nothing: HOST stays unread.
			name: "values are taken as they are",
			environ: []string{
				"HOST=collector",
				"WALLET_HTTP_ADDR=$HOST:9000",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://${HOST}:4318/v1/traces?tenant=a=b",
				"WALLET_POSTGRES_DSN=postgres://wallet:pa$$=word@$HOST/pocketbook?sslmode=disable",
			},
			want: app.Config{
				HTTPAddr:             "$HOST:9000",
				TracesEndpoint:       "http://${HOST}:4318/v1/traces?tenant=a=b",
				ShutdownTimeout:      10 * time.Second,
				PostgresDSN:          "postgres://wallet:pa$$=word@$HOST/pocketbook?sslmode=disable",
				PostgresPoolMaxConns: 10,
				ReconcileInterval:    time.Minute,
				ReconcileTimeout:     30 * time.Second,
			},
		},
		{
			// The one variable without a default: the error names it.
			name:      "no connection string",
			environ:   []string{},
			wantErr:   true,
			wantInErr: []string{`"WALLET_POSTGRES_DSN"`, "should not be empty"},
		},
		{
			name:      "empty connection string",
			environ:   []string{"WALLET_POSTGRES_DSN="},
			wantErr:   true,
			wantInErr: []string{`"WALLET_POSTGRES_DSN"`, "should not be empty"},
		},
		{
			// The library reports the field of app.Config, not the variable,
			// next to the value it could not read.
			name:      "timeout that is not a duration",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_SHUTDOWN_TIMEOUT=ten seconds"},
			wantErr:   true,
			wantInErr: []string{"ShutdownTimeout", `"ten seconds"`},
		},
		{
			name:    "timeout without a unit",
			environ: []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_SHUTDOWN_TIMEOUT=10"},
			wantErr: true,
		},
		{
			name:      "zero timeout",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_SHUTDOWN_TIMEOUT=0s"},
			wantErr:   true,
			wantInErr: []string{"WALLET_SHUTDOWN_TIMEOUT: must be positive"},
		},
		{
			name:      "negative timeout",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_SHUTDOWN_TIMEOUT=-1s"},
			wantErr:   true,
			wantInErr: []string{"WALLET_SHUTDOWN_TIMEOUT: must be positive"},
		},
		{
			name:      "reconcile interval that is not a duration",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_RECONCILE_INTERVAL=every minute"},
			wantErr:   true,
			wantInErr: []string{"ReconcileInterval", `"every minute"`},
		},
		{
			name:      "zero reconcile interval",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_RECONCILE_INTERVAL=0s"},
			wantErr:   true,
			wantInErr: []string{"WALLET_RECONCILE_INTERVAL: must be positive"},
		},
		{
			name:      "negative reconcile interval",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_RECONCILE_INTERVAL=-1m"},
			wantErr:   true,
			wantInErr: []string{"WALLET_RECONCILE_INTERVAL: must be positive"},
		},
		{
			name:      "zero reconcile timeout",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_RECONCILE_TIMEOUT=0s"},
			wantErr:   true,
			wantInErr: []string{"WALLET_RECONCILE_TIMEOUT: must be positive"},
		},
		{
			name:      "pool size that is not a number",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_POSTGRES_POOL_MAX_CONNS=ten"},
			wantErr:   true,
			wantInErr: []string{"PostgresPoolMaxConns", `"ten"`},
		},
		{
			name:      "zero pool size",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_POSTGRES_POOL_MAX_CONNS=0"},
			wantErr:   true,
			wantInErr: []string{"WALLET_POSTGRES_POOL_MAX_CONNS: must be positive"},
		},
		{
			name:      "negative pool size",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_POSTGRES_POOL_MAX_CONNS=-1"},
			wantErr:   true,
			wantInErr: []string{"WALLET_POSTGRES_POOL_MAX_CONNS: must be positive"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := configFromEnv(tt.environ)
			if (err != nil) != tt.wantErr {
				t.Fatalf("configFromEnv error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Errorf("configFromEnv = %+v, want %+v", got, tt.want)
			}
			for _, part := range tt.wantInErr {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("configFromEnv error = %q, want it to contain %s", err.Error(), part)
				}
			}
			// Whatever is wrong with the configuration, the error does not
			// quote the connection string.
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Errorf("configFromEnv error shows the connection string: %q", err.Error())
			}
		})
	}
}

// The configuration comes from the list given to configFromEnv and from
// nowhere else. An empty list is the case to guard: the library behind
// configFromEnv reads the environment of the process when it is given no
// environment of its own.
func TestConfigFromEnvReadsOnlyItsArgument(t *testing.T) {
	// Valid values that are not the defaults: read by mistake, they would
	// show in the result instead of failing it.
	t.Setenv("WALLET_HTTP_ADDR", "127.0.0.1:9999")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://process-environment:4318/v1/traces")
	t.Setenv("WALLET_SHUTDOWN_TIMEOUT", "42s")
	t.Setenv("WALLET_POSTGRES_DSN", "postgres://process-environment/pocketbook")
	t.Setenv("WALLET_POSTGRES_POOL_MAX_CONNS", "42")
	t.Setenv("WALLET_RECONCILE_INTERVAL", "42m")
	t.Setenv("WALLET_RECONCILE_TIMEOUT", "42s")

	// The connection string has no default to fall back to: with a list
	// that does not set it, the only way to a configuration is the
	// environment of the process.
	for _, tt := range []struct {
		name    string
		environ []string
	}{
		{name: "nil list", environ: nil},
		{name: "empty list", environ: []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := configFromEnv(tt.environ); err == nil {
				t.Errorf("configFromEnv = %+v, want an error: the environment of the process must not be read", got)
			}
		})
	}

	t.Run("list with the connection string alone", func(t *testing.T) {
		got, err := configFromEnv([]string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest})
		if err != nil {
			t.Fatalf("configFromEnv: %v", err)
		}
		if got != defaultConfig {
			t.Errorf("configFromEnv = %+v, want the defaults %+v: the environment of the process must not be read", got, defaultConfig)
		}
	})
}
