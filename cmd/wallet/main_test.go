package main

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/app"
)

// defaultConfig is what the service runs with when no variable is set: the
// values of .env.example.
var defaultConfig = app.Config{
	HTTPAddr:        "127.0.0.1:8081",
	TracesEndpoint:  "http://localhost:4318/v1/traces",
	ShutdownTimeout: 10 * time.Second,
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
			name:    "nothing set keeps the defaults",
			environ: []string{},
			want:    defaultConfig,
		},
		{
			name: "empty values keep the defaults",
			environ: []string{
				"WALLET_HTTP_ADDR=",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=",
				"WALLET_SHUTDOWN_TIMEOUT=",
			},
			want: defaultConfig,
		},
		{
			name: "every variable set",
			environ: []string{
				"WALLET_HTTP_ADDR=:9000",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://collector:4318/v1/traces",
				"WALLET_SHUTDOWN_TIMEOUT=2s500ms",
			},
			want: app.Config{
				HTTPAddr:        ":9000",
				TracesEndpoint:  "http://collector:4318/v1/traces",
				ShutdownTimeout: 2500 * time.Millisecond,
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
			},
			want: app.Config{
				HTTPAddr:        "$HOST:9000",
				TracesEndpoint:  "http://${HOST}:4318/v1/traces?tenant=a=b",
				ShutdownTimeout: 10 * time.Second,
			},
		},
		{
			// The library reports the field of app.Config, not the variable,
			// next to the value it could not read.
			name:      "timeout that is not a duration",
			environ:   []string{"WALLET_SHUTDOWN_TIMEOUT=ten seconds"},
			wantErr:   true,
			wantInErr: []string{"ShutdownTimeout", `"ten seconds"`},
		},
		{
			name:    "timeout without a unit",
			environ: []string{"WALLET_SHUTDOWN_TIMEOUT=10"},
			wantErr: true,
		},
		{
			name:      "zero timeout",
			environ:   []string{"WALLET_SHUTDOWN_TIMEOUT=0s"},
			wantErr:   true,
			wantInErr: []string{"WALLET_SHUTDOWN_TIMEOUT: must be positive"},
		},
		{
			name:      "negative timeout",
			environ:   []string{"WALLET_SHUTDOWN_TIMEOUT=-1s"},
			wantErr:   true,
			wantInErr: []string{"WALLET_SHUTDOWN_TIMEOUT: must be positive"},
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

	tests := []struct {
		name    string
		environ []string
	}{
		{name: "nil list", environ: nil},
		{name: "empty list", environ: []string{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := configFromEnv(tt.environ)
			if err != nil {
				t.Fatalf("configFromEnv: %v", err)
			}
			if got != defaultConfig {
				t.Errorf("configFromEnv = %+v, want the defaults %+v: the environment of the process must not be read", got, defaultConfig)
			}
		})
	}
}
