package main

import (
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/app"
)

func TestConfigFromEnv(t *testing.T) {
	defaults := app.Config{
		HTTPAddr:        "127.0.0.1:8081",
		TracesEndpoint:  "http://localhost:4318/v1/traces",
		ShutdownTimeout: 10 * time.Second,
	}

	tests := []struct {
		name    string
		env     map[string]string
		want    app.Config
		wantErr bool
	}{
		{
			name: "nothing set keeps the defaults",
			env:  map[string]string{},
			want: defaults,
		},
		{
			name: "empty values keep the defaults",
			env: map[string]string{
				"WALLET_HTTP_ADDR":                   "",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "",
				"WALLET_SHUTDOWN_TIMEOUT":            "",
			},
			want: defaults,
		},
		{
			name: "every variable set",
			env: map[string]string{
				"WALLET_HTTP_ADDR":                   ":9000",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://collector:4318/v1/traces",
				"WALLET_SHUTDOWN_TIMEOUT":            "2s500ms",
			},
			want: app.Config{
				HTTPAddr:        ":9000",
				TracesEndpoint:  "http://collector:4318/v1/traces",
				ShutdownTimeout: 2500 * time.Millisecond,
			},
		},
		{
			name:    "timeout that is not a duration",
			env:     map[string]string{"WALLET_SHUTDOWN_TIMEOUT": "ten seconds"},
			wantErr: true,
		},
		{
			name:    "timeout without a unit",
			env:     map[string]string{"WALLET_SHUTDOWN_TIMEOUT": "10"},
			wantErr: true,
		},
		{
			name:    "zero timeout",
			env:     map[string]string{"WALLET_SHUTDOWN_TIMEOUT": "0s"},
			wantErr: true,
		},
		{
			name:    "negative timeout",
			env:     map[string]string{"WALLET_SHUTDOWN_TIMEOUT": "-1s"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := configFromEnv(func(key string) string { return tt.env[key] })
			if (err != nil) != tt.wantErr {
				t.Fatalf("configFromEnv error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Errorf("configFromEnv = %+v, want %+v", got, tt.want)
			}
		})
	}
}
