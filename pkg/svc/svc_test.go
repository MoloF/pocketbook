package svc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// testConfig is the configuration of a service in these tests.
type testConfig struct {
	Addr    string        `env:"TEST_ADDR" envDefault:"127.0.0.1:8080"`
	Timeout time.Duration `env:"TEST_TIMEOUT" envDefault:"10s"`
	Secret  string        `env:"TEST_SECRET,notEmpty"`
}

func (c testConfig) Validate() error {
	if c.Timeout <= 0 {
		return errors.New("TEST_TIMEOUT: must be positive")
	}
	return nil
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		environ   []string
		want      testConfig
		wantInErr string
	}{
		{
			name:    "the defaults",
			environ: []string{"TEST_SECRET=s"},
			want:    testConfig{Addr: "127.0.0.1:8080", Timeout: 10 * time.Second, Secret: "s"},
		},
		{
			name:    "every variable",
			environ: []string{"TEST_SECRET=s", "TEST_ADDR=:9", "TEST_TIMEOUT=1s"},
			want:    testConfig{Addr: ":9", Timeout: time.Second, Secret: "s"},
		},
		{name: "a required variable unset", environ: nil, wantInErr: "TEST_SECRET"},
		{name: "a value of the wrong type", environ: []string{"TEST_SECRET=s", "TEST_TIMEOUT=soon"}, wantInErr: "Timeout"},
		{name: "a broken rule", environ: []string{"TEST_SECRET=s", "TEST_TIMEOUT=-1s"}, wantInErr: "TEST_TIMEOUT: must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ConfigFromEnv[testConfig](tt.environ)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("ConfigFromEnv = %v, want an error about %s", err, tt.wantInErr)
				}
				if got != (testConfig{}) {
					t.Errorf("ConfigFromEnv = %+v with an error, want the zero value", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("ConfigFromEnv = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The environment of the process is never read: the library behind
// ConfigFromEnv reads it when it is given no environment of its own.
func TestConfigFromEnv_processEnvironment(t *testing.T) {
	t.Setenv("TEST_SECRET", "from-the-process")
	t.Setenv("TEST_ADDR", ":1")
	for _, environ := range [][]string{nil, {}} {
		if got, err := ConfigFromEnv[testConfig](environ); err == nil {
			t.Errorf("ConfigFromEnv(%#v) = %+v, want the error of the unset TEST_SECRET", environ, got)
		}
	}
	got, err := ConfigFromEnv[testConfig]([]string{"TEST_SECRET=given"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Secret != "given" || got.Addr != "127.0.0.1:8080" {
		t.Errorf("ConfigFromEnv = %+v, want only the given environ read", got)
	}
}

// A signal reaches the run as the end of its context, never as the end of
// the test binary: start traps it before the run begins.
func TestStart_signal(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			err := start([]string{"TEST_SECRET=s"}, func(ctx context.Context, _ testConfig) error {
				if err := syscall.Kill(os.Getpid(), sig); err != nil {
					return err
				}
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(10 * time.Second):
					return errors.New("the context outlived the signal")
				}
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStart_failure(t *testing.T) {
	failed := errors.New("the database is away")
	ran := false
	tests := []struct {
		name    string
		environ []string
		run     func(context.Context, testConfig) error
		want    string
		wantRan bool
	}{
		{
			name:    "a configuration that breaks a rule",
			environ: []string{"TEST_SECRET=s", "TEST_TIMEOUT=0s"},
			run:     func(context.Context, testConfig) error { ran = true; return nil },
			want:    "TEST_TIMEOUT: must be positive",
		},
		{
			name:    "a run that fails",
			environ: []string{"TEST_SECRET=s"},
			run:     func(context.Context, testConfig) error { ran = true; return failed },
			want:    failed.Error(),
			wantRan: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ran = false
			err := start(tt.environ, tt.run)
			if err == nil || err.Error() != tt.want {
				t.Errorf("start = %v, want %q", err, tt.want)
			}
			if ran != tt.wantRan {
				t.Errorf("the run ran: %t, want %t", ran, tt.wantRan)
			}
		})
	}
}

func TestExitCode(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantCode int
		wantLine map[string]any
	}{
		{name: "a run that ended well", err: nil, wantCode: 0},
		{
			name:     "a run that failed",
			err:      errors.New("listen on \":1\": address in use"),
			wantCode: 1,
			wantLine: map[string]any{"level": "ERROR", "msg": "line-service failed", "error": "listen on \":1\": address in use"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			if code := exitCode(&out, "line-service", tt.err); code != tt.wantCode {
				t.Errorf("exitCode = %d, want %d", code, tt.wantCode)
			}
			if tt.wantLine == nil {
				if out.Len() != 0 {
					t.Errorf("exitCode wrote %q, want nothing", out.String())
				}
				return
			}
			var line map[string]any
			if err := json.Unmarshal(out.Bytes(), &line); err != nil {
				t.Fatalf("the last line %q is no JSON: %v", out.String(), err)
			}
			for key, want := range tt.wantLine {
				if line[key] != want {
					t.Errorf("the last line has %s = %v, want %v", key, line[key], want)
				}
			}
		})
	}
}

func TestMain_exitCode(t *testing.T) {
	t.Setenv("TEST_SECRET", "s")
	code := Main("test-service", func(_ context.Context, cfg testConfig) error {
		if cfg.Secret != "s" {
			return errors.New("the configuration is not the one of the environment")
		}
		return nil
	})
	if code != 0 {
		t.Errorf("Main = %d, want 0", code)
	}
}
