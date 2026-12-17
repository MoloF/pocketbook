package line

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// The start of the service and the parts it cannot run without: the order
// of the reading back and of the feed, and what a part that fails to start
// does to the process.

// testParts are the parts of the service as serve prepares them, with the
// telemetry they report to; a test replaces what it watches before it starts
// them.
type testParts struct {
	*parts
	cfg           Config
	telemetry     *obs.Telemetry
	stopTelemetry func(context.Context) error
}

func openTestParts(t *testing.T, cfg Config) testParts {
	t.Helper()
	telemetry, stopTelemetry, err := obs.Setup(context.Background(), obs.Config{ServiceName: "line-test", TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		t.Fatal(err)
	}
	p, err := openParts(cfg, telemetry)
	if err != nil {
		t.Fatal(err)
	}
	return testParts{parts: p, cfg: cfg, telemetry: telemetry, stopTelemetry: stopTelemetry}
}

// serveParts runs the parts as serve does and returns what serve returned,
// once it has.
func (tp testParts) serveParts(ctx context.Context, t *testing.T) <-chan error {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- tp.serve(ctx, tp.cfg, listener, tp.telemetry, tp.stopTelemetry) }()
	return served
}

// No message of the feed is handled before the line is read back. The
// reading back here waits to be let go; the feed's consumer must not start
// in the meantime, whatever time the reading takes, and /healthz answers
// 503 until it is over.
func TestRun_feedAfterLine(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	made := newTopics(ctx, t)
	tp := openTestParts(t, testConfig(t, made))

	letGo := make(chan struct{})
	tp.restore = func(ctx context.Context) error {
		select {
		case <-letGo:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	consuming := make(chan struct{}, 1)
	tp.consume = func(ctx context.Context) error {
		consuming <- struct{}{}
		<-ctx.Done()
		return nil
	}
	served := tp.serveParts(ctx, t)

	select {
	case <-consuming:
		t.Fatal("the feed is read while the line is being read back")
	case <-time.After(500 * time.Millisecond):
	}
	if tp.restored.Load() {
		t.Fatal("the service says it is ready before the line is read back")
	}
	close(letGo)
	select {
	case <-consuming:
	case <-time.After(waitTimeout):
		t.Fatal("the feed is not read once the line is read back")
	}
	if !tp.restored.Load() {
		t.Error("the service is not ready once the line is read back")
	}
	cancel()
	if err := <-served; err != nil {
		t.Errorf("serve = %v after a stop, want nil", err)
	}
}

// A part the service cannot run without that fails to start stops the
// service with its error, and the process with a code that is not zero: a
// service left unready for ever, or ready with no feed, would look alive to
// everything around it.
func TestRun_partCannotStart(t *testing.T) {
	broken := errors.New("the client cannot be made")
	var fedWithoutTheLine atomic.Bool
	tests := []struct {
		name    string
		restore func(ctx context.Context) error
		consume func(ctx context.Context) error
		want    string
	}{
		{
			name:    "the reading back",
			restore: func(context.Context) error { return broken },
			consume: func(ctx context.Context) error { fedWithoutTheLine.Store(true); <-ctx.Done(); return nil },
			want:    "read the line back: the client cannot be made",
		},
		{
			name:    "the consumer of the feed",
			restore: func(context.Context) error { return nil },
			consume: func(context.Context) error { return broken },
			want:    "read the feed: the client cannot be made",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			made := newTopics(ctx, t)
			tp := openTestParts(t, testConfig(t, made))
			tp.restore, tp.consume = tt.restore, tt.consume

			select {
			case err := <-tp.serveParts(ctx, t):
				if err == nil || err.Error() != tt.want {
					t.Errorf("serve = %v, want %q", err, tt.want)
				}
			case <-time.After(waitTimeout):
				t.Fatalf("the service is still running %s after %s failed", waitTimeout, tt.name)
			}
			if fedWithoutTheLine.Load() {
				t.Error("the feed was read although the line was not read back")
			}
		})
	}
}
