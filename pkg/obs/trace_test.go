package obs

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.uber.org/goleak"
)

func TestSetupRejectsUnusableConfig(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
	}{
		{name: "no service name", cfg: Config{TracesEndpoint: "http://localhost:4318/v1/traces"}},
		{name: "no endpoint", cfg: Config{ServiceName: "test"}},
		{name: "endpoint without a scheme", cfg: Config{ServiceName: "test", TracesEndpoint: "localhost:4318"}},
		{name: "endpoint with a foreign scheme", cfg: Config{ServiceName: "test", TracesEndpoint: "ftp://localhost:4318/v1/traces"}},
		{name: "endpoint without a host", cfg: Config{ServiceName: "test", TracesEndpoint: "http:///v1/traces"}},
		{name: "endpoint that is not a URL", cfg: Config{ServiceName: "test", TracesEndpoint: "http://local host/"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			telemetry, stop, err := Setup(context.Background(), tt.cfg)
			if err == nil {
				_ = stop(context.Background())
				t.Fatalf("Setup(%+v) succeeded, want an error", tt.cfg)
			}
			if telemetry != nil || stop != nil {
				t.Errorf("Setup returned telemetry or a stop function together with the error %v", err)
			}
		})
	}
}

func TestEverySpanReachesTheCollector(t *testing.T) {
	const (
		service       = "obs-test"
		callerTraceID = "0af7651916cd43dd8448eb211c80319c"
	)
	// One request per row; each must arrive at the Collector as one span.
	tests := []struct {
		pattern     string
		traceparent string
		wantTraceID string // empty: any
	}{
		{pattern: "GET /new-trace"},
		{
			pattern:     "GET /sampled-by-caller",
			traceparent: "00-" + callerTraceID + "-b7ad6b7169203331-01",
			wantTraceID: callerTraceID,
		},
		{
			// The decision to keep a trace belongs to the Collector, so the
			// caller's "not sampled" flag must not stop the export.
			pattern:     "GET /not-sampled-by-caller",
			traceparent: "00-" + callerTraceID + "-b7ad6b7169203331-00",
			wantTraceID: callerTraceID,
		},
	}

	collector := newFakeCollector(t)
	telemetry, stop, err := Setup(context.Background(), Config{ServiceName: service, TracesEndpoint: collector.endpoint()})
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}

	for _, tt := range tests {
		request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
		if tt.traceparent != "" {
			request.Header.Set("traceparent", tt.traceparent)
		}
		handler := telemetry.Middleware(tt.pattern, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}

	// Nothing has been exported yet or only a part: stopping must flush the
	// rest.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}

	received := collector.received(t)
	if len(received) != len(tests) {
		t.Errorf("collector received %d spans, want %d: %+v", len(received), len(tests), received)
	}
	for _, tt := range tests {
		t.Run(tt.pattern, func(t *testing.T) {
			var found []receivedSpan
			for _, span := range received {
				if span.name == tt.pattern {
					found = append(found, span)
				}
			}
			if len(found) != 1 {
				t.Fatalf("collector received %d spans named %q, want exactly 1", len(found), tt.pattern)
			}
			if found[0].service != service {
				t.Errorf("service.name = %q, want %q", found[0].service, service)
			}
			if tt.wantTraceID != "" && found[0].traceID != tt.wantTraceID {
				t.Errorf("trace id = %s, want %s", found[0].traceID, tt.wantTraceID)
			}
		})
	}
}

// A Collector that is down must cost nothing but the spans: Setup succeeds,
// requests are served and the stop function returns at once instead of
// retrying until its deadline.
func TestCollectorDown(t *testing.T) {
	telemetry, stop, err := Setup(context.Background(), Config{
		ServiceName:    "obs-test",
		TracesEndpoint: "http://" + closedAddr(t) + "/v1/traces",
	})
	if err != nil {
		t.Fatalf("Setup with the Collector down: %v", err)
	}

	response := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	handler := telemetry.Middleware("GET /", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Errorf("status with the Collector down = %d, want 200", response.Code)
	}

	const deadline = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	start := time.Now()
	if err := stop(ctx); err != nil {
		t.Errorf("stop with the Collector down: %v", err)
	}
	if elapsed := time.Since(start); elapsed > deadline/2 {
		t.Errorf("stop took %v with the Collector down, want it not to wait for the %v deadline", elapsed, deadline)
	}
}

// A Collector that accepts the export but never answers must not hold the
// stop function past its deadline, and the export must not go on behind its
// back afterwards.
func TestStopReturnsAtDeadline(t *testing.T) {
	// Slack for a loaded machine. The exporter's own timeout is 10 s, so a
	// stop that waits for it is still told apart.
	const slack = 3 * time.Second

	tests := []struct {
		name     string
		deadline time.Duration
	}{
		{name: "deadline ahead", deadline: 300 * time.Millisecond},
		// The caller has spent its whole deadline on something else.
		{name: "deadline already passed", deadline: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				// The server notices a dropped connection only after the
				// request body has been read.
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			t.Cleanup(hung.Close)
			t.Cleanup(func() { close(release) })

			// Whatever runs from here on belongs to the telemetry or to the
			// Collector's side of its connection, and must be gone after the
			// stop.
			startedBefore := goleak.IgnoreCurrent()

			telemetry, stop, err := Setup(context.Background(), Config{
				ServiceName:    "obs-test",
				TracesEndpoint: hung.URL + "/v1/traces",
			})
			if err != nil {
				t.Fatalf("Setup: %v", err)
			}
			request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
			handler := telemetry.Middleware("GET /", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			handler.ServeHTTP(httptest.NewRecorder(), request)

			ctx, cancel := context.WithTimeout(context.Background(), tt.deadline)
			defer cancel()
			start := time.Now()
			err = stop(ctx)
			elapsed := time.Since(start)

			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("stop = %v, want context.DeadlineExceeded", err)
			}
			if elapsed > tt.deadline+slack {
				t.Errorf("stop took %v, want it to return at its %v deadline", elapsed, tt.deadline)
			}

			// The Collector is still hung here, so an export left in flight
			// would show up as a goroutine.
			goleak.VerifyNone(t, startedBefore)
		})
	}
}

// Nothing the telemetry has to say may be written after the stop function
// has returned. The caller writes the last line of the process then, and when
// the service failed that line is the one the log pipeline reads as the end
// of it.
//
// The export below is given up on at a Collector that never answers.
// Stopping the exporter cancels it, and the SDK reports that cancelled export
// through the process-wide error handler, which writes a line of the
// service's log: a line that would land after the last one.
func TestNothingIsWrittenAfterStop(t *testing.T) {
	tests := []struct {
		name     string
		deadline time.Duration
	}{
		{name: "deadline ahead", deadline: 500 * time.Millisecond},
		// The caller has spent its whole deadline on the requests in flight,
		// which is where CI caught the line after the last one.
		{name: "deadline already passed", deadline: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The Collector takes the export and never answers, so the
			// export is still in flight when the stop gives up on it.
			release := make(chan struct{})
			hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				// The server notices a dropped connection only after the
				// request body has been read.
				_, _ = io.Copy(io.Discard, r.Body)
				<-release
			}))
			t.Cleanup(hung.Close)

			// The export that is given up on, and the shutdown waiting for
			// it, run on from here. Both must be gone before the test judges
			// what was written.
			startedBefore := goleak.IgnoreCurrent()

			stream := &sealedLog{}
			telemetry, stop, err := setup(context.Background(), Config{
				ServiceName:    "obs-test",
				TracesEndpoint: hung.URL + "/v1/traces",
			}, stream)
			if err != nil {
				t.Fatalf("setup: %v", err)
			}
			request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
			handler := telemetry.Middleware("GET /", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			handler.ServeHTTP(httptest.NewRecorder(), request)

			ctx, cancel := context.WithTimeout(context.Background(), tt.deadline)
			defer cancel()
			if err := stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("stop = %v, want context.DeadlineExceeded", err)
			}
			// The process writes its last line here.
			stream.seal()

			// Cancelling the export closed its connection on the client
			// side, so it has already ended and reported the cancellation,
			// without waiting for the Collector: releasing the Collector
			// only lets its own handler goroutine end. Waiting for the
			// goroutines of both sides to be gone waits for every line the
			// telemetry still had to write.
			close(release)
			goleak.VerifyNone(t, startedBefore)

			// What the SDK reports once the service has stopped reaches the
			// same handler, whether the export, a span or the provider
			// itself is what failed.
			otel.Handle(errors.New("an export reported after the stop"))

			if after := stream.afterSeal(); after != "" {
				t.Errorf("written after the stop returned:\n%s", after)
			}
		})
	}
}

// sealedLog is the log stream of a service that has written its last line:
// it keeps what was written before that line and what after it apart.
type sealedLog struct {
	mu     sync.Mutex
	before strings.Builder
	after  strings.Builder
	sealed bool
}

func (l *sealedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.sealed {
		return l.after.Write(p)
	}
	return l.before.Write(p)
}

// seal closes the stream: what is written from now on is a line after the
// last line of the process.
func (l *sealedLog) seal() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sealed = true
}

// afterSeal returns what was written after the seal.
func (l *sealedLog) afterSeal() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.after.String()
}

// An error the SDK reports once the telemetry has stopped is dropped: the
// lines of the process have ended.
func TestErrorHandlerStopsWriting(t *testing.T) {
	var written strings.Builder
	handler := &errorHandler{logger: newLogger(&written)}

	handler.Handle(errors.New("while the service runs"))
	handler.close()
	handler.Handle(errors.New("after the telemetry stopped"))

	if !strings.Contains(written.String(), "while the service runs") {
		t.Errorf("the handler wrote %q, want the error reported while the service runs", written.String())
	}
	if strings.Contains(written.String(), "after the telemetry stopped") {
		t.Errorf("the handler wrote %q, want nothing after the close", written.String())
	}
}

// closedAddr returns a local address nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}
