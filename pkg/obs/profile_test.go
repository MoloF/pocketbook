package obs

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// fakePyroscope stands in for Pyroscope: it records the name of every
// profile pushed to its /ingest.
type fakePyroscope struct {
	server *httptest.Server

	mu    sync.Mutex
	names []string
}

func newFakePyroscope(t *testing.T) *fakePyroscope {
	t.Helper()
	p := &fakePyroscope{}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		p.mu.Lock()
		defer p.mu.Unlock()
		if r.URL.Path == "/ingest" {
			p.names = append(p.names, r.URL.Query().Get("name"))
		}
	}))
	t.Cleanup(p.server.Close)
	return p
}

func (p *fakePyroscope) received() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.names...)
}

// Without an address nothing profiles: no profiler, no goroutine, not one
// allocation, so a service that is not profiled pays nothing for it. The
// package's leak check fails a goroutine left behind.
func TestStartProfiler_off(t *testing.T) {
	handler := &errorHandler{logger: newLogger(io.Discard)}
	allocs := testing.AllocsPerRun(100, func() {
		p, err := startProfiler("obs-test", "", handler)
		if p != nil || err != nil {
			t.Fatalf("startProfiler without an address = %v, %v; want nil, nil", p, err)
		}
	})
	if allocs != 0 {
		t.Errorf("startProfiler without an address allocates %v times, want 0", allocs)
	}
	var off *profiler
	if err := off.stop(context.Background()); err != nil {
		t.Errorf("stop of no profiler = %v, want nil", err)
	}
}

func TestStartProfiler_invalidAddress(t *testing.T) {
	handler := &errorHandler{logger: newLogger(io.Discard)}
	for _, address := range []string{"localhost:4040", "ftp://localhost:4040", "http://", "http://local host/"} {
		t.Run(address, func(t *testing.T) {
			p, err := startProfiler("obs-test", address, handler)
			if err == nil {
				_ = p.stop(context.Background())
				t.Fatalf("startProfiler(%q) succeeded, want an error", address)
			}
		})
	}
}

// The profiles reach Pyroscope under the service's name, labelled with the
// service and the version of its code.
func TestStartProfiler_pushes(t *testing.T) {
	pyroscope := newFakePyroscope(t)
	p, err := startProfiler("obs-test", pyroscope.server.URL, &errorHandler{logger: newLogger(io.Discard)})
	if err != nil {
		t.Fatalf("startProfiler: %v", err)
	}
	p.pyroscope.Flush(true)
	if err := p.stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}

	names := pyroscope.received()
	if len(names) == 0 {
		t.Fatal("Pyroscope received no profile")
	}
	for _, name := range names {
		if !strings.HasPrefix(name, "obs-test") || !strings.Contains(name, "service=obs-test") || !strings.Contains(name, "version=") {
			t.Errorf("a profile named %q, want the service obs-test with the labels service and version", name)
		}
	}
}

// A Pyroscope that never answers holds the stop no longer than its
// deadline, and the upload in flight is cancelled with it.
func TestProfiler_stopAtDeadline(t *testing.T) {
	const (
		deadline = 300 * time.Millisecond
		slack    = 3 * time.Second
	)
	address := strings.TrimSuffix(hungCollector(t), "/v1/traces")
	startedBefore := goleak.IgnoreCurrent()

	p, err := startProfiler("obs-test", address, &errorHandler{logger: newLogger(io.Discard)})
	if err != nil {
		t.Fatalf("startProfiler: %v", err)
	}
	p.pyroscope.Flush(false)

	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	start := time.Now()
	err = p.stop(ctx)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("stop = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > deadline+slack {
		t.Errorf("stop took %v, want it to return at its %v deadline", elapsed, deadline)
	}
	goleak.VerifyNone(t, startedBefore)
}

// The rates of the profiles of locks and blocking hold while the profiler
// runs and are taken back when it stops: a service without Pyroscope pays
// nothing for them.
func TestProfiler_samplingRates(t *testing.T) {
	pyroscope := newFakePyroscope(t)
	p, err := startProfiler("obs-test", pyroscope.server.URL, &errorHandler{logger: newLogger(io.Discard)})
	if err != nil {
		t.Fatalf("startProfiler: %v", err)
	}
	if got := runtime.SetMutexProfileFraction(-1); got != mutexFraction {
		t.Errorf("the mutex fraction while profiling = %d, want %d", got, mutexFraction)
	}
	if err := p.stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 0 {
		t.Errorf("the mutex fraction after the stop = %d, want 0", got)
	}
}
