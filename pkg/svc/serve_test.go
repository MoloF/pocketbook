package svc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// stopLog records the steps of a stop in the order they happen.
type stopLog struct {
	mu    sync.Mutex
	steps []string
}

func (l *stopLog) add(step string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.steps = append(l.steps, step)
}

func (l *stopLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.steps)
}

// fakeServer serves until its Shutdown, or fails at once with serveErr.
type fakeServer struct {
	log         *stopLog
	serveErr    error
	shutdownErr error
	stopped     chan struct{}
	once        sync.Once
}

func newFakeServer(log *stopLog) *fakeServer {
	return &fakeServer{log: log, stopped: make(chan struct{})}
}

func (s *fakeServer) Serve() error {
	if s.serveErr != nil {
		return s.serveErr
	}
	<-s.stopped
	return nil
}

func (s *fakeServer) Shutdown(context.Context) error {
	s.log.add("requests")
	s.once.Do(func() { close(s.stopped) })
	return s.shutdownErr
}

// testProcess is a process whose every part writes its step of the stop to
// log; its background runs until its context ends.
func testProcess(log *stopLog, out io.Writer, servers ...Server) Process {
	return Process{
		Name:            "test-service",
		Telemetry:       obs.New(out, noop.NewTracerProvider()),
		ShutdownTimeout: 10 * time.Second,
		Servers:         servers,
		Background: func(ctx context.Context) error {
			<-ctx.Done()
			log.add("background")
			return nil
		},
		Close: func(context.Context) { log.add("resources") },
		StopTelemetry: func(context.Context) error {
			log.add("telemetry")
			return nil
		},
	}
}

// A signal ends the requests and the background together; the resources
// close only once both are done, and the telemetry stops last.
func TestServe_order(t *testing.T) {
	log := &stopLog{}
	var out bytes.Buffer
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, testProcess(log, &out, newFakeServer(log), newFakeServer(log))) }()

	cancel()
	if err := <-served; err != nil {
		t.Fatalf("Serve = %v after a stop, want nil", err)
	}
	got := log.all()
	if len(got) != 5 || !slices.Equal(got[3:], []string{"resources", "telemetry"}) {
		t.Errorf("the stop went %v, want the requests and the background, then the resources and the telemetry", got)
	}
	for _, line := range []string{`"msg":"test-service started"`, `"msg":"test-service stopping"`} {
		if !strings.Contains(out.String(), line) {
			t.Errorf("the log has no %s: %s", line, out.String())
		}
	}
}

// A server that fails stops the process while its context lives: the
// background then ends after the requests.
func TestServe_orderAfterAFailure(t *testing.T) {
	log := &stopLog{}
	failing := newFakeServer(log)
	failing.serveErr = errors.New("serve http: the listener is gone")

	if err := Serve(t.Context(), testProcess(log, io.Discard, failing, newFakeServer(log))); !errors.Is(err, failing.serveErr) {
		t.Fatalf("Serve = %v, want %v", err, failing.serveErr)
	}
	want := []string{"requests", "requests", "background", "resources", "telemetry"}
	if got := log.all(); !slices.Equal(got, want) {
		t.Errorf("the stop went %v, want %v", got, want)
	}
}

// Whatever stops the process, the stop is the whole stop, and Serve returns
// what stopped it, else the first failure of the stop.
func TestServe_errors(t *testing.T) {
	cannotRun := errors.New("the line is not read back")
	broken := errors.New("serve http: the listener is gone")
	late := errors.New("stop http server: context deadline exceeded")
	tests := []struct {
		name        string
		background  error
		serveErr    error
		shutdownErr error
		want        error
		wantLine    string
	}{
		{name: "a background that cannot run", background: cannotRun, want: cannotRun, wantLine: `"msg":"test-service cannot run"`},
		{name: "a server that fails", serveErr: broken, want: broken},
		{name: "requests that outlive the stop", shutdownErr: late, want: late},
		{name: "the stop over its error", background: cannotRun, shutdownErr: late, want: cannotRun},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := &stopLog{}
			var out bytes.Buffer
			failing := newFakeServer(log)
			failing.serveErr, failing.shutdownErr = tt.serveErr, tt.shutdownErr
			p := testProcess(log, &out, failing)
			if tt.background != nil {
				p.Background = func(context.Context) error { return tt.background }
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.serveErr == nil && tt.background == nil {
				cancel()
			}

			err := Serve(ctx, p)
			if !errors.Is(err, tt.want) {
				t.Errorf("Serve = %v, want %v", err, tt.want)
			}
			if !slices.Contains(log.all(), "telemetry") {
				t.Errorf("the stop went %v, want it to the end", log.all())
			}
			if tt.wantLine != "" && !strings.Contains(out.String(), tt.wantLine) {
				t.Errorf("the log has no %s: %s", tt.wantLine, out.String())
			}
		})
	}
}

// A background that returns nil before the stop has nothing more to run:
// the process goes on serving.
func TestServe_backgroundDone(t *testing.T) {
	log := &stopLog{}
	p := testProcess(log, io.Discard, newFakeServer(log))
	returned := make(chan struct{})
	p.Background = func(context.Context) error {
		close(returned)
		return nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, p) }()

	<-returned
	select {
	case err := <-served:
		t.Fatalf("Serve = %v once the background was done, want it serving", err)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	if err := <-served; err != nil {
		t.Errorf("Serve = %v after a stop, want nil", err)
	}
}

// The stop has ShutdownTimeout in all: the resources and the telemetry get
// what the requests left of it.
func TestServe_deadline(t *testing.T) {
	log := &stopLog{}
	p := testProcess(log, io.Discard)
	p.ShutdownTimeout = time.Minute
	var closeDeadline, telemetryDeadline time.Time
	p.Close = func(ctx context.Context) { closeDeadline, _ = ctx.Deadline() }
	p.StopTelemetry = func(ctx context.Context) error {
		telemetryDeadline, _ = ctx.Deadline()
		return errors.New("the collector is away")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stopped := time.Now()

	if err := Serve(ctx, p); err != nil {
		t.Fatalf("Serve = %v, want nil: lost spans are no failure", err)
	}
	if closeDeadline.Before(stopped.Add(50*time.Second)) || closeDeadline.After(time.Now().Add(time.Minute)) {
		t.Errorf("the resources close by %v, want a minute after the stop began at %v", closeDeadline, stopped)
	}
	if !telemetryDeadline.Equal(closeDeadline) {
		t.Errorf("the telemetry stops by %v, want the deadline of the stop, %v", telemetryDeadline, closeDeadline)
	}
}

func TestAdminHandler(t *testing.T) {
	var ready atomic.Bool
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	tests := []struct {
		name  string
		ready func() bool
		path  string
		set   bool
		want  int
	}{
		{name: "healthz before the process is ready", ready: ready.Load, path: "/healthz", want: http.StatusServiceUnavailable},
		{name: "healthz once it is", ready: ready.Load, path: "/healthz", set: true, want: http.StatusOK},
		{name: "healthz of a process ready as it runs", ready: nil, path: "/healthz", want: http.StatusOK},
		{name: "metrics", ready: ready.Load, path: "/metrics", want: http.StatusOK},
		{name: "anything else", ready: nil, path: "/", want: http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ready.Store(tt.set)
			listener := listen(t)
			server := HTTPServer(&http.Server{Handler: AdminHandler(telemetry, tt.ready)}, listener)
			go func() { _ = server.Serve() }()
			defer func() { _ = server.Shutdown(t.Context()) }()

			if got := get(t, "http://"+listener.Addr().String()+tt.path); got != tt.want {
				t.Errorf("GET %s = %d, want %d", tt.path, got, tt.want)
			}
		})
	}
}

// Serve opens the admin server on its listener and closes the listener by
// the time it returns.
func TestServe_admin(t *testing.T) {
	log := &stopLog{}
	p := testProcess(log, io.Discard)
	p.Admin = listen(t)
	addr := p.Admin.Addr().String()
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, p) }()

	if got := get(t, "http://"+addr+"/healthz"); got != http.StatusOK {
		t.Errorf("GET /healthz = %d, want 200", got)
	}
	cancel()
	if err := <-served; err != nil {
		t.Fatalf("Serve = %v after a stop, want nil", err)
	}
	var dialer net.Dialer
	if conn, err := dialer.DialContext(t.Context(), "tcp", addr); err == nil {
		_ = conn.Close()
		t.Error("the admin listener takes connections after the stop")
	}
}

func TestListen(t *testing.T) {
	busy := listen(t)
	tests := []struct {
		name      string
		addrs     []string
		wantInErr string
	}{
		{name: "two free ports", addrs: []string{"127.0.0.1:0", "127.0.0.1:0"}},
		{name: "the second address taken", addrs: []string{"127.0.0.1:0", busy.Addr().String()}, wantInErr: busy.Addr().String()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			listeners, err := Listen(t.Context(), tt.addrs...)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("Listen = %v, want an error naming %s", err, tt.wantInErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, listener := range listeners {
				_ = listener.Close()
			}
			if len(listeners) != len(tt.addrs) {
				t.Errorf("Listen opened %d listeners, want %d", len(listeners), len(tt.addrs))
			}
		})
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	listeners, err := Listen(t.Context(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listeners[0].Close() })
	return listeners[0]
}

func get(t *testing.T, url string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	return response.StatusCode
}
