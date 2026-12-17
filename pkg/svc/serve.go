package svc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// The admin server's timeouts, for /healthz and /metrics. Without them a
// client that stops sending its request or reading the answer holds a
// connection and a goroutine as long as it likes.
const (
	adminReadTimeout  = 5 * time.Second
	adminWriteTimeout = 10 * time.Second
	adminIdleTimeout  = time.Minute
)

// Server serves requests on a listener of its own: HTTPServer, or the gRPC
// server of package grpcx.
type Server interface {
	// Serve serves until Shutdown and returns nil after it.
	Serve() error
	// Shutdown stops taking requests and waits for those in flight until ctx
	// is done, then cuts them off. Its error says what did not end in time.
	Shutdown(ctx context.Context) error
}

// Process is a service between its start and its stop, as Serve runs it.
type Process struct {
	// Name begins the lines of the start and the stop, "line-service
	// started"; StartAttrs are the attributes of the first.
	Name       string
	StartAttrs []any
	// Telemetry is what the process reports to. StopTelemetry exports what
	// is still queued, last of all; nil leaves it to the caller.
	Telemetry     *obs.Telemetry
	StopTelemetry func(context.Context) error
	// ShutdownTimeout is the time the whole stop has.
	ShutdownTimeout time.Duration
	// Admin is the listener of /healthz and /metrics; nil serves neither.
	Admin net.Listener
	// Ready tells /healthz whether the process takes work: 200 while it
	// reports true, 503 before. Nil: ready as long as it runs.
	Ready func() bool
	// Servers serve the requests, and stop first, in their order.
	Servers []Server
	// Background runs the process's loops until its context is cancelled
	// and returns once all have. An error it returns before that stops the
	// process: a part it cannot run without failed.
	Background func(context.Context) error
	// Close closes what the requests and the background worked through,
	// once both have stopped, within the deadline of its context.
	Close func(context.Context)
}

// Serve runs the process until ctx is cancelled, a server fails or the
// background fails, then stops it. The servers stop taking requests and wait
// for those in flight; the background ends, at once when ctx is cancelled
// and after the requests otherwise; the resources close once both are done,
// and the telemetry stops last.
//
// The servers' wait fits in ShutdownTimeout. The resources and the
// telemetry get the rest of it, and a resource with its own timer, such as a
// pool's close, may outlast it.
//
// The listeners are closed by the time Serve returns. The error is the one
// that stopped the process, else the first one of the stop.
func Serve(ctx context.Context, p Process) error {
	logger := p.Telemetry.Logger
	servers := slices.Clone(p.Servers)
	if p.Admin != nil {
		// Last of all: health and metrics answer while the requests drain.
		servers = append(servers, HTTPServer(adminServer(p.Telemetry, p.Ready), p.Admin))
	}

	// Derived from ctx: a signal ends the background with the requests, and
	// a failed server ends it through stopBackground.
	backgroundCtx, stopBackground := context.WithCancel(ctx)
	defer stopBackground()
	failed, backgroundDone := runBackground(backgroundCtx, p.Background)
	served, serveErrs, serving := runServers(servers)
	logger.Info(p.Name+" started", p.StartAttrs...)

	var runErr error
	select {
	case <-ctx.Done():
	case <-served:
		// A server returns before its Shutdown only when it fails.
	case runErr = <-failed:
		logger.Error(p.Name+" cannot run", "error", runErr.Error())
	}
	logger.Info(p.Name + " stopping")

	stopCtx, cancel := context.WithTimeout(context.Background(), p.ShutdownTimeout)
	defer cancel()
	shutdownErrs := make([]error, len(servers))
	for i, server := range servers {
		shutdownErrs[i] = server.Shutdown(stopCtx)
	}
	serving.Wait()

	stopBackground()
	<-backgroundDone
	if p.Close != nil {
		p.Close(stopCtx)
	}
	if p.StopTelemetry != nil {
		if err := p.StopTelemetry(stopCtx); err != nil {
			// Lost spans are no failure: the process has stopped as asked.
			logger.Warn("spans not exported before shutdown", "error", err.Error())
		}
	}
	return cmp.Or(slices.Concat([]error{runErr}, serveErrs, shutdownErrs)...)
}

// runBackground runs background on a goroutine of its own. The first
// channel gets its error when it fails while ctx lives; the second is
// closed when it has returned.
func runBackground(ctx context.Context, background func(context.Context) error) (<-chan error, <-chan struct{}) {
	failed := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if background == nil {
			return
		}
		if err := background(ctx); err != nil && ctx.Err() == nil {
			failed <- err
		}
	}()
	return failed, done
}

// runServers runs every server on a goroutine of its own. The channel gets a
// value each time one of them returns; the errors are theirs, to be read
// once the group is done.
func runServers(servers []Server) (<-chan struct{}, []error, *sync.WaitGroup) {
	returned := make(chan struct{}, len(servers))
	errs := make([]error, len(servers))
	var group sync.WaitGroup
	for i, server := range servers {
		group.Go(func() {
			errs[i] = server.Serve()
			returned <- struct{}{}
		})
	}
	return returned, errs, &group
}

// HTTPServer returns server, serving on listener, as a Server.
func HTTPServer(server *http.Server, listener net.Listener) Server {
	return httpServer{server: server, listener: listener}
}

type httpServer struct {
	server   *http.Server
	listener net.Listener
}

func (s httpServer) Serve() error {
	if err := s.server.Serve(s.listener); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", err)
	}
	return nil
}

func (s httpServer) Shutdown(ctx context.Context) error {
	if err := s.server.Shutdown(ctx); err != nil {
		// Requests still in flight at the deadline: nothing outlives the
		// process, so their connections are closed.
		_ = s.server.Close()
		return fmt.Errorf("stop http server: %w", err)
	}
	return nil
}

// AdminHandler serves GET /healthz and GET /metrics. /healthz answers 200
// while ready reports true and 503 before; a nil ready is always true.
func AdminHandler(telemetry *obs.Telemetry, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", healthz(ready)))
	mux.Handle("GET /metrics", telemetry.MetricsHandler())
	return mux
}

func healthz(ready func() bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if ready != nil && !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func adminServer(telemetry *obs.Telemetry, ready func() bool) *http.Server {
	return &http.Server{
		Handler:      AdminHandler(telemetry, ready),
		ReadTimeout:  adminReadTimeout,
		WriteTimeout: adminWriteTimeout,
		IdleTimeout:  adminIdleTimeout,
		// Without a logger net/http writes its errors as plain text on
		// stderr, beside the JSON stream of the process.
		ErrorLog: slog.NewLogLogger(telemetry.Logger.Handler(), slog.LevelWarn),
	}
}

// Listen listens on TCP at every address, in order. On an error it closes
// the listeners it has opened.
func Listen(ctx context.Context, addrs ...string) ([]net.Listener, error) {
	var config net.ListenConfig
	listeners := make([]net.Listener, 0, len(addrs))
	for _, addr := range addrs {
		listener, err := config.Listen(ctx, "tcp", addr)
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			return nil, fmt.Errorf("listen on %q: %w", addr, err)
		}
		listeners = append(listeners, listener)
	}
	return listeners, nil
}
