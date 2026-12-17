package app

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/pgpool"
)

// A service that cannot reach its database does not start: it says why,
// without the password of its connection string, and leaves nothing open.
// The goroutines it may have left are looked for when the package ends.
func TestServiceDoesNotStartWithoutItsDatabase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// The connection string of a real database of the stand, with another
	// password.
	wrongPassword, err := url.Parse(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatalf("parse the connection string of the stand: %v", err)
	}
	wrongPassword.User = url.UserPassword(wrongPassword.User.Username(), passwordOfTheTest)

	tests := []struct {
		name string
		dsn  string
		// wantInErr is a part of the text of the error.
		wantInErr string
	}{
		{
			// The driver quotes the string it could not read and hides the
			// password where it finds one. In this string, with the last
			// word left without a value, it finds none.
			name:      "a string that is not a connection string",
			dsn:       "user=wallet password = " + passwordOfTheTest + " host",
			wantInErr: "WALLET_POSTGRES_DSN: not a connection string of PostgreSQL",
		},
		{
			name:      "nothing listens at the address",
			dsn:       "postgres://wallet:" + passwordOfTheTest + "@" + closedAddr(t) + "/pocketbook?sslmode=disable",
			wantInErr: "reach PostgreSQL",
		},
		{
			// connect_timeout, in seconds, keeps the test short: the
			// service itself would wait for pgpool.ConnectTimeout.
			name:      "a server that takes the connection and never answers",
			dsn:       "postgres://wallet:" + passwordOfTheTest + "@" + silentServer(t) + "/pocketbook?sslmode=disable&connect_timeout=1",
			wantInErr: "reach PostgreSQL",
		},
		{
			name:      "a password the database does not accept",
			dsn:       wrongPassword.String(),
			wantInErr: "reach PostgreSQL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var listenConfig net.ListenConfig
			listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			cfg := withDatabase(t, Config{
				TracesEndpoint:  "http://" + closedAddr(t) + "/v1/traces",
				ShutdownTimeout: 10 * time.Second,
				PostgresDSN:     tt.dsn,
			})

			started := time.Now()
			err = serve(ctx, cfg, listener, listen(t))

			if err == nil {
				t.Fatal("serve returned nil, want the error of a service that did not start")
			}
			if !strings.Contains(err.Error(), tt.wantInErr) {
				t.Errorf("error = %q, want it to contain %q", err.Error(), tt.wantInErr)
			}
			if strings.Contains(err.Error(), passwordOfTheTest) {
				t.Errorf("the error shows the password of the connection string: %q", err.Error())
			}
			if elapsed := time.Since(started); elapsed > pgpool.ConnectTimeout/2 {
				t.Errorf("serve returned after %s, want it not to wait for the %s it gives a database to answer", elapsed, pgpool.ConnectTimeout)
			}
			if closeErr := listener.Close(); !errors.Is(closeErr, net.ErrClosed) {
				t.Errorf("listener.Close() = %v, want it closed by serve already", closeErr)
			}
		})
	}
}

// A database that stops answering must not hold the service when it is told
// to stop. The check that waits for an answer is cancelled, and the driver
// then takes up to 15 seconds over the connection of a cancelled query: the
// service does not wait for it.
func TestServiceStopsWhileItsDatabaseHangs(t *testing.T) {
	const slack = 3 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	direct, err := url.Parse(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatalf("parse the connection string of the stand: %v", err)
	}
	database := newHangingProxy(t, direct.Host)
	throughProxy := *direct
	throughProxy.Host = database.addr()

	service := startService(t, Config{
		TracesEndpoint:    "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:   10 * time.Second,
		PostgresDSN:       throughProxy.String(),
		ReconcileInterval: 20 * time.Millisecond,
	})
	const lastSuccess = "ledger_reconcile_last_success_timestamp_seconds"
	service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > 0 })

	database.hang()
	// The checks stop succeeding: the one in flight now waits for an answer
	// that does not come.
	stalled := service.waitForGauge(t, lastSuccess, func(float64) bool { return true })
	time.Sleep(200 * time.Millisecond)
	if now, _ := service.gauge(t, lastSuccess); now != stalled {
		// A check slipped through before the database hung: look again.
		stalled = now
		time.Sleep(200 * time.Millisecond)
		if now, _ := service.gauge(t, lastSuccess); now != stalled {
			t.Fatalf("the checks still succeed %v after the database hung", 400*time.Millisecond)
		}
	}

	elapsed, err := service.stop(t)
	if err != nil {
		t.Errorf("service stopped with %v, want nil: connections it could not close are a warning", err)
	}
	if elapsed > pgpool.CloseTimeout+slack {
		t.Errorf("the service returned %s after it was told to stop, want it not to wait for a database that hangs", elapsed)
	}
}

// silentServer listens, takes every connection and never writes a byte, as
// a database behind a dead network does. It returns its address.
func silentServer(t *testing.T) string {
	t.Helper()
	proxy := newHangingProxy(t, "")
	proxy.hang()
	return proxy.addr()
}

// hangingProxy stands between the service and its database. It passes every
// byte on until it is told to hang; from then on the connections stay open
// and nothing moves through them, in either direction, and a new connection
// is taken and left without an answer.
type hangingProxy struct {
	listener net.Listener
	// target is the address of the database.
	target string

	// hung is closed by hang, done when the test ends.
	hung chan struct{}
	done chan struct{}

	mu    sync.Mutex
	conns []net.Conn
	// working counts the goroutines of the proxy: the test ends only after
	// the last of them.
	working sync.WaitGroup
}

func newHangingProxy(t *testing.T, target string) *hangingProxy {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &hangingProxy{
		listener: listener,
		target:   target,
		hung:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	p.working.Go(p.accept)

	t.Cleanup(func() {
		close(p.done)
		_ = p.listener.Close()
		p.mu.Lock()
		for _, conn := range p.conns {
			_ = conn.Close()
		}
		p.mu.Unlock()
		p.working.Wait()
	})
	return p
}

func (p *hangingProxy) addr() string {
	return p.listener.Addr().String()
}

// hang makes the proxy stop passing bytes on.
func (p *hangingProxy) hang() {
	close(p.hung)
}

func (p *hangingProxy) isHung() bool {
	select {
	case <-p.hung:
		return true
	default:
		return false
	}
}

// keep remembers a connection, to close it when the test ends. It returns
// false when the test has ended already: the connection is closed at once.
func (p *hangingProxy) keep(conn net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.done:
		_ = conn.Close()
		return false
	default:
		p.conns = append(p.conns, conn)
		return true
	}
}

func (p *hangingProxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		if !p.keep(client) {
			return
		}
		if p.isHung() {
			// Taken and left alone.
			continue
		}

		var dialer net.Dialer
		server, err := dialer.DialContext(context.Background(), "tcp", p.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		if !p.keep(server) {
			return
		}
		p.working.Go(func() { p.pass(server, client) })
		p.working.Go(func() { p.pass(client, server) })
	}
}

// pass copies what it reads from one side to the other until the proxy
// hangs; what it reads after that goes nowhere. It returns when a side is
// closed.
func (p *hangingProxy) pass(to, from net.Conn) {
	buffer := make([]byte, 32*1024)
	for {
		n, err := from.Read(buffer)
		if err != nil {
			// The other side learns of it, unless the proxy hangs: then
			// nothing passes, the end of a connection included.
			if !p.isHung() {
				_ = to.Close()
			}
			return
		}
		if p.isHung() {
			continue
		}
		if _, err := to.Write(buffer[:n]); err != nil {
			return
		}
	}
}
