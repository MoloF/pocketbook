package app

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/pgpool"
)

// A database that takes the connection and never answers must not keep the
// service from giving up: the start has a deadline of its own,
// pgpool.ConnectTimeout. The connection string here has the form of
// .env.example, without connect_timeout, and the driver sets no limit by itself:
// without the deadline of the service the start would wait for ever.
func TestServiceGivesUpOnADatabaseThatNeverAnswers(t *testing.T) {
	const slack = 5 * time.Second

	// Longer than the service may take: a start that outlives its deadline
	// still ends, and the test says by how much.
	ctx, cancel := context.WithTimeout(context.Background(), 3*pgpool.ConnectTimeout)
	defer cancel()

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	cfg := withDatabase(t, Config{
		TracesEndpoint:  "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout: 10 * time.Second,
		PostgresDSN:     "postgres://wallet:" + passwordOfTheTest + "@" + silentServer(t) + "/pocketbook?sslmode=disable",
	})

	started := time.Now()
	err = serve(ctx, cfg, listener, listen(t))
	elapsed := time.Since(started)

	if err == nil {
		t.Fatal("serve returned nil, want the error of a service that did not start")
	}
	if !strings.Contains(err.Error(), "reach PostgreSQL") {
		t.Errorf("error = %q, want it to contain %q", err.Error(), "reach PostgreSQL")
	}
	if strings.Contains(err.Error(), passwordOfTheTest) {
		t.Errorf("the error shows the password of the connection string: %q", err.Error())
	}
	if elapsed < pgpool.ConnectTimeout-time.Second || elapsed > pgpool.ConnectTimeout+slack {
		t.Errorf("serve returned after %s, want it to give the database %s and no more", elapsed, pgpool.ConnectTimeout)
	}
	if closeErr := listener.Close(); !errors.Is(closeErr, net.ErrClosed) {
		t.Errorf("listener.Close() = %v, want it closed by serve already", closeErr)
	}
}
