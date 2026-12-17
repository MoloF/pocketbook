package soaktest

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// ServeUntilStopped answers mux's routes on addr until the process gets
// SIGTERM, and returns the exit code of a stand-in that stopped cleanly, 0;
// 2 when addr cannot be listened on and 5 when lifetime passes first.
func ServeUntilStopped(addr string, mux *http.ServeMux, lifetime time.Duration) int {
	terminated := make(chan os.Signal, 1)
	signal.Notify(terminated, syscall.SIGTERM)

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return 2
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()

	select {
	case <-terminated:
		return 0
	case <-time.After(lifetime):
		return 5
	}
}
