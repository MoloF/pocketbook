package main

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// A process that is asked to stop gets the grace time and no more. The child
// that ignores the request is the case that matters: without the kill the
// harness would wait for it for ever, and `make load` and CI with it.
func TestChildHalt(t *testing.T) {
	const (
		// Long enough for a child that obeys to exit by itself on a loaded
		// machine: one that is late would be killed and fail its row.
		grace = time.Second
		// Slack for a loaded machine.
		slack = 3 * time.Second
	)

	tests := []struct {
		name string
		env  map[string]string
		// wantKilled: the child has to be killed once the grace time is over.
		wantKilled bool
		wantCode   int
		wantEnding string
	}{
		{
			name:       "a child that stops when asked exits by itself",
			wantCode:   0,
			wantEnding: "exit status 0",
		},
		{
			name:       "a child that stops with an error keeps its exit code",
			env:        map[string]string{serviceStopCodeEnv: "4"},
			wantCode:   4,
			wantEnding: "exit status 4",
		},
		{
			name:       "a child that ignores SIGTERM is killed after the grace time",
			env:        map[string]string{serviceIgnoreStopEnv: "1"},
			wantKilled: true,
			wantCode:   -1,
			wantEnding: "signal: killed",
		},
	}

	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr := soaktest.FreeAddr(t)
			env := append(os.Environ(), childEnv+"=1", "WALLET_HTTP_ADDR="+addr,
				// A binary built with the race detector sleeps for a second
				// before it exits with 0: this test's whole grace time.
				"GORACE=atexit_sleep_ms=0")
			for key, value := range tt.env {
				env = append(env, key+"="+value)
			}

			c, err := chain.StartChild(filepath.Join(t.TempDir(), "child.log"), grace, false, env, self)
			if err != nil {
				t.Fatalf("startChild: %v", err)
			}
			// Whatever the test finds, the child must not outlive it.
			t.Cleanup(c.Halt)

			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
			healthzURL := "http://" + addr + "/healthz"
			// Once the child answers, it has decided what SIGTERM does to it.
			if err := chain.WaitReady(context.Background(), client, c, "the child", healthzURL, chain.StartTimeout); err != nil {
				t.Fatalf("the child did not start: %v", err)
			}

			start := time.Now()
			halted := make(chan struct{})
			go func() {
				c.Halt()
				close(halted)
			}()
			select {
			case <-halted:
			case <-time.After(grace + slack):
				// The test kills the child itself, so that halt returns.
				_ = syscall.Kill(c.Pid(), syscall.SIGKILL)
				<-halted
				t.Fatalf("halt had not returned %s after the grace time of %s: the child was not killed", slack, grace)
			}
			elapsed := time.Since(start)

			if !c.HasExited() {
				t.Fatal("halt returned while the child still runs")
			}
			if tt.wantKilled && elapsed < grace {
				t.Errorf("the child was gone after %s, want it to get its %s to stop by itself", elapsed, grace)
			}
			if got := c.ExitCode(); got != tt.wantCode {
				t.Errorf("exit code = %d, want %d", got, tt.wantCode)
			}
			if got := c.Ending(); got != tt.wantEnding {
				t.Errorf("ending = %q, want %q", got, tt.wantEnding)
			}
			if harness.Answers(context.Background(), client, healthzURL) == nil {
				t.Error("the child still answers after halt")
			}

			// A second halt, as the deferred ones in run are, finds nothing
			// to stop and returns.
			c.Halt()
		})
	}
}
