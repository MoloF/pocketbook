package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// evalTokens evaluates a JavaScript expression under Node, with k6's token
// module, load/tokens.js, bound as tokens, and decodes its value. The module
// needs nothing from k6, so Node runs it as k6 does.
func evalTokens(t *testing.T, expression string, into any) {
	t.Helper()
	script, err := filepath.Abs(filepath.Join("..", "tokens.js"))
	if err != nil {
		t.Fatal(err)
	}
	module := (&url.URL{Scheme: "file", Path: script}).String()
	code := "import * as tokens from " + strconv.Quote(module) + ";\nconsole.log(JSON.stringify(" + expression + "));"
	out, err := exec.CommandContext(t.Context(), "node", "--input-type=module", "--eval", code).Output()
	if err != nil {
		t.Fatalf("node ran %s: %v", expression, err)
	}
	if err := json.Unmarshal(out, into); err != nil {
		t.Fatalf("node gave %q for %s: %v", out, expression, err)
	}
}

// Each k6 virtual user first renews its token copy at a point of the
// token's life it draws itself, never later than renewBefore ahead of
// expiry: the copies setup signed in at one moment are renewed apart, not
// all at once.
func TestK6FirstRenewal(t *testing.T) {
	const issued, lifetime, renewBefore = 1_000_000, 300_000, 60_000
	tests := []struct {
		name                  string
		lifetime, renewBefore float64
		draw                  float64
		want                  float64
	}{
		{name: "the first draw", lifetime: lifetime, renewBefore: renewBefore, draw: 0, want: issued},
		{name: "a draw halfway", lifetime: lifetime, renewBefore: renewBefore, draw: 0.5, want: issued + 120_000},
		{name: "the last draw", lifetime: lifetime, renewBefore: renewBefore, draw: 0.999, want: issued + 239_760},
		{name: "a token shorter than renewBefore", lifetime: 30_000, renewBefore: renewBefore, draw: 0.5, want: issued},
	}
	calls := make([]string, len(tests))
	for i, tt := range tests {
		calls[i] = fmt.Sprintf("tokens.firstRenewal(%d, %v, %v, %v)", issued, issued+tt.lifetime, tt.renewBefore, tt.draw)
	}
	var got []float64
	evalTokens(t, "["+strings.Join(calls, ", ")+"]", &got)
	for i, tt := range tests {
		if got[i] != tt.want {
			t.Errorf("%s: the first renewal at %v, want %v", tt.name, got[i], tt.want)
		}
	}
}

// k6 waits before its repeats what the harness waits: both are told the
// same numbers, and both count them the same way.
func TestK6PausesAsTheHarness(t *testing.T) {
	calls := make([]string, retryTries+1)
	for repeat := 1; repeat <= retryTries+1; repeat++ {
		calls[repeat-1] = fmt.Sprintf("tokens.retryPause(%d, %d, %d)", repeat, retryFirst.Milliseconds(), retryCeiling.Milliseconds())
	}
	var got []float64
	evalTokens(t, "["+strings.Join(calls, ", ")+"]", &got)
	for i, ms := range got {
		repeat := i + 1
		if want := retryPause(repeat); time.Duration(ms)*time.Millisecond != want {
			t.Errorf("before the repeat %d k6 waits %v ms, the harness %s", repeat, ms, want)
		}
	}
}

// The harness hands k6 its retry numbers on the command line: k6 refuses to
// start without them rather than stop repeating.
func TestK6Args_retries(t *testing.T) {
	env := map[string]string{}
	args := k6Args(config{ScriptPath: "healthz.js"}, profile{Rate: 100, Duration: duration(time.Minute)}, "http://bff", "summary.json")
	for i, arg := range args {
		if arg == "--env" && i+1 < len(args) {
			name, value, _ := strings.Cut(args[i+1], "=")
			env[name] = value
		}
	}
	for _, tt := range []struct {
		name string
		want string
	}{
		{"RETRY_TRIES", strconv.Itoa(retryTries)},
		{"RETRY_FIRST_MS", strconv.FormatInt(retryFirst.Milliseconds(), 10)},
		{"RETRY_CEILING_MS", strconv.FormatInt(retryCeiling.Milliseconds(), 10)},
	} {
		if got, given := env[tt.name]; !given || got != tt.want || got == "0" {
			t.Errorf("k6 gets %s=%q (given %v), want %s", tt.name, got, given, tt.want)
		}
	}
}
