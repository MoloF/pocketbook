package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A sample the service did not give fails the run even when every budget
// holds: a slope over a series with a hole in it proves nothing.
func TestRunFailsWhenASampleIsMissed(t *testing.T) {
	tests := []struct {
		name string
		// missed is the number of the sample the service does not give.
		missed string
	}{
		{name: "the first sample", missed: "1"},
		{name: "a sample in the middle of the load", missed: "5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, "smoke", shortSmoke)
			t.Setenv(k6SummaryEnv, cleanSummary)
			t.Setenv(serviceFailScrapeEnv, tt.missed)
			// A stand-in built with the race detector would otherwise sleep
			// for a second before each clean exit.
			t.Setenv("GORACE", "atexit_sleep_ms=0")

			passed, err := h.run(context.Background(), t)
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			if passed {
				t.Error("a run with a missed sample passed")
			}

			written := h.report(t)
			if written == nil {
				t.Fatal("no report was written")
			}
			if written.Passed {
				t.Error("report says the run passed")
			}
			// The budgets hold: the missed sample alone fails the run.
			if got := failed(written.Checks); got != "" {
				t.Errorf("report shows exceeded checks %q, want none", got)
			}
			if len(written.Failures) != 1 ||
				!strings.HasPrefix(written.Failures[0], "1 of ") ||
				!strings.Contains(written.Failures[0], "samples failed") {
				t.Errorf("report names failures %q, want only the one missed sample", written.Failures)
			}
		})
	}
}

// harnessProcess is the harness started as a process of its own, the way
// `make load` starts it, with stand-ins for the service and k6.
type harnessProcess struct {
	cmd *exec.Cmd
	// serviceAddr is where the harness starts the service.
	serviceAddr string
	reportsDir  string
}

// newHarnessProcess prepares the harness process without starting it. env
// tells the stand-ins how to behave; flags are added to the command line and
// override the ones set here.
func newHarnessProcess(t *testing.T, profileName, profiles string, env []string, flags ...string) *harnessProcess {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	h := &harnessProcess{
		serviceAddr: freeAddr(t),
		reportsDir:  filepath.Join(t.TempDir(), "reports"),
	}
	args := []string{
		harnessArg,
		"-profile", profileName,
		"-budgets", writeBudgets(t, profiles),
		"-script", "healthz.js",
		"-service", self,
		"-service-addr", h.serviceAddr,
		"-k6", self,
		"-collector-health", collector.URL,
		"-reports", h.reportsDir,
	}
	// A harness that hangs is killed, so the test fails instead of hanging.
	ctx, cancel := context.WithTimeout(context.Background(), standInLifetime)
	t.Cleanup(cancel)
	h.cmd = exec.CommandContext(ctx, self, append(args, flags...)...)
	h.cmd.Env = append(append(os.Environ(), childEnv+"=1"), env...)
	return h
}

// serviceAnswers reports whether the service the harness started still
// answers.
func (h *harnessProcess) serviceAnswers() bool {
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	return answers(context.Background(), client, "http://"+h.serviceAddr+"/healthz") == nil
}

// exitCode returns the exit code behind the error of Run or Wait.
func exitCode(t *testing.T, err error) int {
	t.Helper()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exitErr):
		return exitErr.ExitCode()
	default:
		t.Fatalf("run the harness: %v", err)
		return 0
	}
}

// RM-0001 AC-06: the exit code is all that `make load` and CI see of a run. Only a
// run within its budgets ends with 0; an exceeded budget and a run there was
// nothing to judge in end with a code that is not 0.
func TestExitCode(t *testing.T) {
	// The harness samples the service every 5 s here, as under `make load`,
	// so the load lasts long enough for two samples in its last two thirds.
	const (
		withinBudgets = `{"smoke": {"rate": 10, "duration": "12s", "budgets": {"errors": 0, "memory_peak_mib": 200}}}`
		// The stand-in service reports 28 MiB.
		memoryOverBudget = `{"smoke": {"rate": 10, "duration": "12s", "budgets": {"errors": 0, "memory_peak_mib": 20}}}`
		shortSoak        = `{"soak": {` + soakRates + `, "duration": "4m59s", "budgets": ` + allBudgets + `}}`
		// withinBudgets with the RSS slope budget added to it.
		shortWithRSSSlope = `{"smoke": {"rate": 10, "duration": "12s", "budgets": {"errors": 0, "memory_peak_mib": 200, "memory_slope_mib_per_min": 1}}}`
	)

	tests := []struct {
		name     string
		profile  string
		profiles string
		flags    []string
		// wantZero: the run passes; any other run must end with a code that
		// is not 0.
		wantZero bool
		// wantOutput are parts of what the harness must print.
		wantOutput []string
		wantReport bool
	}{
		{
			name:       "a run within its budgets",
			profile:    "smoke",
			profiles:   withinBudgets,
			wantZero:   true,
			wantOutput: []string{"load: PASS"},
			wantReport: true,
		},
		{
			name:       "a run that exceeds a budget",
			profile:    "smoke",
			profiles:   memoryOverBudget,
			wantOutput: []string{"EXCEEDED", "load: FAIL"},
			wantReport: true,
		},
		{
			name:       "a soak shorter than five minutes",
			profile:    "soak",
			profiles:   shortSoak,
			wantOutput: []string{"a run of 4m59s with the budget memory_slope_mib_per_min is refused"},
		},
		{
			// The run within its budgets above, refused once it has the RSS
			// slope budget: the refusal follows the budget, not the name soak.
			name:       "a profile that is not a soak, with the RSS slope budget and shorter than five minutes",
			profile:    "smoke",
			profiles:   shortWithRSSSlope,
			wantOutput: []string{"a run of 12s with the budget memory_slope_mib_per_min is refused"},
		},
		{
			name:       "a profile the budgets file does not have",
			profile:    "stress",
			profiles:   withinBudgets,
			wantOutput: []string{`no profile "stress"`},
		},
		{
			name:       "a stand that is down",
			profile:    "smoke",
			profiles:   withinBudgets,
			flags:      []string{"-collector-health", "http://" + freeAddr(t) + "/"},
			wantOutput: []string{"the stand is not up, run `make up` first"},
		},
		{
			name:       "an argument that is not a flag",
			profile:    "smoke",
			profiles:   withinBudgets,
			flags:      []string{"soak"},
			wantOutput: []string{`unexpected argument "soak"`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Each run is a process tree of its own on its own port.
			t.Parallel()

			h := newHarnessProcess(t, tt.profile, tt.profiles, []string{k6SummaryEnv + "=" + cleanSummary}, tt.flags...)
			var output bytes.Buffer
			h.cmd.Stdout = &output
			h.cmd.Stderr = &output
			code := exitCode(t, h.cmd.Run())

			if (code == 0) != tt.wantZero {
				t.Errorf("exit code = %d, want zero: %v\n%s", code, tt.wantZero, output.String())
			}
			for _, want := range tt.wantOutput {
				if !strings.Contains(output.String(), want) {
					t.Errorf("output does not contain %q:\n%s", want, output.String())
				}
			}
			reports, err := filepath.Glob(filepath.Join(h.reportsDir, tt.profile+"-*Z.md"))
			if err != nil {
				t.Fatalf("look for the report: %v", err)
			}
			if (len(reports) == 1) != tt.wantReport {
				t.Errorf("reports written: %v, want one: %v", reports, tt.wantReport)
			}
			if h.serviceAnswers() {
				t.Error("the service still answers after the harness exited")
			}
		})
	}
}

// A signal to the harness process, as the terminal sends on Ctrl-C and CI
// when a job is cancelled, ends the run as a failed one and leaves nothing
// running.
func TestSignalStopsTheHarnessAndWhatItStarted(t *testing.T) {
	tests := []struct {
		name   string
		signal syscall.Signal
	}{
		{name: "SIGINT", signal: syscall.SIGINT},
		{name: "SIGTERM", signal: syscall.SIGTERM},
		{name: "SIGHUP", signal: syscall.SIGHUP},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := newHarnessProcess(t, "smoke", longSmoke, []string{k6SummaryEnv + "=" + cleanSummary})
			stdout, err := h.cmd.StdoutPipe()
			if err != nil {
				t.Fatalf("pipe: %v", err)
			}
			if err := h.cmd.Start(); err != nil {
				t.Fatalf("start the harness: %v", err)
			}
			t.Cleanup(func() { _ = h.cmd.Process.Kill() })

			// The lines are read as they come: the one that says the service
			// is up tells when there is something to stop.
			serviceUp := make(chan struct{})
			printed := make(chan string, 1)
			go func() {
				var all strings.Builder
				seen := false
				lines := bufio.NewScanner(stdout)
				for lines.Scan() {
					all.WriteString(lines.Text() + "\n")
					if !seen && strings.Contains(lines.Text(), "wallet-service is up") {
						seen = true
						close(serviceUp)
					}
				}
				printed <- all.String()
			}()

			var output string
			select {
			case <-serviceUp:
			case output = <-printed:
				_ = h.cmd.Wait()
				t.Fatalf("the harness exited before it started the service:\n%s", output)
			case <-time.After(time.Minute):
				t.Fatal("the harness has not started the service in a minute")
			}

			interrupted := time.Now()
			if err := h.cmd.Process.Signal(tt.signal); err != nil {
				t.Fatalf("signal the harness: %v", err)
			}
			// The pipe ends when the harness exits.
			select {
			case output = <-printed:
			case <-time.After(time.Minute):
				t.Fatal("the harness still runs a minute after the signal")
			}
			code := exitCode(t, h.cmd.Wait())

			if code != 1 {
				t.Errorf("exit code = %d, want 1\n%s", code, output)
			}
			if elapsed := time.Since(interrupted); elapsed > 20*time.Second {
				t.Errorf("the harness exited %s after the signal, want it not to wait for the load of 30 s", elapsed)
			}
			if !strings.Contains(output, "the run was interrupted") || !strings.Contains(output, "load: FAIL") {
				t.Errorf("output does not name the interrupt as the failure:\n%s", output)
			}
			if h.serviceAnswers() {
				t.Error("the service still answers after the harness exited")
			}
		})
	}
}
