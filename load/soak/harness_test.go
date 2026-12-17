package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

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
		serviceAddr: soaktest.FreeAddr(t),
		reportsDir:  filepath.Join(t.TempDir(), "reports"),
	}
	args := []string{
		harnessArg,
		"-profile", profileName,
		"-budgets", soaktest.WriteBudgets(t, profiles),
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
	return harness.Answers(context.Background(), client, "http://"+h.serviceAddr+"/healthz") == nil
}

// exitCode returns the exit code behind an error of Run or Wait.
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

// The exit code is all `make load` and CI see of a run. Only a run within
// its budgets ends with 0; an exceeded budget, and a run with nothing to
// judge, end with another code.
func TestExitCode(t *testing.T) {
	// The harness samples the service every 5 s here, as under `make load`,
	// so the load lasts long enough for two samples in its last two thirds.
	const (
		withinBudgets = `{"smoke": {"rate": 10, "duration": "12s", "budgets": {"errors": 0, "memory_peak_mib": 200}}}`
		// The stand-in service reports 28 MiB.
		memoryOverBudget = `{"smoke": {"rate": 10, "duration": "12s", "budgets": {"errors": 0, "memory_peak_mib": 20}}}`
		shortSoak        = `{"soak": {` + soaktest.SoakRates + `, "duration": "4m59s", "budgets": ` + soaktest.AllBudgets + `}}`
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
			flags:      []string{"-collector-health", "http://" + soaktest.FreeAddr(t) + "/"},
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
func TestRun_signal(t *testing.T) {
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
			printed := startUntilServiceUp(t, h)

			interrupted := time.Now()
			if err := h.cmd.Process.Signal(tt.signal); err != nil {
				t.Fatalf("signal the harness: %v", err)
			}
			// The pipe ends when the harness exits.
			var output string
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

// startUntilServiceUp starts the harness process and returns once it has
// started the service, when there is something to stop. The channel gets
// everything the harness printed once it exits.
func startUntilServiceUp(t *testing.T, h *harnessProcess) <-chan string {
	t.Helper()
	stdout, err := h.cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	if err := h.cmd.Start(); err != nil {
		t.Fatalf("start the harness: %v", err)
	}
	t.Cleanup(func() { _ = h.cmd.Process.Kill() })

	// The lines are read as they come: the one that says the service is up
	// tells when there is something to stop.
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

	select {
	case <-serviceUp:
	case output := <-printed:
		_ = h.cmd.Wait()
		t.Fatalf("the harness exited before it started the service:\n%s", output)
	case <-time.After(time.Minute):
		t.Fatal("the harness has not started the service in a minute")
	}
	return printed
}

// harnessRun is a harness run a test prepares: a stand that answers, a free
// address for every process it starts, and the test binary in every role.
type harnessRun struct {
	cfg chain.Config
}

func newHarness(t *testing.T, profileName, profiles string) *harnessRun {
	t.Helper()
	t.Setenv(childEnv, "1")

	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	return &harnessRun{cfg: chain.Config{
		Profile:            profileName,
		BudgetsPath:        soaktest.WriteBudgets(t, profiles),
		ScriptPath:         "healthz.js",
		ServicePath:        self,
		ServiceAddr:        soaktest.FreeAddr(t),
		ServiceGRPCAddr:    soaktest.FreeAddr(t),
		LinePath:           self,
		LineAddr:           soaktest.FreeAddr(t),
		FeedPath:           self,
		FeedAddr:           soaktest.FreeAddr(t),
		K6Path:             self,
		TracesEndpoint:     "http://127.0.0.1:4318/v1/traces",
		CollectorHealthURL: collector.URL,
		ReportsDir:         filepath.Join(t.TempDir(), "reports"),
		SpansDir:           t.TempDir(),
		SampleEvery:        20 * time.Millisecond,
		ReconcileEvery:     20 * time.Millisecond,
		// The end-of-run waits are the service's own numbers: the tests use
		// short ones, as with the ledger checks.
		LineRemoveAfter:   200 * time.Millisecond,
		CatalogSyncEvery:  20 * time.Millisecond,
		KafkaBroker:       theStand.KafkaBrokers(t)[0],
		RedisAddr:         theStand.RedisAddr(t),
		RedisUser:         "line_load",
		RedisKeys:         soaktest.AdminScan(t, theStand),
		RedisPoolSize:     2,
		RedisPassword:     theStand.RedisPassword(t, "line_load"),
		LineRedisPassword: theStand.RedisPassword(t, "line"),
		LineNamesTTL:      "6h",
	}}
}

// run runs the harness and fails the test if it leaves any of the processes
// it started running.
func (h *harnessRun) run(ctx context.Context, t *testing.T) (passed bool, err error) {
	t.Helper()
	passed, err = run(ctx, h.cfg, log.New(io.Discard, "", 0))

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	for name, addr := range map[string]string{
		measure.WalletProcess: h.cfg.ServiceAddr,
		measure.LineProcess:   h.cfg.LineAddr,
		measure.FeedProcess:   h.cfg.FeedAddr,
	} {
		if harness.Answers(context.Background(), client, "http://"+addr+"/healthz") == nil {
			t.Errorf("%s still answers after the run: the harness left it running", name)
		}
	}
	return passed, err
}

// report returns the report the run has written, or nil if there is none.
func (h *harnessRun) report(t *testing.T) *writtenReport {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(h.cfg.ReportsDir, h.cfg.Profile+"-*Z.json"))
	if err != nil {
		t.Fatalf("look for the report: %v", err)
	}
	if len(paths) == 0 {
		return nil
	}
	data, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatalf("read the report: %v", err)
	}
	var written writtenReport
	if err := json.Unmarshal(data, &written); err != nil {
		t.Fatalf("report %s is not JSON: %v", paths[0], err)
	}
	markdown, err := os.ReadFile(strings.TrimSuffix(paths[0], ".json") + ".md")
	if err != nil {
		t.Fatalf("read the Markdown report: %v", err)
	}
	written.markdown = string(markdown)
	return &written
}

// writtenReport is the part of a report file the tests look at.
type writtenReport struct {
	Passed   bool             `json:"passed"`
	Failures []string         `json:"failures"`
	Checks   []verdict.Check  `json:"checks"`
	Samples  []any            `json:"samples"`
	Outcome  *measure.Outcome `json:"outcome"`

	markdown string
}
