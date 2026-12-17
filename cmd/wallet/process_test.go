package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/internal/wallet"
	"github.com/MoloF/pocketbook/pkg/standtest"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// runMainEnv makes the test binary run main and nothing else: the tests
// start it as the wallet-service process.
const runMainEnv = "WALLET_TEST_RUN_MAIN"

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

// theStand is the PostgreSQL the service processes of the tests connect to.
// It is set by TestMain before the first test.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		main()
		// main returns only after a clean stop; a failed one exits with 1.
		os.Exit(0)
	}
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "idem", "inbox", "outbox"),
		},
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// topicsCreated makes the topics the service reads, once for the package:
// the processes of the tests read the topics of the stand by their names.
var topicsCreated sync.Once

func createTopics(t *testing.T) {
	t.Helper()
	topicsCreated.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, topic := range []string{"line.odds", "player.events"} {
			theStand.CreateTopic(ctx, t, topic, 3)
		}
	})
}

// newDatabase gives the test a database of its own and returns the
// connection string to it.
func newDatabase(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return theStand.NewDatabase(ctx, t)
}

// collectorState is what the service finds at its traces endpoint.
type collectorState int

const (
	collectorUp collectorState = iota
	// collectorDown: nothing listens at the endpoint.
	collectorDown
	// collectorHung: the export is accepted and never answered.
	collectorHung
)

var (
	traceIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
	spanIDPattern  = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

// signalCase is one way the process is told to stop.
type signalCase struct {
	name            string
	signal          syscall.Signal
	collector       collectorState
	shutdownTimeout time.Duration
	// stuckRequest: a client has sent a request without its body and keeps
	// the connection open while the service stops.
	stuckRequest bool

	wantCode int
	// wantWithin is how long after the signal the process may still run;
	// wantNotBefore, how long it has to keep trying to finish its work.
	wantWithin    time.Duration
	wantNotBefore time.Duration
	// wantWarn: the service reports the spans it could not deliver.
	wantWarn bool
	// wantExported: the Collector gets the request's span.
	wantExported bool
}

// The service as a process, the way `go run ./cmd/wallet` and `make load`
// run it. A signal stops it within its deadline, the exit code tells how the
// stop went, and whatever happens to the Collector, all it prints is JSON
// lines on stdout: a line of plain text, or anything on stderr, would be a
// line the log pipeline cannot read.
func TestProcess_stopsOnSignal(t *testing.T) {
	// Slack for a loaded machine. It also covers the second a binary built
	// with the race detector waits before it exits with 0.
	const slack = 3 * time.Second

	tests := []signalCase{
		{
			name:            "SIGTERM",
			signal:          syscall.SIGTERM,
			collector:       collectorUp,
			shutdownTimeout: 10 * time.Second,
			wantCode:        0,
			wantWithin:      5 * time.Second,
			wantExported:    true,
		},
		{
			name:            "SIGINT",
			signal:          syscall.SIGINT,
			collector:       collectorUp,
			shutdownTimeout: 10 * time.Second,
			wantCode:        0,
			wantWithin:      5 * time.Second,
			wantExported:    true,
		},
		{
			// Lost spans are a warning, not a failed stop, and a Collector
			// that is down is not waited for.
			name:            "SIGTERM with the Collector down",
			signal:          syscall.SIGTERM,
			collector:       collectorDown,
			shutdownTimeout: 10 * time.Second,
			wantCode:        0,
			wantWithin:      5 * time.Second,
			wantWarn:        true,
		},
		{
			name:            "SIGTERM with a Collector that never answers",
			signal:          syscall.SIGTERM,
			collector:       collectorHung,
			shutdownTimeout: 300 * time.Millisecond,
			wantCode:        0,
			wantWithin:      300*time.Millisecond + slack,
			wantNotBefore:   300 * time.Millisecond,
			wantWarn:        true,
		},
		{
			// The deadline passed with a request in flight: the connection is
			// cut and the exit code says the stop was not clean. The one
			// deadline is spent on the request, so the spans still queued
			// are reported as lost.
			name:            "SIGTERM with a request still in flight",
			signal:          syscall.SIGTERM,
			collector:       collectorUp,
			shutdownTimeout: 300 * time.Millisecond,
			stuckRequest:    true,
			wantCode:        1,
			wantWithin:      300*time.Millisecond + slack,
			wantNotBefore:   300 * time.Millisecond,
			wantWarn:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			collector := newCollector(t, tt.collector)
			service := startProcess(t, map[string]string{
				"WALLET_HTTP_ADDR":                   "127.0.0.1:0",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": collector.endpoint,
				"WALLET_SHUTDOWN_TIMEOUT":            tt.shutdownTimeout.String(),
				"WALLET_POSTGRES_DSN":                newDatabase(t),
			})
			addr, traceID := checkServing(t, service)
			if tt.stuckRequest {
				conn := holdRequest(t, service, addr)
				defer func() { _ = conn.Close() }()
			}

			code, elapsed := service.stop(t, tt.signal)
			checkStop(t, service, tt, code, elapsed)
			if tt.wantExported {
				// The log line's trace_id leads to the trace.
				if got := collector.traceIDs(); len(got) == 0 || got[0] != traceID {
					t.Errorf("the Collector received traces %v, want the first to be %s of the log line", got, traceID)
				}
			}
		})
	}
}

// checkServing waits for the process to start, checks that it serves
// /healthz and /metrics and logs a request with its trace, and returns its
// address and that request's trace_id.
func checkServing(t *testing.T, service *serviceProcess) (addr, traceID string) {
	t.Helper()
	started := service.waitFor(t, "wallet-service started")
	addr, _ = started["addr"].(string)

	if status := get(t, "http://"+addr+"/healthz"); status != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", status)
	}
	if status := get(t, "http://"+addr+"/metrics"); status != http.StatusOK {
		t.Errorf("GET /metrics = %d, want 200", status)
	}
	request := service.waitFor(t, "http request")
	traceID, _ = request["trace_id"].(string)
	spanID, _ := request["span_id"].(string)
	if !traceIDPattern.MatchString(traceID) || !spanIDPattern.MatchString(spanID) {
		t.Errorf("request line has trace_id %q and span_id %q, want 32 and 16 hex digits", traceID, spanID)
	}
	return addr, traceID
}

// holdRequest sends a request without its body and keeps the connection
// open: the request is in flight once its line is written. The caller
// closes the connection.
func holdRequest(t *testing.T, service *serviceProcess, addr string) net.Conn {
	t.Helper()
	var dialer net.Dialer
	conn, err := dialer.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial the service: %v", err)
	}
	// The server runs the handler and then waits for the body before it
	// answers.
	if _, err := conn.Write([]byte("GET /healthz HTTP/1.1\r\nHost: wallet\r\nContent-Length: 1\r\n\r\n")); err != nil {
		_ = conn.Close()
		t.Fatalf("write the request: %v", err)
	}
	// Its line is written when the handler returns: from then on the
	// request is in flight.
	service.waitFor(t, "http request")
	return conn
}

// checkStop checks how the process stopped: its exit code and timing, that
// it wrote nothing to stderr, one line saying it stops, the warning about
// lost spans, and a last line that reports a failure exactly when the exit
// code does.
func checkStop(t *testing.T, service *serviceProcess, tt signalCase, code int, elapsed time.Duration) {
	t.Helper()
	if code != tt.wantCode {
		t.Errorf("exit code = %d, want %d", code, tt.wantCode)
	}
	if elapsed > tt.wantWithin {
		t.Errorf("the process exited %s after the signal, want within %s", elapsed, tt.wantWithin)
	}
	if elapsed < tt.wantNotBefore {
		t.Errorf("the process exited %s after the signal, want it to use its %s to finish the work", elapsed, tt.wantNotBefore)
	}
	if stderr := service.stderr.String(); stderr != "" {
		t.Errorf("the process wrote to stderr, want every line on stdout:\n%s", stderr)
	}

	messages := map[string]int{}
	warned := false
	for _, line := range service.lines {
		message, _ := line["msg"].(string)
		messages[message]++
		if line["level"] == "WARN" {
			warned = true
		}
	}
	if messages["wallet-service stopping"] != 1 {
		t.Errorf("lines saying the service is stopping: %d, want 1", messages["wallet-service stopping"])
	}
	if tt.wantWarn && !warned {
		t.Errorf("no WARN line about the spans that were not delivered: %v", service.lines)
	}
	last := service.lines[len(service.lines)-1]
	if failed := last["msg"] == "wallet-service failed" && last["level"] == "ERROR"; failed != (tt.wantCode != 0) {
		t.Errorf("last line = %v, want a failure reported: %v", last, tt.wantCode != 0)
	}
}

// A process that cannot start says why in one JSON line and exits with 1.
func TestProcess_failsToStart(t *testing.T) {
	var listenConfig net.ListenConfig
	busy, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = busy.Close() }()

	// Nothing listens here: a database that is down.
	closed, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	databaseDown := "postgres://wallet:" + passwordOfTheTest + "@" + closed.Addr().String() + "/pocketbook?sslmode=disable"
	if err := closed.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	tests := []struct {
		name string
		env  map[string]string
		// wantInError is a part of what the line of the failure says.
		wantInError string
	}{
		{name: "address in use", env: map[string]string{"WALLET_HTTP_ADDR": busy.Addr().String()}},
		{name: "shutdown timeout that is not a duration", env: map[string]string{"WALLET_SHUTDOWN_TIMEOUT": "ten seconds"}},
		{name: "shutdown timeout that is not positive", env: map[string]string{"WALLET_SHUTDOWN_TIMEOUT": "0s"}},
		{name: "traces endpoint that is not a URL", env: map[string]string{"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "localhost:4318"}},
		{
			// The variable is required: the line names it.
			name:        "no connection string",
			env:         map[string]string{"WALLET_POSTGRES_DSN": ""},
			wantInError: `"WALLET_POSTGRES_DSN" should not be empty`,
		},
		{
			name:        "connection string that is not one",
			env:         map[string]string{"WALLET_POSTGRES_DSN": "user=wallet password = " + passwordOfTheTest + " host"},
			wantInError: "WALLET_POSTGRES_DSN: not a connection string of PostgreSQL",
		},
		{
			name:        "database that is down",
			env:         map[string]string{"WALLET_POSTGRES_DSN": databaseDown},
			wantInError: "reach PostgreSQL",
		},
		{
			name:        "reconcile interval that is not positive",
			env:         map[string]string{"WALLET_RECONCILE_INTERVAL": "0s"},
			wantInError: "WALLET_RECONCILE_INTERVAL: must be positive",
		},
		{
			name:        "reconcile timeout that is not positive",
			env:         map[string]string{"WALLET_RECONCILE_TIMEOUT": "-1s"},
			wantInError: "WALLET_RECONCILE_TIMEOUT: must be positive",
		},
		{
			name:        "pool size that is not positive",
			env:         map[string]string{"WALLET_POSTGRES_POOL_MAX_CONNS": "0"},
			wantInError: "WALLET_POSTGRES_POOL_MAX_CONNS: must be positive",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := map[string]string{
				"WALLET_HTTP_ADDR":                   "127.0.0.1:0",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:1/v1/traces",
				"WALLET_POSTGRES_DSN":                newDatabase(t),
			}
			for key, value := range tt.env {
				env[key] = value
			}
			service := startProcess(t, env)

			code := service.wait(t)
			if code != 1 {
				t.Errorf("exit code = %d, want 1", code)
			}
			if stderr := service.stderr.String(); stderr != "" {
				t.Errorf("the process wrote to stderr, want every line on stdout:\n%s", stderr)
			}
			if len(service.lines) != 1 || service.lines[0]["msg"] != "wallet-service failed" || service.lines[0]["level"] != "ERROR" {
				t.Fatalf("lines = %v, want the one line of the failure", service.lines)
			}
			said, _ := service.lines[0]["error"].(string)
			if !strings.Contains(said, tt.wantInError) {
				t.Errorf("the failure says %q, want it to contain %q", said, tt.wantInError)
			}
			if strings.Contains(service.printed.String(), passwordOfTheTest) {
				t.Errorf("the process printed the password of its connection string:\n%s", service.printed.String())
			}
		})
	}
}

// The connection string is the one secret the service holds. A service whose
// database goes away writes an error line at every check of the ledger: none
// of them, and nothing else the process prints, shows the password.
func TestProcess_noPassword(t *testing.T) {
	dsn, err := url.Parse(newDatabase(t))
	if err != nil {
		t.Fatalf("parse the connection string of the stand: %v", err)
	}
	// Made up at random when the stand started: it is in a line only if the
	// service put it there.
	password, _ := dsn.User.Password()
	database := strings.TrimPrefix(dsn.Path, "/")

	service := startProcess(t, map[string]string{
		"WALLET_HTTP_ADDR":                   "127.0.0.1:0",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:1/v1/traces",
		"WALLET_POSTGRES_DSN":                dsn.String(),
		"WALLET_RECONCILE_INTERVAL":          "20ms",
	})
	service.waitFor(t, "wallet-service started")

	// The database is dropped under the service, its connections with it.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := theStand.Admin(ctx, "postgres", "DROP DATABASE "+database+" WITH (FORCE)"); err != nil {
		t.Fatalf("drop the database: %v", err)
	}
	// The connection that was cut, then the database that is not there.
	service.waitFor(t, "ledger check failed")
	service.waitFor(t, "ledger check failed")

	if code, _ := service.stop(t, syscall.SIGTERM); code != 0 {
		t.Errorf("exit code = %d, want 0: the service stops cleanly without its database", code)
	}
	if password == "" || strings.Contains(service.printed.String(), password) {
		t.Errorf("the process printed the password %q of its connection string:\n%s", password, service.printed.String())
	}
	if stderr := service.stderr.String(); stderr != "" {
		t.Errorf("the process wrote to stderr, want every line on stdout:\n%s", stderr)
	}
}

// passwordOfTheTest stands in a connection string where a real password
// would: nothing the process prints may show it.
const passwordOfTheTest = "pa55word-of-the-test"

// serviceProcess is wallet-service running as a process of its own.
type serviceProcess struct {
	cmd    *exec.Cmd
	stderr *bytes.Buffer
	// output carries the lines of stdout as they are printed and is closed
	// when the process has exited.
	output chan string
	// lines are the lines read so far, decoded; printed is the same lines
	// as the process wrote them.
	lines   []map[string]any
	printed strings.Builder
}

// startProcess starts the test binary as wallet-service with env as its
// configuration. What env leaves out and the service needs is filled in: a
// free port for the gRPC API, the stand's broker, and the requests'
// connection string for the background's.
func startProcess(t *testing.T, env map[string]string) *serviceProcess {
	t.Helper()
	createTopics(t)
	env = maps.Clone(env)
	for key, value := range map[string]string{
		"WALLET_GRPC_ADDR":               "127.0.0.1:0",
		"WALLET_KAFKA_BROKERS":           strings.Join(theStand.KafkaBrokers(t), ","),
		"WALLET_WORKER_POSTGRES_DSN":     env["WALLET_POSTGRES_DSN"],
		"WALLET_SETTLEMENT_POSTGRES_DSN": env["WALLET_POSTGRES_DSN"],
	} {
		if _, set := env[key]; !set {
			env[key] = value
		}
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}

	p := &serviceProcess{stderr: &bytes.Buffer{}, output: make(chan string, 1024)}
	p.cmd = exec.CommandContext(context.Background(), self)
	p.cmd.Env = append(os.Environ(), runMainEnv+"=1")
	for key, value := range env {
		p.cmd.Env = append(p.cmd.Env, key+"="+value)
	}
	p.cmd.Stderr = p.stderr
	stdout, err := p.cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("start the service: %v", err)
	}
	t.Cleanup(func() { _ = p.cmd.Process.Kill() })

	go func() {
		defer close(p.output)
		lines := bufio.NewScanner(stdout)
		for lines.Scan() {
			p.output <- lines.Text()
		}
	}()
	return p
}

// next reads one more line of stdout and decodes it. It returns false when
// the process has exited and there are no more lines.
func (p *serviceProcess) next(t *testing.T) (map[string]any, bool) {
	t.Helper()
	select {
	case text, open := <-p.output:
		if !open {
			return nil, false
		}
		p.printed.WriteString(text + "\n")
		var line map[string]any
		if err := json.Unmarshal([]byte(text), &line); err != nil {
			t.Errorf("a line of stdout is not a JSON object: %q", text)
			return map[string]any{}, true
		}
		for _, key := range []string{"time", "level", "msg"} {
			if _, present := line[key]; !present {
				t.Errorf("log line has no %s: %q", key, text)
			}
		}
		p.lines = append(p.lines, line)
		return line, true
	case <-time.After(time.Minute):
		t.Fatal("the service has printed nothing for a minute and still runs")
		return nil, false
	}
}

// waitFor reads stdout up to the next line with the message and returns it.
func (p *serviceProcess) waitFor(t *testing.T, message string) map[string]any {
	t.Helper()
	for {
		line, open := p.next(t)
		if !open {
			t.Fatalf("the service exited before it printed %q; stderr:\n%s", message, p.stderr.String())
		}
		if line["msg"] == message {
			return line
		}
	}
}

// wait reads stdout to its end and returns the exit code of the process.
func (p *serviceProcess) wait(t *testing.T) int {
	t.Helper()
	for {
		if _, open := p.next(t); !open {
			break
		}
	}
	err := p.cmd.Wait()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exitErr):
		return exitErr.ExitCode()
	default:
		t.Fatalf("wait for the service: %v", err)
		return 0
	}
}

// stop sends the signal and returns the exit code of the process and how
// long it took to exit.
func (p *serviceProcess) stop(t *testing.T, sig syscall.Signal) (int, time.Duration) {
	t.Helper()
	start := time.Now()
	if err := p.cmd.Process.Signal(sig); err != nil {
		t.Fatalf("signal the service: %v", err)
	}
	code := p.wait(t)
	return code, time.Since(start)
}

// get sends a GET and returns the status of the response.
func get(t *testing.T, url string) int {
	t.Helper()
	// No keep-alive: an idle connection would count as work in flight.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	return response.StatusCode
}

// testCollector stands in for the OpenTelemetry Collector in one of its
// states.
type testCollector struct {
	endpoint string

	mu  sync.Mutex
	ids []string
}

func newCollector(t *testing.T, state collectorState) *testCollector {
	t.Helper()
	c := &testCollector{}

	if state == collectorDown {
		var listenConfig net.ListenConfig
		listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		c.endpoint = "http://" + listener.Addr().String() + "/v1/traces"
		if err := listener.Close(); err != nil {
			t.Fatalf("close listener: %v", err)
		}
		return c
	}

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if state == collectorHung {
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}

		var export coltracepb.ExportTraceServiceRequest
		if err == nil {
			err = proto.Unmarshal(body, &export)
		}
		if err != nil || r.URL.Path != "/v1/traces" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, resourceSpans := range export.GetResourceSpans() {
			for _, scopeSpans := range resourceSpans.GetScopeSpans() {
				for _, span := range scopeSpans.GetSpans() {
					c.ids = append(c.ids, hex.EncodeToString(span.GetTraceId()))
				}
			}
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	c.endpoint = server.URL + "/v1/traces"
	return c
}

// traceIDs returns the trace identifiers of the spans received so far.
func (c *testCollector) traceIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.ids...)
}

// The defaults of the service must be the values of .env.example: the stand
// is built from that file, and the README starts the service with it as the
// environment. The connection strings are the exception: they have no
// default in the code, so the file only has to set them.
func TestConfig_envExampleDefaults(t *testing.T) {
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatalf("read .env.example: %v", err)
	}
	example := map[string]string{}
	// exampleEnviron is the file as an environment: its KEY=value lines.
	var exampleEnviron []string
	for _, line := range strings.Split(string(data), "\n") {
		if key, value, found := strings.Cut(line, "="); found && !strings.HasPrefix(line, "#") {
			example[key] = value
			exampleEnviron = append(exampleEnviron, line)
		}
	}

	defaults, err := svc.ConfigFromEnv[wallet.Config]([]string{
		"WALLET_POSTGRES_DSN=" + example["WALLET_POSTGRES_DSN"],
		"WALLET_WORKER_POSTGRES_DSN=" + example["WALLET_WORKER_POSTGRES_DSN"],
		"WALLET_SETTLEMENT_POSTGRES_DSN=" + example["WALLET_SETTLEMENT_POSTGRES_DSN"],
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv with the connection strings of .env.example alone: %v", err)
	}
	fromExample, err := svc.ConfigFromEnv[wallet.Config](exampleEnviron)
	if err != nil {
		t.Fatalf("ConfigFromEnv with .env.example: %v", err)
	}

	tests := []struct {
		variable string
	}{
		{variable: "WALLET_HTTP_ADDR"},
		{variable: "WALLET_GRPC_ADDR"},
		{variable: "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"},
		{variable: "WALLET_SHUTDOWN_TIMEOUT"},
		{variable: "WALLET_POSTGRES_DSN"},
		{variable: "WALLET_POSTGRES_POOL_MAX_CONNS"},
		{variable: "WALLET_WORKER_POSTGRES_DSN"},
		{variable: "WALLET_WORKER_POSTGRES_POOL_MAX_CONNS"},
		{variable: "WALLET_SETTLEMENT_POSTGRES_DSN"},
		{variable: "WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS"},
		{variable: "WALLET_RECONCILE_INTERVAL"},
		{variable: "WALLET_RECONCILE_TIMEOUT"},
		{variable: "WALLET_KAFKA_BROKERS"},
		{variable: "WALLET_CURRENCIES"},
		{variable: "WALLET_STAKE_MIN"},
		{variable: "WALLET_STAKE_MAX"},
		{variable: "WALLET_LINE_STALE_AFTER"},
		{variable: "WALLET_IDEMPOTENCY_WAIT"},
		{variable: "WALLET_IDEMPOTENCY_TTL"},
		{variable: "WALLET_GRPC_DEFAULT_TIMEOUT"},
	}
	for _, tt := range tests {
		t.Run(tt.variable, func(t *testing.T) {
			if example[tt.variable] == "" {
				t.Errorf(".env.example does not set %s", tt.variable)
			}
		})
	}
	if !reflect.DeepEqual(defaults, fromExample) {
		t.Errorf("defaults in the code = %+v, .env.example gives %+v", defaults, fromExample)
	}
}
