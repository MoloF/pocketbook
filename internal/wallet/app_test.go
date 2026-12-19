package wallet

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"go.uber.org/goleak"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// repoRoot is the repository's root from this package's directory.
const repoRoot = "../.."

// theStand is the package's PostgreSQL and Kafka: the service does not start
// without its database, and reads and writes its topics. TestMain sets it
// before the first test.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: a service
// that has returned from Run must have stopped everything it started, its
// connection pools, Kafka clients and background loops among it.
func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "idem", "inbox", "outbox"),
		},
		Kafka:  true,
		Ignore: []goleak.Option{closedConnOnItsWayOut},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// After net/http closes a connection whose request it could not read to the
// end, the connection's goroutine sleeps for half a second before it exits,
// to let the client read the response. It is already cut off, so the leak
// checks do not count it.
var closedConnOnItsWayOut = goleak.IgnoreAnyFunction("net/http.(*conn).closeWriteAndWait")

// The service answers 200 on /healthz and a Prometheus response on /metrics.
func TestServe_healthzAndMetrics(t *testing.T) {
	collector := newFakeCollector(t)
	service := startService(t, Config{
		TracesEndpoint:  collector.endpoint(),
		ShutdownTimeout: 10 * time.Second,
	})

	requests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
	}{
		{name: "health check", method: http.MethodGet, path: "/healthz", wantStatus: http.StatusOK},
		{name: "metrics", method: http.MethodGet, path: "/metrics", wantStatus: http.StatusOK},
		{name: "unknown path", method: http.MethodGet, path: "/unknown", wantStatus: http.StatusNotFound},
		{name: "method the route does not take", method: http.MethodPost, path: "/healthz", wantStatus: http.StatusMethodNotAllowed},
	}
	for _, tt := range requests {
		t.Run(tt.name, func(t *testing.T) {
			status, _ := service.do(t, tt.method, tt.path)
			if status != tt.wantStatus {
				t.Errorf("%s %s = %d, want %d", tt.method, tt.path, status, tt.wantStatus)
			}
		})
	}

	t.Run("metrics are in the Prometheus text format", func(t *testing.T) {
		status, body := service.do(t, http.MethodGet, "/metrics")
		if status != http.StatusOK {
			t.Fatalf("GET /metrics = %d, want 200", status)
		}
		families := parseMetrics(t, body)

		if families["go_goroutines"] == nil {
			t.Error("go_goroutines is missing")
		}

		// One GET /healthz was served above. The scrapes and the requests no
		// route took are not counted.
		counter := families["http_requests_total"]
		if counter == nil {
			t.Fatal("http_requests_total is missing")
		}
		if len(counter.GetMetric()) != 1 {
			t.Fatalf("http_requests_total has %d series, want 1: %v", len(counter.GetMetric()), counter.GetMetric())
		}
		series := counter.GetMetric()[0]
		labels := map[string]string{}
		for _, label := range series.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if labels["route"] != "GET /healthz" || labels["status"] != "200" || len(labels) != 2 {
			t.Errorf("http_requests_total labels = %v, want route=GET /healthz, status=200", labels)
		}
		if got := series.GetCounter().GetValue(); got != 1 {
			t.Errorf("http_requests_total = %v, want 1", got)
		}
	})

	if _, err := service.stop(t); err != nil {
		t.Errorf("service stopped with %v, want nil", err)
	}

	t.Run("the trace is exported before the service returns", func(t *testing.T) {
		spans := collector.spanNames(t)
		if len(spans) != 1 || spans[0] != "GET /healthz" {
			t.Errorf("collector received spans %v, want exactly one GET /healthz", spans)
		}
	})
}

// A Collector that is down must not be noticed by clients, nor slow the stop.
func TestServe_collectorDown(t *testing.T) {
	const shutdownTimeout = 10 * time.Second
	service := startService(t, Config{
		TracesEndpoint:  "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout: shutdownTimeout,
	})

	for _, path := range []string{"/healthz", "/metrics"} {
		if status, _ := service.do(t, http.MethodGet, path); status != http.StatusOK {
			t.Errorf("GET %s with the Collector down = %d, want 200", path, status)
		}
	}

	elapsed, err := service.stop(t)
	if err != nil {
		t.Errorf("service stopped with %v, want nil", err)
	}
	if elapsed > shutdownTimeout/2 {
		t.Errorf("stop took %v with the Collector down, want it not to wait for the %v deadline", elapsed, shutdownTimeout)
	}
}

func TestServe_shutdownDeadline(t *testing.T) {
	const (
		shutdownTimeout = 300 * time.Millisecond
		// Slack for a loaded machine; the timeouts a broken shutdown would
		// wait for instead (5 s for a request, 10 s for an export) are well
		// beyond it.
		slack = 3 * time.Second
	)

	tests := []struct {
		name string
		// stuckRequest: a client has sent a request without its body and
		// keeps the connection open.
		stuckRequest bool
		// hungCollector: the Collector accepts an export and never answers.
		hungCollector bool
		wantErr       error
	}{
		{
			name:         "request still in flight",
			stuckRequest: true,
			wantErr:      context.DeadlineExceeded,
		},
		{
			name:          "collector does not answer",
			hungCollector: true,
			// Lost spans are reported in the log, not as a failed stop.
			wantErr: nil,
		},
		{
			name:          "both at once share the one deadline",
			stuckRequest:  true,
			hungCollector: true,
			wantErr:       context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracesEndpoint := "http://" + closedAddr(t) + "/v1/traces"
			if tt.hungCollector {
				tracesEndpoint = newHungCollector(t)
			}
			// Whatever runs from here on belongs to the service or to its
			// peers' side of a connection, and must be gone when it returns.
			startedBefore := goleak.IgnoreCurrent()
			service := startService(t, Config{
				TracesEndpoint:  tracesEndpoint,
				ShutdownTimeout: shutdownTimeout,
			})

			// One traced request, so that there is a span to export.
			if status, _ := service.do(t, http.MethodGet, "/healthz"); status != http.StatusOK {
				t.Fatalf("GET /healthz = %d, want 200", status)
			}
			if tt.stuckRequest {
				openStuckRequest(t, service)
			}

			elapsed, err := service.stop(t)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("service stopped with %v, want %v", err, tt.wantErr)
			}
			if elapsed < shutdownTimeout {
				t.Errorf("service returned after %v, want it to use its %v to finish the work", elapsed, shutdownTimeout)
			}
			if elapsed > shutdownTimeout+slack {
				t.Errorf("service returned after %v, want it to hold the %v deadline", elapsed, shutdownTimeout)
			}

			// Nothing may outlive the service: neither the goroutine serving
			// the stuck request nor the export nobody answers. The hung
			// Collector is still hung here, so an export left in flight would
			// show up as a goroutine.
			goleak.VerifyNone(t, startedBefore, closedConnOnItsWayOut)
		})
	}
}

// A client that stops in the middle of its request must not hold its
// connection, and the goroutine behind it, for longer than readTimeout.
func TestServe_slowClientDropped(t *testing.T) {
	// readTimeout is the ReadTimeout pkg/svc gives the server of /healthz
	// and /metrics.
	const readTimeout, slack = 5 * time.Second, 3 * time.Second

	tests := []struct {
		name string
		sent string
	}{
		{name: "headers never finished", sent: "GET /healthz HTTP/1.1\r\nHost: wallet\r\n"},
		{name: "body never sent", sent: requestWithoutItsBody},
	}

	service := startService(t, Config{
		TracesEndpoint:  "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout: 10 * time.Second,
	})

	// Every client stalls before the first one is waited for, so the test
	// takes one readTimeout and not one per row.
	conns := make([]net.Conn, len(tests))
	for i, tt := range tests {
		conns[i] = service.dial(t)
		if _, err := conns[i].Write([]byte(tt.sent)); err != nil {
			t.Fatalf("%s: write: %v", tt.name, err)
		}
	}
	stalledAt := time.Now()

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := conns[i].SetReadDeadline(stalledAt.Add(readTimeout + slack)); err != nil {
				t.Fatal(err)
			}
			// Reading ends when the server closes the connection; only the
			// deadline above ends it with a timeout.
			_, err := io.Copy(io.Discard, conns[i])
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				t.Errorf("the connection is still open %v after the client stalled, want it closed after %v", time.Since(stalledAt), readTimeout)
			}
		})
	}
}

func TestRun(t *testing.T) {
	collectorDown := "http://" + closedAddr(t) + "/v1/traces"

	var listenConfig net.ListenConfig
	busy, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = busy.Close() })

	serving := closedAddr(t)
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name: "serves until the context is cancelled",
			cfg:  Config{HTTPAddr: serving, TracesEndpoint: collectorDown, ShutdownTimeout: 10 * time.Second},
		},
		{
			name:    "address in use",
			cfg:     Config{HTTPAddr: busy.Addr().String(), TracesEndpoint: collectorDown, ShutdownTimeout: 10 * time.Second},
			wantErr: true,
		},
		{
			name:    "address that cannot be listened on",
			cfg:     Config{HTTPAddr: "not-an-address", TracesEndpoint: collectorDown, ShutdownTimeout: 10 * time.Second},
			wantErr: true,
		},
		{
			name:    "traces endpoint that is not a URL",
			cfg:     Config{HTTPAddr: "127.0.0.1:0", TracesEndpoint: "localhost:4318", ShutdownTimeout: 10 * time.Second},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The start reaches PostgreSQL and Kafka of the stand, which on a
			// loaded runner, with other packages in their containers beside
			// this one, takes seconds: the context of the run is cancelled
			// once the service answers on its address, and only the ceiling
			// ends a start that never comes. The cases that fail do so before
			// they wait for anything.
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			watched := make(chan struct{})
			go func() {
				defer close(watched)
				if !tt.wantErr {
					cancelOnceServing(ctx, cancel, "http://"+tt.cfg.HTTPAddr+"/healthz")
				}
			}()

			err := Run(ctx, withDatabase(t, tt.cfg))
			cancel()
			<-watched
			if (err != nil) != tt.wantErr {
				t.Errorf("Run = %v, want an error: %v", err, tt.wantErr)
			}
			if !tt.wantErr && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Error("the service did not answer on its address within 30 s")
			}
		})
	}
}

// cancelOnceServing calls cancel once a GET of url gets any answer, or when
// ctx ends.
func cancelOnceServing(ctx context.Context, cancel context.CancelFunc, url string) {
	defer cancel()
	// No connection is kept: the package checks that a test leaves no
	// goroutine behind.
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for ctx.Err() == nil {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		if response, err := client.Do(request); err == nil {
			_ = response.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A service that cannot start must not keep the port it was given.
func TestServe_telemetryFails(t *testing.T) {
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	cfg := withDatabase(t, Config{TracesEndpoint: "localhost:4318", ShutdownTimeout: time.Second})
	err = serve(context.Background(), cfg, listener, listen(t))
	if err == nil {
		t.Fatal("serve succeeded with an unusable traces endpoint, want an error")
	}
	if closeErr := listener.Close(); !errors.Is(closeErr, net.ErrClosed) {
		t.Errorf("listener.Close() = %v, want it closed by serve already", closeErr)
	}
}

// A server that stops accepting connections must end the service with an
// error instead of leaving a process that looks alive and serves nothing.
func TestServe_serverFails(t *testing.T) {
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	cfg := withDatabase(t, Config{
		TracesEndpoint:  "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout: 10 * time.Second,
	})

	// The context is never cancelled: serve has to return on its own.
	returned := make(chan error, 1)
	go func() { returned <- serve(context.Background(), cfg, listener, listen(t)) }()

	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	select {
	case err := <-returned:
		if err == nil {
			t.Error("serve returned nil after its listener failed, want an error")
		}
	case <-time.After(time.Minute):
		t.Fatal("serve has not returned a minute after its listener failed")
	}
}

// A broken rule is reported under its environment variable's name: the name
// the value was set by.
func TestValidate(t *testing.T) {
	valid := withDefaults(Config{ShutdownTimeout: 10 * time.Second, ReconcileInterval: time.Minute, ReconcileTimeout: 30 * time.Second, PostgresPoolMaxConns: 10})
	const walletSASLError = "WALLET_KAFKA_SASL_USERNAME, WALLET_KAFKA_SASL_PASSWORD: " +
		"kafka sasl: the username and the password go together, and one of them is empty"

	tests := []struct {
		name string
		// change makes the one field of a valid configuration the row is
		// about.
		change func(cfg *Config)
		// wantErr is the text of the error; empty when the configuration is
		// valid.
		wantErr string
	}{
		{name: "valid", change: func(*Config) {}},
		{name: "zero shutdown timeout", change: func(cfg *Config) { cfg.ShutdownTimeout = 0 }, wantErr: "WALLET_SHUTDOWN_TIMEOUT: must be positive"},
		{name: "negative shutdown timeout", change: func(cfg *Config) { cfg.ShutdownTimeout = -time.Second }, wantErr: "WALLET_SHUTDOWN_TIMEOUT: must be positive"},
		{name: "zero reconcile interval", change: func(cfg *Config) { cfg.ReconcileInterval = 0 }, wantErr: "WALLET_RECONCILE_INTERVAL: must be positive"},
		{name: "negative reconcile interval", change: func(cfg *Config) { cfg.ReconcileInterval = -time.Minute }, wantErr: "WALLET_RECONCILE_INTERVAL: must be positive"},
		{name: "zero reconcile timeout", change: func(cfg *Config) { cfg.ReconcileTimeout = 0 }, wantErr: "WALLET_RECONCILE_TIMEOUT: must be positive"},
		{name: "negative reconcile timeout", change: func(cfg *Config) { cfg.ReconcileTimeout = -time.Second }, wantErr: "WALLET_RECONCILE_TIMEOUT: must be positive"},
		// A check may take longer than the interval: the next one waits.
		{name: "reconcile timeout above the interval", change: func(cfg *Config) { cfg.ReconcileInterval, cfg.ReconcileTimeout = time.Second, time.Minute }},
		{name: "zero pool size", change: func(cfg *Config) { cfg.PostgresPoolMaxConns = 0 }, wantErr: "WALLET_POSTGRES_POOL_MAX_CONNS: must be positive"},
		{name: "negative pool size", change: func(cfg *Config) { cfg.PostgresPoolMaxConns = -1 }, wantErr: "WALLET_POSTGRES_POOL_MAX_CONNS: must be positive"},
		{name: "pool of one connection", change: func(cfg *Config) { cfg.PostgresPoolMaxConns = 1 }},
		{name: "zero pool size of the background", change: func(cfg *Config) { cfg.WorkerPostgresPoolMaxConns = 0 }, wantErr: "WALLET_WORKER_POSTGRES_POOL_MAX_CONNS: must be positive"},
		{name: "zero pool size of the settlements", change: func(cfg *Config) { cfg.SettlementPostgresPoolMaxConns = 0 }, wantErr: "WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS: must be at least 2"},
		{name: "a pool of the settlements with no connection to keep free", change: func(cfg *Config) { cfg.SettlementPostgresPoolMaxConns = 1 }, wantErr: "WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS: must be at least 2"},
		{name: "a pool of the settlements of two", change: func(cfg *Config) { cfg.SettlementPostgresPoolMaxConns = 2 }},
		{name: "no Kafka", change: func(cfg *Config) { cfg.KafkaBrokers = nil }, wantErr: "WALLET_KAFKA_BROKERS: at least one address is needed"},
		{name: "a Kafka user without a password", change: func(cfg *Config) { cfg.KafkaSASLUsername = "wallet" }, wantErr: walletSASLError},
		{name: "a Kafka password without a user", change: func(cfg *Config) { cfg.KafkaSASLPassword = "secret" }, wantErr: walletSASLError},
		{name: "a Kafka account", change: func(cfg *Config) { cfg.KafkaSASLUsername, cfg.KafkaSASLPassword = "wallet", "secret" }},
		{name: "zero line staleness", change: func(cfg *Config) { cfg.LineStaleAfter = 0 }, wantErr: "WALLET_LINE_STALE_AFTER: must be positive"},
		{name: "no currency", change: func(cfg *Config) { cfg.Currencies = nil }, wantErr: "WALLET_CURRENCIES, WALLET_STAKE_MIN, WALLET_STAKE_MAX, WALLET_IDEMPOTENCY_TTL or WALLET_IDEMPOTENCY_WAIT: currencies: at least one is needed"},
		{name: "a stake bound that is no number", change: func(cfg *Config) { cfg.StakeMax = "a lot" }, wantErr: `WALLET_STAKE_MAX: money: "a lot" is not a decimal number`},
		{name: "a zero stake bound", change: func(cfg *Config) { cfg.StakeMin = "0" }, wantErr: "WALLET_CURRENCIES, WALLET_STAKE_MIN, WALLET_STAKE_MAX, WALLET_IDEMPOTENCY_TTL or WALLET_IDEMPOTENCY_WAIT: stake min: must be positive"},
		{name: "no time to keep a key", change: func(cfg *Config) { cfg.IdempotencyTTL = 0 }, wantErr: "WALLET_CURRENCIES, WALLET_STAKE_MIN, WALLET_STAKE_MAX, WALLET_IDEMPOTENCY_TTL or WALLET_IDEMPOTENCY_WAIT: idempotency key TTL: must be positive"},
		{name: "no default deadline of a call", change: func(cfg *Config) { cfg.GRPCDefaultTimeout = 0 }, wantErr: "WALLET_GRPC_DEFAULT_TIMEOUT: must be positive"},
		{name: "no limit of concurrent calls", change: func(cfg *Config) { cfg.GRPCMaxConcurrentStreams = 0 }, wantErr: "WALLET_GRPC_MAX_CONCURRENT_STREAMS: must be positive"},
		{name: "one call at a time", change: func(cfg *Config) { cfg.GRPCMaxConcurrentStreams = 1 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.change(&cfg)

			got := ""
			if err := cfg.Validate(); err != nil {
				got = err.Error()
			}
			if got != tt.wantErr {
				t.Errorf("Validate error = %q, want %q", got, tt.wantErr)
			}
		})
	}
}

// runningService is a wallet-service started by a test on free ports.
type runningService struct {
	addr     string
	grpcAddr string
	client   *http.Client

	cancel  context.CancelFunc
	served  chan error
	stopped bool
}

// withDatabase fills in what every service test needs and few are about: a
// database of its own, unless the test names one, the same database for the
// background, the package's broker, the stand's topics, and the defaults of
// everything else.
func withDatabase(t *testing.T, cfg Config) Config {
	t.Helper()
	if cfg.PostgresDSN == "" {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cfg.PostgresDSN = theStand.NewDatabase(ctx, t)
	}
	if cfg.WorkerPostgresDSN == "" {
		cfg.WorkerPostgresDSN = cfg.PostgresDSN
	}
	if cfg.SettlementPostgresDSN == "" {
		cfg.SettlementPostgresDSN = cfg.PostgresDSN
	}
	if cfg.KafkaBrokers == nil {
		cfg.KafkaBrokers = theStand.KafkaBrokers(t)
	}
	if cfg.topics == (topics{}) {
		cfg.topics = sharedTopics(t)
	}
	return withDefaults(cfg)
}

// withDefaults gives every field the test leaves unset the default of the
// service, the free ports and the connection strings aside.
func withDefaults(cfg Config) Config {
	if cfg.GRPCAddr == "" {
		cfg.GRPCAddr = "127.0.0.1:0"
	}
	if cfg.PostgresPoolMaxConns == 0 {
		cfg.PostgresPoolMaxConns = 10
	}
	if cfg.WorkerPostgresPoolMaxConns == 0 {
		cfg.WorkerPostgresPoolMaxConns = 4
	}
	if cfg.SettlementPostgresPoolMaxConns == 0 {
		cfg.SettlementPostgresPoolMaxConns = 4
	}
	if cfg.ReconcileInterval == 0 {
		cfg.ReconcileInterval = time.Minute
	}
	if cfg.ReconcileTimeout == 0 {
		cfg.ReconcileTimeout = 30 * time.Second
	}
	if cfg.KafkaBrokers == nil {
		cfg.KafkaBrokers = []string{"localhost:9092"}
	}
	if cfg.Currencies == nil {
		cfg.Currencies = []string{"USD", "EUR", "USDT"}
	}
	if cfg.StakeMin == "" {
		cfg.StakeMin = "1"
	}
	if cfg.StakeMax == "" {
		cfg.StakeMax = "1000"
	}
	if cfg.LineStaleAfter == 0 {
		cfg.LineStaleAfter = 5 * time.Second
	}
	if cfg.IdempotencyWait == 0 {
		cfg.IdempotencyWait = 100 * time.Millisecond
	}
	if cfg.IdempotencyTTL == 0 {
		cfg.IdempotencyTTL = 24 * time.Hour
	}
	if cfg.GRPCDefaultTimeout == 0 {
		cfg.GRPCDefaultTimeout = 5 * time.Second
	}
	if cfg.GRPCMaxConcurrentStreams == 0 {
		cfg.GRPCMaxConcurrentStreams = 64
	}
	return cfg
}

// The topics of the tests that read and write nothing in Kafka of their
// own: made once for the package and shared. A test that publishes to a
// topic the service reads, or reads what it writes, makes topics of its own
// with newTopics.
var (
	sharedTopicsOnce sync.Once
	theSharedTopics  topics
)

func sharedTopics(t *testing.T) topics {
	t.Helper()
	sharedTopicsOnce.Do(func() { theSharedTopics = newTopics(t) })
	return theSharedTopics
}

// newTopics makes the topics of a service for one test, with their
// dead-letter topics, and a consumer group of its own.
func newTopics(t *testing.T) topics {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const partitions = 3
	made := topics{
		bets:        theStand.NewTopic(ctx, t, partitions),
		wallet:      theStand.NewTopic(ctx, t, partitions),
		line:        theStand.NewTopic(ctx, t, partitions),
		players:     theStand.NewTopic(ctx, t, partitions),
		settlements: theStand.NewTopic(ctx, t, partitions),
	}
	made.playersGroup = "wallet-player-" + made.players
	made.settlementsGroup = "wallet-settlement-" + made.settlements
	theStand.CreateTopic(ctx, t, made.line+kafkax.DLQSuffix, partitions)
	theStand.CreateTopic(ctx, t, made.players+kafkax.DLQSuffix, partitions)
	theStand.CreateTopic(ctx, t, made.settlements+kafkax.DLQSuffix, partitions)
	return made
}

// listen returns a listener on a free port of the loopback.
func listen(t *testing.T) net.Listener {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return listener
}

// startService starts the service with cfg, completed by withDatabase, and
// stops it when the test ends: before the database of the test is dropped.
func startService(t *testing.T, cfg Config) *runningService {
	t.Helper()
	cfg = withDatabase(t, cfg)
	listener, grpcListener := listen(t), listen(t)

	ctx, cancel := context.WithCancel(context.Background())
	service := &runningService{
		addr:     listener.Addr().String(),
		grpcAddr: grpcListener.Addr().String(),
		// No keep-alive: an idle connection would hold goroutines on both
		// sides after the test.
		client: &http.Client{
			Transport: &http.Transport{DisableKeepAlives: true},
			Timeout:   10 * time.Second,
		},
		cancel: cancel,
		served: make(chan error, 1),
	}
	go func() { service.served <- serve(ctx, cfg, listener, grpcListener) }()

	t.Cleanup(func() {
		if !service.stopped {
			_, _ = service.stop(t)
		}
	})
	return service
}

// do sends a request to the service and returns the status and the body.
func (s *runningService) do(t *testing.T, method, path string) (int, []byte) {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), method, "http://"+s.addr+path, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	response, err := s.client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("%s %s: read body: %v", method, path, err)
	}
	return response.StatusCode, body
}

// dial opens a raw connection to the service, closed when the test ends.
func (s *runningService) dial(t *testing.T) net.Conn {
	t.Helper()
	var dialer net.Dialer
	conn, err := dialer.DialContext(context.Background(), "tcp", s.addr)
	if err != nil {
		t.Fatalf("dial the service: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// healthzServed returns how many GET /healthz requests the service has
// answered with 200, as its /metrics reports it.
func (s *runningService) healthzServed(t *testing.T) float64 {
	t.Helper()
	status, body := s.do(t, http.MethodGet, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", status)
	}
	for _, series := range parseMetrics(t, body)["http_requests_total"].GetMetric() {
		labels := map[string]string{}
		for _, label := range series.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if labels["route"] == "GET /healthz" && labels["status"] == "200" {
			return series.GetCounter().GetValue()
		}
	}
	return 0
}

// watchdogStalls returns watchdog_stalls_total of the loop, as /metrics of
// the service reports it, and false when the loop has no series there.
func (s *runningService) watchdogStalls(t *testing.T, loop string) (float64, bool) {
	t.Helper()
	status, body := s.do(t, http.MethodGet, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", status)
	}
	for _, series := range parseMetrics(t, body)["watchdog_stalls_total"].GetMetric() {
		for _, label := range series.GetLabel() {
			if label.GetName() == "loop" && label.GetValue() == loop {
				return series.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}

// gauge returns the value of a gauge without labels on /metrics of the
// service, and false when there is no such gauge.
func (s *runningService) gauge(t *testing.T, name string) (float64, bool) {
	t.Helper()
	status, body := s.do(t, http.MethodGet, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", status)
	}
	family := parseMetrics(t, body)[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge() == nil {
		return 0, false
	}
	return family.GetMetric()[0].GetGauge().GetValue(), true
}

// labeledGauge returns the value of the gauge's series on the service's
// /metrics whose label has the value, and false when there is none.
func (s *runningService) labeledGauge(t *testing.T, name, label, value string) (float64, bool) {
	t.Helper()
	status, body := s.do(t, http.MethodGet, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", status)
	}
	for _, series := range parseMetrics(t, body)[name].GetMetric() {
		for _, pair := range series.GetLabel() {
			if pair.GetName() == label && pair.GetValue() == value && series.GetGauge() != nil {
				return series.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// labeledCounter returns the value of the counter's series on the service's
// /metrics whose label has the value, and false when there is none.
func (s *runningService) labeledCounter(t *testing.T, name, label, value string) (float64, bool) {
	t.Helper()
	status, body := s.do(t, http.MethodGet, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", status)
	}
	for _, series := range parseMetrics(t, body)[name].GetMetric() {
		for _, pair := range series.GetLabel() {
			if pair.GetName() == label && pair.GetValue() == value && series.GetCounter() != nil {
				return series.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}

// waitForGauge reads the gauge until its value is what the test waits for,
// and returns that value.
func (s *runningService) waitForGauge(t *testing.T, name string, reached func(value float64) bool) float64 {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		value, found := s.gauge(t, name)
		if found && reached(value) {
			return value
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s = %v (served: %v) after 30 s, want the value the test waits for", name, value, found)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// parseMetrics fails the test unless body is in the Prometheus text format.
func parseMetrics(t *testing.T, body []byte) map[string]*dto.MetricFamily {
	t.Helper()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("/metrics is not in the Prometheus text format: %v", err)
	}
	return families
}

// stop cancels the context of the service, as a signal does, and returns how
// long the service took to return and what it returned.
func (s *runningService) stop(t *testing.T) (time.Duration, error) {
	t.Helper()
	s.stopped = true
	start := time.Now()
	s.cancel()
	select {
	case err := <-s.served:
		return time.Since(start), err
	case <-time.After(time.Minute):
		t.Fatal("the service has not returned a minute after its context was cancelled")
		return 0, nil
	}
}

// fakeCollector stands in for the OpenTelemetry Collector: it records the
// names of the spans posted to it.
type fakeCollector struct {
	server *httptest.Server

	mu       sync.Mutex
	names    []string
	traceIDs []string // of the span of the same index in names, in hex
	problems []string
}

func newFakeCollector(t *testing.T) *fakeCollector {
	t.Helper()
	c := &fakeCollector{}
	c.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)

		c.mu.Lock()
		defer c.mu.Unlock()

		var request coltracepb.ExportTraceServiceRequest
		if err == nil {
			err = proto.Unmarshal(body, &request)
		}
		if err != nil || r.URL.Path != "/v1/traces" {
			c.problems = append(c.problems, "unusable export request to "+r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, resourceSpans := range request.GetResourceSpans() {
			for _, scopeSpans := range resourceSpans.GetScopeSpans() {
				for _, span := range scopeSpans.GetSpans() {
					c.names = append(c.names, span.GetName())
					c.traceIDs = append(c.traceIDs, hex.EncodeToString(span.GetTraceId()))
				}
			}
		}
	}))
	t.Cleanup(c.server.Close)
	return c
}

func (c *fakeCollector) endpoint() string {
	return c.server.URL + "/v1/traces"
}

// spanNames returns the names of the spans received so far.
func (c *fakeCollector) spanNames(t *testing.T) []string {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, problem := range c.problems {
		t.Errorf("collector: %s", problem)
	}
	return append([]string(nil), c.names...)
}

// traceIDsOf returns the trace ids of the spans of the name received so far.
func (c *fakeCollector) traceIDsOf(name string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var found []string
	for i, received := range c.names {
		if received == name {
			found = append(found, c.traceIDs[i])
		}
	}
	return found
}

// newHungCollector starts a Collector that accepts an export and never
// answers it, and returns its endpoint.
func newHungCollector(t *testing.T) string {
	t.Helper()
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// The server notices a dropped connection only after the request
		// body has been read.
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	return server.URL + "/v1/traces"
}

// A request that announces a body and never sends it. The server runs the
// handler and then waits for the body before it answers.
const requestWithoutItsBody = "GET /healthz HTTP/1.1\r\nHost: wallet\r\nContent-Length: 1\r\n\r\n"

// openStuckRequest leaves a request in flight until the test ends: the server
// waits for its body for readTimeout, far longer than the shutdown deadline
// of the test.
//
// It returns once the service has counted the request, which it does when
// the handler returns. Cancelling the service any earlier could race with
// the server accepting the connection, and there would be nothing in flight.
func openStuckRequest(t *testing.T, service *runningService) {
	t.Helper()
	before := service.healthzServed(t)

	conn := service.dial(t)
	if _, err := conn.Write([]byte(requestWithoutItsBody)); err != nil {
		t.Fatalf("write the request: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for service.healthzServed(t) == before {
		if time.Now().After(deadline) {
			t.Fatal("the service has not taken the request in 10 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// closedAddr returns a local address nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}
