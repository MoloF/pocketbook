package standtest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// PgBouncerImage is the stand's PgBouncer image; a test fails when
// compose.yaml names another.
const PgBouncerImage = "ghcr.io/cloudnative-pg/pgbouncer:1.26.1-202611251233-trixie"

// The stand's PgBouncer files and the paths compose.yaml mounts them at.
const (
	pgbouncerConfig        = "deploy/compose/pgbouncer/pgbouncer.ini"
	pgbouncerHBA           = "deploy/compose/pgbouncer/pg_hba.conf"
	pgbouncerStart         = "deploy/compose/pgbouncer/start.sh"
	pgbouncerConfigPath    = "/etc/pgbouncer/pgbouncer.ini"
	pgbouncerHBAPath       = "/etc/pgbouncer/pg_hba.conf"
	pgbouncerStartPath     = "/etc/pgbouncer/start.sh"
	pgbouncerAuthFilePath  = "/var/run/pgbouncer/userlist.txt"
	pgbouncerPort          = "6432/tcp"
	pgbouncerStartDeadline = 30 * time.Second
	// pgbouncerStopSignal is compose.yaml's `stop_signal`; the reason is
	// written there.
	pgbouncerStopSignal = "SIGINT"
)

// postgresHost is the aliases' `host=` in pgbouncer.ini: on the stand the
// compose service, in the tests the PostgreSQL container's network alias.
const postgresHost = "postgres"

// statsUser is the account of PgBouncer's stats console, consoleDatabase;
// start.sh writes it into the password file next to the services' roles.
const (
	statsUser       = "pgbouncer_stats"
	consoleDatabase = "pgbouncer"
)

// PgBouncer's limits for a test database. A test database, test_N, has no
// alias on the stand, so the tests' configuration adds the fallback alias *,
// which leads any other name to the database of that name. A test database
// may take as much as the stand's wallet, wallet_load and wallet_worker
// aliases together (pgbouncer.ini), since a package's tests run one at a
// time. The service's user still caps them: settlement lets in 10 server
// connections and 40 clients.
const (
	// TestDatabaseServerConns caps the server connections PgBouncer opens
	// to a test database.
	TestDatabaseServerConns = 42
	testDatabaseClients     = 104
)

// testAlias is the alias * line with the given limits.
func testAlias(serverConns, clients int) string {
	return fmt.Sprintf("* = host=%s port=5432 pool_mode=transaction "+
		"pool_size=%d max_db_connections=%d max_db_client_connections=%d reserve_pool_size=0 min_pool_size=0",
		postgresHost, serverConns, serverConns, clients)
}

// testConfig returns the tests' PgBouncer configuration: the stand's file
// with the alias * for the test databases.
func testConfig(repoRoot string, serverConns, clients int) (string, error) {
	stand, err := os.ReadFile(filepath.Join(repoRoot, pgbouncerConfig))
	if err != nil {
		return "", err
	}
	return withLine(string(stand), "databases", testAlias(serverConns, clients))
}

// testHBA returns the tests' pg_hba.conf: the stand's file plus a line per
// service that lets its role into the test databases, which have no alias
// for the stand's file to name.
func testHBA(repoRoot, service string, others ...string) (string, error) {
	stand, err := os.ReadFile(filepath.Join(repoRoot, pgbouncerHBA))
	if err != nil {
		return "", err
	}
	hba := string(stand) + testHBALine(service)
	for _, other := range others {
		hba += testHBALine(other)
	}
	return hba, nil
}

func testHBALine(service string) string {
	return "host all " + service + " all scram-sha-256\n"
}

// withLine adds a line at the top of a configuration section.
func withLine(config, section, line string) (string, error) {
	header := "\n[" + section + "]\n"
	if !strings.Contains(config, header) {
		return "", fmt.Errorf("the configuration of PgBouncer has no section [%s]", section)
	}
	return strings.Replace(config, header, header+line+"\n", 1), nil
}

// withSetting replaces a setting's value. A setting the configuration lacks
// is an error, not a new line: a test never changes what the stand does not
// set.
func withSetting(config, name, value string) (string, error) {
	line := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(name) + ` = .*$`)
	if len(line.FindAllString(config, -1)) != 1 {
		return "", fmt.Errorf("the configuration of PgBouncer does not set %s on one line", name)
	}
	return line.ReplaceAllLiteralString(config, name+" = "+value), nil
}

type pgbouncerStand struct {
	container *testcontainers.DockerContainer
	address   string // host:port as the test reaches it
}

// startStandPgBouncer starts PgBouncer as compose.yaml does, with start.sh
// writing the password file from passwords, but with the given configuration
// and pg_hba.conf in place of the stand's.
func startStandPgBouncer(
	ctx context.Context, nw *testcontainers.DockerNetwork, repoRoot, config, hba string, passwords map[string]string,
) (*pgbouncerStand, error) {
	return runPgBouncer(ctx, nw, config, hba,
		testcontainers.WithEntrypoint("sh", pgbouncerStartPath),
		testcontainers.WithEnv(passwords),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath:      filepath.Join(repoRoot, pgbouncerStart),
			ContainerFilePath: pgbouncerStartPath,
			FileMode:          0o644,
		}),
	)
}

// startPgBouncerWithUsers starts PgBouncer with the test's own password
// file, for users start.sh does not know.
func startPgBouncerWithUsers(ctx context.Context, nw *testcontainers.DockerNetwork, config, hba, authFile string) (*pgbouncerStand, error) {
	return runPgBouncer(ctx, nw, config, hba,
		testcontainers.WithCmd(pgbouncerConfigPath),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader:            strings.NewReader(authFile),
			ContainerFilePath: pgbouncerAuthFilePath,
			FileMode:          0o644,
		}),
	)
}

func runPgBouncer(
	ctx context.Context, nw *testcontainers.DockerNetwork, config, hba string, options ...testcontainers.ContainerCustomizer,
) (*pgbouncerStand, error) {
	options = append(options,
		network.WithNetwork(nil, nw),
		testcontainers.WithExposedPorts(pgbouncerPort),
		testcontainers.WithConfigModifier(func(c *container.Config) {
			c.StopSignal = pgbouncerStopSignal
		}),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{
				Reader:            strings.NewReader(config),
				ContainerFilePath: pgbouncerConfigPath,
				FileMode:          0o644,
			},
			testcontainers.ContainerFile{
				Reader:            strings.NewReader(hba),
				ContainerFilePath: pgbouncerHBAPath,
				FileMode:          0o644,
			},
		),
		// The line PgBouncer writes once it listens, and the port as the
		// test reaches it, which Docker may forward a moment later. A
		// configuration PgBouncer cannot read stops it before the line, and
		// the wait runs out.
		testcontainers.WithWaitStrategyAndDeadline(pgbouncerStartDeadline,
			wait.ForLog("process up: PgBouncer"), wait.ForListeningPort(pgbouncerPort)),
	)
	s := &pgbouncerStand{}
	var err error
	s.container, err = testcontainers.Run(ctx, PgBouncerImage, options...)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("start PgBouncer: %w", err), testcontainers.TerminateContainer(s.container))
	}
	host, err := s.container.Host(ctx)
	if err == nil {
		var port string
		port, err = mappedPort(ctx, s.container, pgbouncerPort)
		s.address = net.JoinHostPort(host, port)
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("address of PgBouncer: %w", err), s.terminate())
	}
	return s, nil
}

func mappedPort(ctx context.Context, container *testcontainers.DockerContainer, port string) (string, error) {
	mapped, err := container.MappedPort(ctx, port)
	if err != nil {
		return "", err
	}
	return mapped.Port(), nil
}

func (s *pgbouncerStand) terminate() error {
	if err := testcontainers.TerminateContainer(s.container); err != nil {
		return fmt.Errorf("remove the PgBouncer container: %w", err)
	}
	return nil
}

// PgBouncerStats returns the connection string to the package PgBouncer's
// stats console, as PGBOUNCER_STATS_DSN is on the stand.
func (s *Stand) PgBouncerStats(t testing.TB) string {
	t.Helper()
	if s.postgres == nil {
		t.Fatal("standtest: the package did not ask for PostgreSQL")
	}
	return connString(s.postgres.pgbouncer.address, statsUser, s.postgres.statsPassword, consoleDatabase)
}

// StandPgBouncer is one test's PgBouncer with the stand's configuration:
// its aliases, users and limits, as `make up` starts them. The aliases lead
// to the test's database.
type StandPgBouncer struct {
	address         string
	service         string
	servicePassword string
	statsPassword   string
}

// DSN returns the connection string to a stand alias under the service's
// role, as .env.example names it: wallet for WALLET_POSTGRES_DSN,
// wallet_worker for WALLET_WORKER_POSTGRES_DSN, wallet_settlement for
// WALLET_SETTLEMENT_POSTGRES_DSN; settlement for SETTLEMENT_POSTGRES_DSN in
// a settlement-service package.
func (b StandPgBouncer) DSN(alias string) string {
	return connString(b.address, b.service, b.servicePassword, alias)
}

// Stats returns the connection string to its stats console.
func (b StandPgBouncer) Stats() string {
	return connString(b.address, statsUser, b.statsPassword, consoleDatabase)
}

// NewStandPgBouncer starts a PgBouncer for the test with the stand's
// pgbouncer.ini and pg_hba.conf, whose aliases lead to the test's database
// instead of the stand's. A test that has to see an alias's limit at work,
// such as wallet-service's four background server connections, goes through
// it: the package's PgBouncer lends each test database all the role's
// connections. It is removed when the test ends.
func (s *Stand) NewStandPgBouncer(ctx context.Context, t testing.TB, database string) StandPgBouncer {
	t.Helper()
	if s.postgres == nil {
		t.Fatal("standtest: the package did not ask for PostgreSQL")
	}
	stand, err := os.ReadFile(filepath.Join(s.postgres.repoRoot, pgbouncerConfig))
	if err != nil {
		t.Fatal(err)
	}
	hba, err := os.ReadFile(filepath.Join(s.postgres.repoRoot, pgbouncerHBA))
	if err != nil {
		t.Fatal(err)
	}
	const standDatabase = " dbname=" + templateDatabase + " "
	if !strings.Contains(string(stand), standDatabase) {
		t.Fatalf("%s: no alias leads to the database%s", pgbouncerConfig, standDatabase)
	}
	config := strings.ReplaceAll(string(stand), standDatabase, " dbname="+database+" ")

	bouncer, err := startStandPgBouncer(ctx, s.postgres.network, s.postgres.repoRoot, config, string(hba), s.postgres.pgbouncerPasswords())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := bouncer.terminate(); err != nil {
			t.Error(err)
		}
	})
	return StandPgBouncer{
		address:         bouncer.address,
		service:         s.postgres.service,
		servicePassword: s.postgres.servicePassword,
		statsPassword:   s.postgres.statsPassword,
	}
}
