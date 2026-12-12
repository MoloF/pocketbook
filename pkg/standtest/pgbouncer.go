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

// PgBouncerImage is the image of the stand. A test of this package fails
// when compose.yaml names another one.
const PgBouncerImage = "ghcr.io/cloudnative-pg/pgbouncer:1.26.1-202611251233-trixie"

// The files of the PgBouncer of the stand, from the root of the repository,
// and the paths compose.yaml mounts them at.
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
	// pgbouncerStopSignal is the `stop_signal` of compose.yaml, where the
	// reason for it is written down.
	pgbouncerStopSignal = "SIGINT"
)

// postgresHost is the name PgBouncer reaches PostgreSQL by: `host=` of the
// aliases in pgbouncer.ini. On the stand it is the name of the service in
// compose.yaml; in the tests it is the alias of the PostgreSQL container in
// the network of the package.
const postgresHost = "postgres"

// statsUser is the account of the console of statistics of PgBouncer, which
// start.sh writes into the file of passwords next to the roles of the services.
// The console is the database consoleDatabase of PgBouncer.
const (
	statsUser       = "pgbouncer_stats"
	consoleDatabase = "pgbouncer"
)

// The limits of a database of the tests in PgBouncer. A database of the
// tests is called test_N and has no alias of its own on the stand, so the
// configuration of the tests adds the fallback alias *, which leads every
// other name to the database of that name, with these limits. A test
// database may take as many as the aliases wallet, wallet_load and
// wallet_worker of the stand together (pgbouncer.ini): the tests of a
// package run one at a time. The user of the service still caps them: the
// user settlement lets in 10 server connections and 40 clients.
const (
	// TestDatabaseServerConns is the most server connections PgBouncer
	// opens to a database of the tests.
	TestDatabaseServerConns = 42
	// testDatabaseClients is the most clients PgBouncer lets in to it.
	testDatabaseClients = 104
)

// testAlias is the line of the alias * with the given limits.
func testAlias(serverConns, clients int) string {
	return fmt.Sprintf("* = host=%s port=5432 pool_mode=transaction pool_size=%d max_db_connections=%d max_db_client_connections=%d reserve_pool_size=0 min_pool_size=0",
		postgresHost, serverConns, serverConns, clients)
}

// testConfig returns the configuration of the PgBouncer of the tests: the
// one of the stand, read from its file, with the alias * for the databases
// of the tests.
func testConfig(repoRoot string, serverConns, clients int) (string, error) {
	stand, err := os.ReadFile(filepath.Join(repoRoot, pgbouncerConfig))
	if err != nil {
		return "", err
	}
	return withLine(string(stand), "databases", testAlias(serverConns, clients))
}

// testHBA returns the pg_hba.conf of the PgBouncer of the tests: the one of
// the stand, read from its file, and a line more that lets the role of the
// service in to the databases of the tests, which have no alias of their own
// for the file of the stand to name; and one more for each other service of
// the package.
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

// withLine adds a line at the top of a section of a configuration.
func withLine(config, section, line string) (string, error) {
	header := "\n[" + section + "]\n"
	if !strings.Contains(config, header) {
		return "", fmt.Errorf("the configuration of PgBouncer has no section [%s]", section)
	}
	return strings.Replace(config, header, header+line+"\n", 1), nil
}

// withSetting replaces the value of a setting that the configuration
// already has: an error, not a new line, when it has none, so that a test
// never changes a setting the stand does not set.
func withSetting(config, name, value string) (string, error) {
	line := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(name) + ` = .*$`)
	if len(line.FindAllString(config, -1)) != 1 {
		return "", fmt.Errorf("the configuration of PgBouncer does not set %s on one line", name)
	}
	return line.ReplaceAllLiteralString(config, name+" = "+value), nil
}

// pgbouncerStand is one PgBouncer container of the tests.
type pgbouncerStand struct {
	container *testcontainers.DockerContainer
	address   string // host:port as seen from the test
}

// startStandPgBouncer starts PgBouncer the way compose.yaml does: with
// start.sh, which writes the file of passwords from the environment, and
// the given configuration and pg_hba.conf in place of the files of the
// stand.
func startStandPgBouncer(ctx context.Context, nw *testcontainers.DockerNetwork, repoRoot, config, hba string, passwords map[string]string) (*pgbouncerStand, error) {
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

// startPgBouncerWithUsers starts PgBouncer with a file of passwords the test
// writes itself, for users start.sh does not know.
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

func runPgBouncer(ctx context.Context, nw *testcontainers.DockerNetwork, config, hba string, options ...testcontainers.ContainerCustomizer) (*pgbouncerStand, error) {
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
		// test reaches it: Docker may forward it a moment later. A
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

// PgBouncerStats returns the connection string of the console of
// statistics of the PgBouncer of the package: what PGBOUNCER_STATS_DSN is
// on the stand.
func (s *Stand) PgBouncerStats(t testing.TB) string {
	t.Helper()
	if s.postgres == nil {
		t.Fatal("standtest: the package did not ask for PostgreSQL")
	}
	return connString(s.postgres.pgbouncer.address, statsUser, s.postgres.statsPassword, consoleDatabase)
}

// StandPgBouncer is a PgBouncer of one test with the configuration of the
// stand: its aliases, their users and their limits, as `make up` starts
// them. Its aliases lead to the database of the test.
type StandPgBouncer struct {
	address         string
	service         string
	servicePassword string
	statsPassword   string
}

// DSN returns the connection string to an alias of the stand under the role
// of the service, as a variable of .env.example names it: wallet for
// WALLET_POSTGRES_DSN, wallet_worker for WALLET_WORKER_POSTGRES_DSN,
// wallet_settlement for WALLET_SETTLEMENT_POSTGRES_DSN; settlement for
// SETTLEMENT_POSTGRES_DSN in a package of settlement-service.
func (b StandPgBouncer) DSN(alias string) string {
	return connString(b.address, b.service, b.servicePassword, alias)
}

// Stats returns the connection string of its console of statistics.
func (b StandPgBouncer) Stats() string {
	return connString(b.address, statsUser, b.statsPassword, consoleDatabase)
}

// NewStandPgBouncer starts a PgBouncer for the test with pgbouncer.ini and
// pg_hba.conf of the stand, whose aliases lead to database, a database of
// the test, instead of the database of the stand. A test that has to see a
// limit of an alias at work, such as the four server connections the
// background of wallet-service has, goes through it; the PgBouncer of the
// package lends every database of the tests all the connections of the
// role. It is removed when the test ends.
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
