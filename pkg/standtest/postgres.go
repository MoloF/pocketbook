package standtest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // goose connects through database/sql
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
)

// PostgresImage is the stand's PostgreSQL image; a test fails when
// compose.yaml names another.
const PostgresImage = "postgres:19.0"

// postgresCommand is the `command:` of the stand's postgres service in
// compose.yaml, which gives the reasons; a test fails when the two differ.
var postgresCommand = []string{"postgres", "-c", "fsync=off", "-c", "max_connections=100", "-c", "superuser_reserved_connections=3"}

// initScript creates the services' roles and schemas on the stand. Paths of
// the stand's files are relative to the repository root.
const initScript = "deploy/compose/postgres/init.sh"

// standRoles are the roles init.sh creates, one per service that keeps
// tables and named after it. The script stops without each role's password
// variable, such as WALLET_POSTGRES_PASSWORD, so every test package's
// containers get them all, whatever service it tests. A test fails when
// init.sh creates another list.
var standRoles = []string{"player", "settlement", "wallet"}

// rolePasswordVariable names the variable init.sh and start.sh read a
// role's password from.
func rolePasswordVariable(role string) string {
	return strings.ToUpper(role) + "_POSTGRES_PASSWORD"
}

// The stand's admin account and database, named as in .env.example. Here, as
// on the stand, the admin account runs init.sh; it also copies and drops the
// tests' databases. Everything else runs under the service's role: the
// migrations directly, as `make migrate` applies them, and the code under
// test through PgBouncer, as the service connects.
const (
	adminUser        = "pocketbook"
	templateDatabase = "pocketbook"
	// maintenanceDatabase runs CREATE DATABASE: a database cannot be copied
	// while a session is connected to it.
	maintenanceDatabase = "postgres"
)

const (
	// startTimeout covers pulling the image on a machine that lacks it,
	// starting the container and applying the migrations.
	startTimeout = 5 * time.Minute
	// cleanupTimeout lets a test drop its database whatever became of the
	// test's own context.
	cleanupTimeout = 2 * time.Minute
)

// Postgres says whose database the tests get and what is in it.
type Postgres struct {
	// Service owns the database: init.sh creates its role, which owns the
	// schema of the same name. The tests connect under this role, as the
	// service does.
	Service string
	// Histories are the migrations `make migrate` applies for the service,
	// in its order.
	Histories []History
	// Others are more services whose tables the tests' databases get, each
	// migrated under its own role, as on the stand, where every service has
	// its schema in one database. Only e2e/ needs them, to run two services
	// that keep tables; DSNAs connects to a test's database as one of them.
	Others map[string][]History
}

// History is one goose history: what `make migrate` passes as -dir and
// -table.
type History struct {
	// Dir holds the migrations, relative to the repository root.
	Dir string
	// Table records the history, schema-qualified.
	Table string
}

// ServiceHistories returns the histories `make migrate` applies for a
// service, in its recipe's order: the shared packages' ones as the recipe
// lists them, then the service's own.
func ServiceHistories(service string, packages ...string) []History {
	histories := make([]History, 0, len(packages)+1)
	for _, pkg := range packages {
		histories = append(histories, PackageHistory(service, pkg))
	}
	return append(histories, History{
		Dir:   "internal/" + service + "/migrations",
		Table: service + ".goose_db_version",
	})
}

// PackageHistory returns shared package pkg's history in a service's schema:
// the migrations lie in the package, and each package keeps its own version
// table next to the service's.
func PackageHistory(service, pkg string) History {
	return History{
		Dir:   "pkg/" + pkg + "/migrations",
		Table: service + ".goose_db_version_" + pkg,
	}
}

// postgresStand is one test package's PostgreSQL and the PgBouncer in front
// of it, in a network of their own.
type postgresStand struct {
	network   *testcontainers.DockerNetwork
	container *postgres.PostgresContainer
	address   string // host:port as the test reaches it
	pgbouncer *pgbouncerStand
	service   string
	repoRoot  string

	// The passwords are made up when the containers start and are gone with
	// them: one per role of standRoles, the service's among them. They are
	// secrets, not identifiers, so crypto/rand text rather than a UUID v7,
	// whose first 48 bits are the clock.
	adminPassword   string
	rolePasswords   map[string]string
	servicePassword string
	others          []string // Postgres.Others' names
	statsPassword   string

	databases atomic.Int64 // counts the databases handed out, to name them
}

// startPostgres starts PostgreSQL and brings the template database to the
// stand's state after `make up`: init.sh's roles and schemas, then the
// migrations. Then it starts PgBouncer in front of it with the stand's
// configuration and an alias for the tests' databases, which the tests'
// pg_hba.conf opens to the service's role.
func startPostgres(repoRoot string, cfg Postgres) (s *postgresStand, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	for _, service := range append([]string{cfg.Service}, slices.Sorted(maps.Keys(cfg.Others))...) {
		if !slices.Contains(standRoles, service) {
			return nil, fmt.Errorf("%s creates no role %q: its roles are %v", initScript, service, standRoles)
		}
	}
	s = &postgresStand{
		service:       cfg.Service,
		repoRoot:      repoRoot,
		adminPassword: rand.Text(),
		rolePasswords: map[string]string{},
		statsPassword: rand.Text(),
	}
	for _, role := range standRoles {
		s.rolePasswords[role] = rand.Text()
	}
	s.servicePassword = s.rolePasswords[cfg.Service]
	// A later step's failure removes whatever has started.
	defer func() {
		if err != nil {
			err = errors.Join(err, s.terminate())
			s = nil
		}
	}()

	if s.network, err = network.New(ctx); err != nil {
		return s, fmt.Errorf("create the network of the containers: %w", err)
	}
	s.container, err = postgres.Run(ctx, PostgresImage,
		// Explicit, not the module's default, which merely matches today.
		testcontainers.WithCmd(postgresCommand...),
		postgres.WithUsername(adminUser),
		postgres.WithPassword(s.adminPassword),
		postgres.WithDatabase(templateDatabase),
		// The image runs the script as on the stand: once, while it
		// creates the database.
		postgres.WithInitScripts(filepath.Join(repoRoot, initScript)),
		testcontainers.WithEnv(s.roleEnvironment()),
		network.WithNetwork([]string{postgresHost}, s.network),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return s, err
	}

	if err := s.prepareTemplate(ctx, repoRoot, cfg.Service, cfg.Histories); err != nil {
		return s, err
	}
	for _, other := range slices.Sorted(maps.Keys(cfg.Others)) {
		if err := s.prepareTemplate(ctx, repoRoot, other, cfg.Others[other]); err != nil {
			return s, err
		}
		s.others = append(s.others, other)
	}

	config, err := testConfig(repoRoot, TestDatabaseServerConns, testDatabaseClients)
	if err != nil {
		return s, err
	}
	hba, err := testHBA(repoRoot, s.service, s.others...)
	if err != nil {
		return s, err
	}
	s.pgbouncer, err = startStandPgBouncer(ctx, s.network, repoRoot, config, hba, s.pgbouncerPasswords())
	return s, err
}

// roleEnvironment holds each role's password under the variable init.sh and
// start.sh read it from.
func (s *postgresStand) roleEnvironment() map[string]string {
	environment := make(map[string]string, len(standRoles))
	for _, role := range standRoles {
		environment[rolePasswordVariable(role)] = s.rolePasswords[role]
	}
	return environment
}

// pgbouncerPasswords is start.sh's environment: the variables compose.yaml
// gives the stand's PgBouncer.
func (s *postgresStand) pgbouncerPasswords() map[string]string {
	environment := s.roleEnvironment()
	environment["PGBOUNCER_STATS_PASSWORD"] = s.statsPassword
	return environment
}

// terminate removes what was started, latest first. A container that
// started and then failed a later step is removed too: Run returns it along
// with the error.
func (s *postgresStand) terminate() error {
	var err error
	if s.pgbouncer != nil {
		err = errors.Join(err, s.pgbouncer.terminate())
	}
	if terminateErr := testcontainers.TerminateContainer(s.container); terminateErr != nil {
		err = errors.Join(err, fmt.Errorf("remove the PostgreSQL container: %w", terminateErr))
	}
	if s.network != nil {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if removeErr := s.network.Remove(ctx); removeErr != nil {
			err = errors.Join(err, fmt.Errorf("remove the network of the containers: %w", removeErr))
		}
	}
	return err
}

// prepareTemplate finds the server's address and applies a service's
// histories with the goose library, as `make migrate` does with the same
// version's binary: under the service's role, each history in its own
// table, missing versions allowed.
func (s *postgresStand) prepareTemplate(ctx context.Context, repoRoot, service string, histories []History) error {
	host, err := s.container.Host(ctx)
	if err != nil {
		return fmt.Errorf("host of the container: %w", err)
	}
	port, err := s.container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		return fmt.Errorf("port of the container: %w", err)
	}
	s.address = net.JoinHostPort(host, port.Port())

	db, err := sql.Open("pgx", s.dsn(service, s.rolePasswords[service], templateDatabase))
	if err != nil {
		return fmt.Errorf("open the template database: %w", err)
	}
	for _, history := range histories {
		if err := applyHistory(ctx, db, repoRoot, history); err != nil {
			return errors.Join(err, db.Close())
		}
	}
	// The template can be copied only while nobody is connected to it.
	if err := db.Close(); err != nil {
		return fmt.Errorf("close the template database: %w", err)
	}
	return nil
}

func applyHistory(ctx context.Context, db *sql.DB, repoRoot string, history History) error {
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS(filepath.Join(repoRoot, history.Dir)),
		goose.WithTableName(history.Table),
		goose.WithAllowOutofOrder(true),
	)
	if err != nil {
		return fmt.Errorf("goose, %s: %w", history.Dir, err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply the migrations of %s: %w", history.Dir, err)
	}
	return nil
}

func (s *postgresStand) dsn(user, password, database string) string {
	return connString(s.address, user, password, database)
}

// connString builds a connection string to PostgreSQL or PgBouncer at
// address; on PgBouncer the database is an alias.
func connString(address, user, password, database string) string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, password),
		Host:     address,
		Path:     "/" + database,
		RawQuery: "sslmode=disable",
	}
	return u.String()
}

// Admin runs one statement in database under the stand's admin account, for
// what a test needs beyond the service's rights.
func (s *Stand) Admin(ctx context.Context, database, statement string) error {
	if s.postgres == nil {
		return errors.New("standtest: the package did not ask for PostgreSQL")
	}
	conn, err := pgx.Connect(ctx, s.postgres.dsn(adminUser, s.postgres.adminPassword, database))
	if err != nil {
		return err
	}
	_, err = conn.Exec(ctx, statement)
	return errors.Join(err, conn.Close(ctx))
}

// NewDatabase gives the test a database of its own, a copy of the migrated
// template, and returns its connection string under the service's role
// through PgBouncer in transaction mode, as WALLET_POSTGRES_DSN is on the
// stand. PgBouncer opens up to TestDatabaseServerConns server connections
// to it. The database is dropped when the test ends, sessions and all: a
// test may have cut its connections off, or dropped the database itself, to
// see what the service does then.
func (s *Stand) NewDatabase(ctx context.Context, t testing.TB) string {
	t.Helper()
	if s.postgres == nil {
		t.Fatal("standtest: the package did not ask for PostgreSQL")
	}

	name := fmt.Sprintf("test_%d", s.postgres.databases.Add(1))
	err := s.Admin(ctx, maintenanceDatabase, fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s", name, templateDatabase))
	if err != nil {
		t.Fatalf("create the database of the test: %v", err)
	}
	t.Cleanup(func() {
		// Not the test's context: a test that ran out of time still drops
		// its database.
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if err := s.Admin(ctx, maintenanceDatabase, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop the database of the test: %v", err)
		}
	})
	return connString(s.postgres.pgbouncer.address, s.postgres.service, s.postgres.servicePassword, name)
}

// DSNAs returns a connection string to the test database dsn names, as
// NewDatabase returned it, under the role of service, one of
// Postgres.Others. It goes through the same PgBouncer, which lets that role
// into the tests' databases too.
func (s *Stand) DSNAs(t testing.TB, dsn, service string) string {
	t.Helper()
	if s.postgres == nil || !slices.Contains(s.postgres.others, service) {
		t.Fatalf("standtest: %s is no other service of the package", service)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("standtest: %v", err)
	}
	return connString(u.Host, service, s.postgres.rolePasswords[service], strings.TrimPrefix(u.Path, "/"))
}
