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
	_ "github.com/jackc/pgx/v5/stdlib" // the database/sql driver goose connects through
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
)

// PostgresImage is the image of the stand. A test of this package fails
// when compose.yaml names another one.
const PostgresImage = "postgres:19.0"

// postgresCommand is the command the server of the stand is started with:
// the `command:` of the service `postgres` in compose.yaml, where the reason
// for it is written down. A test of this package fails when the two differ.
var postgresCommand = []string{"postgres", "-c", "fsync=off", "-c", "max_connections=100", "-c", "superuser_reserved_connections=3"}

// initScript is the script of the stand that creates the roles and the
// schemas of the services, from the root of the repository.
const initScript = "deploy/compose/postgres/init.sh"

// standRoles are the roles init.sh creates, one for every service that
// keeps tables, each named after its service. The script takes the password
// of every one of them from the variable named after it,
// WALLET_POSTGRES_PASSWORD for wallet, and stops without it, so the
// containers of every test package get them all, whichever service the
// package tests. A test of this package fails when init.sh creates another
// list.
var standRoles = []string{"player", "settlement", "wallet"}

// rolePasswordVariable is the variable init.sh and start.sh take the password
// of a role from.
func rolePasswordVariable(role string) string {
	return strings.ToUpper(role) + "_POSTGRES_PASSWORD"
}

// Names inside the container. The account of the stand and the database
// are named as in .env.example.
//
// The account of the stand does here what it does on the stand, it runs
// init.sh, and one thing the stand has no need of: it copies and drops the
// databases of the tests. Everything else runs under the role of the
// service: the migrations directly, as `make migrate` applies them, and the
// code under test through PgBouncer, as the service connects.
const (
	adminUser        = "pocketbook"
	templateDatabase = "pocketbook"
	// maintenanceDatabase is where CREATE DATABASE is run from: a database
	// cannot be copied while a session is connected to it.
	maintenanceDatabase = "postgres"
)

const (
	// startTimeout covers pulling the image on a machine that has none,
	// starting the container and applying the migrations.
	startTimeout = 5 * time.Minute
	// cleanupTimeout is the time a test has to drop its database, whatever
	// became of the context of the test itself.
	cleanupTimeout = 2 * time.Minute
)

// Postgres says whose database the tests get and what is in it.
type Postgres struct {
	// Service is the service the database belongs to: the role init.sh
	// creates for it, which owns the schema of the same name. The tests
	// connect under this role, as the service does.
	Service string
	// Histories are the migrations `make migrate` applies for the service,
	// in its order.
	Histories []History
	// Others are more services whose tables the databases of the tests
	// get, each with the histories of `make migrate` applied under its own
	// role, as on the stand, where every service has its schema in the one
	// database. Only the tests in e2e/, which run two services that keep
	// tables, need them; DSNAs connects to a database of a test as one of
	// them.
	Others map[string][]History
}

// History is one history of goose migrations: what `make migrate` gives
// goose in -dir and -table.
type History struct {
	// Dir is the directory of the migrations, from the root of the
	// repository.
	Dir string
	// Table is the table goose records the history in, with its schema.
	Table string
}

// ServiceHistories returns the histories `make migrate` applies for a
// service, in the order of its recipe: those of the shared packages the
// service uses, as the recipe lists them, then the one of the service
// itself.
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

// PackageHistory returns the history of the shared package pkg in the
// schema of a service: the migrations lie in the package, and every package
// has a version table of its own next to the one of the service.
func PackageHistory(service, pkg string) History {
	return History{
		Dir:   "pkg/" + pkg + "/migrations",
		Table: service + ".goose_db_version_" + pkg,
	}
}

// postgresStand is the PostgreSQL of one test package and the PgBouncer in
// front of it, in a network of their own.
type postgresStand struct {
	network   *testcontainers.DockerNetwork
	container *postgres.PostgresContainer
	address   string // host:port of PostgreSQL as seen from the test
	pgbouncer *pgbouncerStand
	service   string
	repoRoot  string

	// The passwords exist for these containers only: they are made up when
	// they start and are gone with them. rolePasswords has one for every
	// role of standRoles; servicePassword is the one of the service. A
	// password is a secret and not an identifier, so it is random text from
	// crypto/rand: the 48 first bits of a UUID v7 are the clock.
	adminPassword   string
	rolePasswords   map[string]string
	servicePassword string
	// others are the services of Postgres.Others, by name.
	others        []string
	statsPassword string

	databases atomic.Int64 // databases handed out so far, for their names
}

// startPostgres starts PostgreSQL and brings the template database to the
// state of the stand after `make up`: the role and its schema from init.sh,
// then the migrations. Then it starts PgBouncer in front of it, with the
// configuration of the stand and the alias of the databases of the tests,
// which pg_hba.conf of the tests opens to the role of the service.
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
	// Whatever has started is removed when a later step fails.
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
		// Said here and not left to the default of the module, which
		// happens to be the same today.
		testcontainers.WithCmd(postgresCommand...),
		postgres.WithUsername(adminUser),
		postgres.WithPassword(s.adminPassword),
		postgres.WithDatabase(templateDatabase),
		// The image runs the script the way it does on the stand: once,
		// while it creates the database.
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

// roleEnvironment is the password of every role, under the variable
// init.sh and start.sh read it from.
func (s *postgresStand) roleEnvironment() map[string]string {
	environment := make(map[string]string, len(standRoles))
	for _, role := range standRoles {
		environment[rolePasswordVariable(role)] = s.rolePasswords[role]
	}
	return environment
}

// pgbouncerPasswords is the environment start.sh takes the passwords from:
// the variables compose.yaml gives the PgBouncer of the stand.
func (s *postgresStand) pgbouncerPasswords() map[string]string {
	environment := s.roleEnvironment()
	environment["PGBOUNCER_STATS_PASSWORD"] = s.statsPassword
	return environment
}

// terminate removes what was started, the latest first. A container that
// started and then failed a later step is removed too: Run returns it
// together with the error.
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

// prepareTemplate finds the address of the server and applies the
// histories of a service with the goose library, as `make migrate` does
// with the goose binary of the same version: under the role of the service,
// each history in its own table, missing versions allowed.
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

// dsn builds a connection string for the server of the stand.
func (s *postgresStand) dsn(user, password, database string) string {
	return connString(s.address, user, password, database)
}

// connString builds a connection string for a server at address: PostgreSQL
// or PgBouncer, where the database is the name of an alias.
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

// Admin runs one statement under the account of the stand in the given
// database: what a test needs done past the rights of the service.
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
// template, and returns the connection string to it under the role of the
// service, through PgBouncer in transaction mode: what WALLET_POSTGRES_DSN
// is on the stand. PgBouncer opens up to TestDatabaseServerConns server
// connections to the database. The database is dropped when the test ends,
// with the sessions still connected to it: a test may have cut its
// connections off, or dropped the database itself, to see what the service
// does then.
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
		// Not the context of the test: a test that ran out of its time
		// still drops its database.
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if err := s.Admin(ctx, maintenanceDatabase, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop the database of the test: %v", err)
		}
	})
	return connString(s.postgres.pgbouncer.address, s.postgres.service, s.postgres.servicePassword, name)
}

// DSNAs returns the connection string to the database of a test that dsn,
// an answer of NewDatabase, names, under the role of another service of
// Postgres.Others: through the same PgBouncer, which lets that role in to the
// databases of the tests too.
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
