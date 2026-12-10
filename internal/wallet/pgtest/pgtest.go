// Package pgtest gives the tests of wallet-service a real PostgreSQL: one
// container for a test package, built the way `make up` and `make migrate`
// build the stand, and a database of its own for every test.
//
// Only tests import it: the ledger, the service and the load harness all
// need the same database, and none of them may run against a stand-in.
package pgtest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // the database/sql driver goose connects through
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"go.uber.org/goleak"
)

// Image is the image of the stand. A test of this package fails when
// compose.yaml names another one.
const Image = "postgres:19.0"

// Files of the repository the stand is built from, from its root.
const (
	initScript    = "deploy/compose/postgres/init.sh"
	migrationsDir = "internal/wallet/migrations"
)

// Names inside the container. The account of the stand and the database
// are named as in .env.example; the role of the service is the one init.sh
// creates.
//
// The account of the stand does here what it does on the stand, it runs
// init.sh, and one thing the stand has no need of: it copies and drops the
// databases of the tests. Everything else, the migrations included, runs
// under the role of the service.
const (
	adminUser        = "pocketbook"
	templateDatabase = "pocketbook"
	serviceRole      = "wallet"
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

// Stand is the PostgreSQL of one test package.
type Stand struct {
	container *postgres.PostgresContainer
	address   string // host:port as seen from the test

	// The passwords exist for this container only: they are made up when
	// it starts and are gone with it.
	adminPassword   string
	servicePassword string

	databases atomic.Int64 // databases handed out so far, for their names
}

// Run is the TestMain of a package whose tests need the database. It starts
// the stand, hands it to the package through use, runs the tests, removes
// the container and then fails the package if a test left a goroutine
// running. It returns the exit code of the test binary.
//
// repoRoot is the path from the directory of the test package to the root of
// the repository: `go test` runs a test in the directory of its package.
// ignore names the goroutines the leak check does not count.
//
// Without Docker the tests fail, they are not skipped: a criterion that was
// not checked must not look checked.
func Run(m *testing.M, repoRoot string, use func(*Stand), ignore ...goleak.Option) int {
	stand, err := start(repoRoot)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgtest: the tests of this package need Docker: they run against PostgreSQL in a container.")
		fmt.Fprintf(os.Stderr, "pgtest: the container could not be prepared: %v\n", err)
		return 1
	}
	use(stand)

	code := m.Run()

	// The container goes first: the connections testcontainers keeps to
	// Docker belong to it and close with it.
	if err := testcontainers.TerminateContainer(stand.container); err != nil {
		fmt.Fprintf(os.Stderr, "pgtest: remove the PostgreSQL container: %v\n", err)
		code = 1
	}
	// A pool that a test did not close, or a goroutine it left waiting for
	// a connection, is still here now.
	if code == 0 {
		if err := goleak.Find(ignore...); err != nil {
			fmt.Fprintf(os.Stderr, "pgtest: %v\n", err)
			code = 1
		}
	}
	return code
}

// start starts PostgreSQL and brings the template database to the state of
// the stand after `make up`: the role and its schema from init.sh, then the
// migrations.
func start(repoRoot string) (stand *Stand, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	// testcontainers panics when it finds no Docker at all. The package
	// must fail with a message then, like on any other error here.
	defer func() {
		if r := recover(); r != nil {
			stand, err = nil, fmt.Errorf("testcontainers: %v", r)
		}
	}()

	s := &Stand{
		adminPassword:   uuid.NewString(),
		servicePassword: uuid.NewString(),
	}
	s.container, err = postgres.Run(ctx, Image,
		postgres.WithUsername(adminUser),
		postgres.WithPassword(s.adminPassword),
		postgres.WithDatabase(templateDatabase),
		// The image runs the script the way it does on the stand: once,
		// while it creates the database.
		postgres.WithInitScripts(filepath.Join(repoRoot, initScript)),
		testcontainers.WithEnv(map[string]string{"WALLET_POSTGRES_PASSWORD": s.servicePassword}),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		// A container that started and then failed a later step is
		// removed here; Run returns it together with the error.
		return nil, errors.Join(err, testcontainers.TerminateContainer(s.container))
	}

	if err := s.prepareTemplate(ctx, filepath.Join(repoRoot, migrationsDir)); err != nil {
		return nil, errors.Join(err, testcontainers.TerminateContainer(s.container))
	}
	return s, nil
}

// prepareTemplate finds the address of the server and applies the
// migrations with the goose library, as `make migrate` does with the goose
// binary of the same version: under the role of the service, with the
// history in wallet.goose_db_version, missing versions allowed.
func (s *Stand) prepareTemplate(ctx context.Context, migrations string) error {
	host, err := s.container.Host(ctx)
	if err != nil {
		return fmt.Errorf("host of the container: %w", err)
	}
	port, err := s.container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		return fmt.Errorf("port of the container: %w", err)
	}
	s.address = net.JoinHostPort(host, port.Port())

	db, err := sql.Open("pgx", s.dsn(serviceRole, s.servicePassword, templateDatabase))
	if err != nil {
		return fmt.Errorf("open the template database: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS(migrations),
		goose.WithTableName(serviceRole+".goose_db_version"),
		goose.WithAllowOutofOrder(true),
	)
	if err != nil {
		return errors.Join(fmt.Errorf("goose: %w", err), db.Close())
	}
	if _, err := provider.Up(ctx); err != nil {
		return errors.Join(fmt.Errorf("apply the migrations: %w", err), db.Close())
	}
	// The template can be copied only while nobody is connected to it.
	if err := db.Close(); err != nil {
		return fmt.Errorf("close the template database: %w", err)
	}
	return nil
}

// dsn builds a connection string for the server of the stand.
func (s *Stand) dsn(user, password, database string) string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, password),
		Host:     s.address,
		Path:     "/" + database,
		RawQuery: "sslmode=disable",
	}
	return u.String()
}

// Admin runs one statement under the account of the stand in the given
// database: what a test needs done past the rights of the service.
func (s *Stand) Admin(ctx context.Context, database, statement string) error {
	conn, err := pgx.Connect(ctx, s.dsn(adminUser, s.adminPassword, database))
	if err != nil {
		return err
	}
	_, err = conn.Exec(ctx, statement)
	return errors.Join(err, conn.Close(ctx))
}

// NewDatabase gives the test a database of its own, a copy of the migrated
// template, and returns the connection string to it under the role of the
// service: what WALLET_POSTGRES_DSN is on the stand. The database is dropped
// when the test ends, with the sessions still connected to it: a test may
// have cut its connections off, or dropped the database itself, to see what
// the service does then.
func (s *Stand) NewDatabase(ctx context.Context, t testing.TB) string {
	t.Helper()

	name := fmt.Sprintf("test_%d", s.databases.Add(1))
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
	return s.dsn(serviceRole, s.servicePassword, name)
}
