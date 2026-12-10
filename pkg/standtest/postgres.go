package standtest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // the database/sql driver goose connects through
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// PostgresImage is the image of the stand. A test of this package fails
// when compose.yaml names another one.
const PostgresImage = "postgres:19.0"

// postgresCommand is the command the server of the stand is started with:
// the `command:` of the service `postgres` in compose.yaml, where the reason
// for it is written down. A test of this package fails when the two differ.
var postgresCommand = []string{"postgres", "-c", "fsync=off"}

// initScript is the script of the stand that creates the roles and the
// schemas of the services, from the root of the repository.
const initScript = "deploy/compose/postgres/init.sh"

// Names inside the container. The account of the stand and the database
// are named as in .env.example.
//
// The account of the stand does here what it does on the stand, it runs
// init.sh, and one thing the stand has no need of: it copies and drops the
// databases of the tests. Everything else, the migrations included, runs
// under the role of the service.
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

// postgresStand is the PostgreSQL of one test package.
type postgresStand struct {
	container *postgres.PostgresContainer
	address   string // host:port as seen from the test
	service   string

	// The passwords exist for this container only: they are made up when
	// it starts and are gone with it.
	adminPassword   string
	servicePassword string

	databases atomic.Int64 // databases handed out so far, for their names
}

// startPostgres starts PostgreSQL and brings the template database to the
// state of the stand after `make up`: the role and its schema from init.sh,
// then the migrations.
func startPostgres(repoRoot string, cfg Postgres) (*postgresStand, error) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	s := &postgresStand{
		service:         cfg.Service,
		adminPassword:   uuid.NewString(),
		servicePassword: uuid.NewString(),
	}
	var err error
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
		// init.sh takes the password of a role from the variable named
		// after its service, WALLET_POSTGRES_PASSWORD for wallet.
		testcontainers.WithEnv(map[string]string{
			strings.ToUpper(cfg.Service) + "_POSTGRES_PASSWORD": s.servicePassword,
		}),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		// A container that started and then failed a later step is
		// removed here; Run returns it together with the error.
		return nil, errors.Join(err, testcontainers.TerminateContainer(s.container))
	}

	if err := s.prepareTemplate(ctx, repoRoot, cfg.Histories); err != nil {
		return nil, errors.Join(err, testcontainers.TerminateContainer(s.container))
	}
	return s, nil
}

func (s *postgresStand) terminate() error {
	if err := testcontainers.TerminateContainer(s.container); err != nil {
		return fmt.Errorf("remove the PostgreSQL container: %w", err)
	}
	return nil
}

// prepareTemplate finds the address of the server and applies the
// histories with the goose library, as `make migrate` does with the goose
// binary of the same version: under the role of the service, each history
// in its own table, missing versions allowed.
func (s *postgresStand) prepareTemplate(ctx context.Context, repoRoot string, histories []History) error {
	host, err := s.container.Host(ctx)
	if err != nil {
		return fmt.Errorf("host of the container: %w", err)
	}
	port, err := s.container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		return fmt.Errorf("port of the container: %w", err)
	}
	s.address = net.JoinHostPort(host, port.Port())

	db, err := sql.Open("pgx", s.dsn(s.service, s.servicePassword, templateDatabase))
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
// service: what WALLET_POSTGRES_DSN is on the stand. The database is dropped
// when the test ends, with the sessions still connected to it: a test may
// have cut its connections off, or dropped the database itself, to see what
// the service does then.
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
	return s.postgres.dsn(s.postgres.service, s.postgres.servicePassword, name)
}
