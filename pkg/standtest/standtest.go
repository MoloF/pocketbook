// Package standtest runs a test package against the stand's own servers:
// PostgreSQL behind PgBouncer, Kafka and Redis in containers, on the stand's
// images and set up as `make up` and `make migrate` set up the stand. Each
// test gets a database and topics of its own.
//
// Only tests import it. It knows the stand's files in deploy/compose and
// nothing of the services: the test package names the migrations to apply.
//
// Test plumbing (MEC-PACKAGES, PRA-ENG-TESTS-WITH-CODE).
package standtest

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"go.uber.org/goleak"
)

// Config says what a test package needs.
type Config struct {
	// RepoRoot leads from the test package's directory to the repository
	// root, where the stand's files are: `go test` runs a test in its
	// package's directory.
	RepoRoot string
	// Postgres asks for PostgreSQL and says how its database is built; nil
	// asks for none.
	Postgres *Postgres
	Kafka    bool
	// Redis asks for the stand's Redis with its users and their rights. The
	// package's tests share the server, as the services share the stand's
	// one; a test clears it with FlushRedis.
	Redis bool
	// Ignore names the goroutines the leak check does not count.
	Ignore []goleak.Option
}

// Stand is what Run started for one test package.
type Stand struct {
	// Each is nil unless the package asked for it.
	postgres *postgresStand
	kafka    *kafkaStand
	redis    *redisStand
}

// Run is the TestMain of a package whose tests need the stand. It starts the
// containers, hands the stand to use, runs the tests and removes the
// containers, then fails the package if a test left a goroutine running. It
// returns the test binary's exit code.
//
// Without Docker the tests fail rather than skip: a criterion that was not
// checked must not look checked.
func Run(m *testing.M, cfg Config, use func(*Stand)) int {
	stand, err := start(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "standtest: the tests of this package need Docker: they run against PostgreSQL, Kafka and Redis in containers.")
		fmt.Fprintf(os.Stderr, "standtest: the containers could not be prepared: %v\n", err)
		return 1
	}
	use(stand)

	code := m.Run()

	// The containers go first: testcontainers' connections to Docker close
	// with them.
	if err := stand.terminate(); err != nil {
		fmt.Fprintf(os.Stderr, "standtest: %v\n", err)
		code = 1
	}
	// A pool or Kafka client a test did not close, or a goroutine it left
	// waiting, is still here now.
	if code == 0 {
		if err := goleak.Find(cfg.Ignore...); err != nil {
			fmt.Fprintf(os.Stderr, "standtest: %v\n", err)
			code = 1
		}
	}
	return code
}

// start starts what cfg asks for. On an error nothing is left running.
func start(cfg Config) (stand *Stand, err error) {
	stand = &Stand{}

	// testcontainers panics when it finds no Docker at all; the package
	// fails with a message then, as on any other error here.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("testcontainers: %v", r)
		}
		if err != nil {
			err = errors.Join(err, stand.terminate())
			stand = nil
		}
	}()

	if cfg.Postgres != nil {
		if stand.postgres, err = startPostgres(cfg.RepoRoot, *cfg.Postgres); err != nil {
			return stand, fmt.Errorf("start PostgreSQL: %w", err)
		}
	}
	if cfg.Kafka {
		if stand.kafka, err = startKafka(); err != nil {
			return stand, fmt.Errorf("start Kafka: %w", err)
		}
	}
	if cfg.Redis {
		if stand.redis, err = startRedis(cfg.RepoRoot); err != nil {
			return stand, fmt.Errorf("start Redis: %w", err)
		}
	}
	return stand, nil
}

// terminate removes the containers that were started.
func (s *Stand) terminate() error {
	var err error
	if s.postgres != nil {
		err = errors.Join(err, s.postgres.terminate())
	}
	if s.kafka != nil {
		err = errors.Join(err, s.kafka.terminate())
	}
	if s.redis != nil {
		err = errors.Join(err, s.redis.terminate())
	}
	return err
}
