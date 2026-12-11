// Package standtest gives the tests of a package the real things the code
// runs against: PostgreSQL, Kafka and Redis in containers of their own, from
// the images of the stand and set up the way `make up` and `make migrate` set
// the stand up. Every test gets a database of its own and topics of its own.
//
// Only tests import it. It knows the stand, deploy/compose, and nothing of
// the services: the migrations to apply are named by the test package, as
// paths.
package standtest

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"go.uber.org/goleak"
)

// Config says what the tests of one package need.
type Config struct {
	// RepoRoot is the path from the directory of the test package to the
	// root of the repository: `go test` runs a test in the directory of its
	// package, and the files of the stand are found from there.
	RepoRoot string
	// Postgres asks for PostgreSQL and says how its database is built.
	// Nil: the package needs none.
	Postgres *Postgres
	// Kafka asks for a Kafka broker.
	Kafka bool
	// Redis asks for the Redis of the stand, with its users and their
	// rights. The tests of the package share it, as the services share the
	// one server of the stand; a test clears it with FlushRedis.
	Redis bool
	// Ignore names the goroutines the leak check does not count.
	Ignore []goleak.Option
}

// Stand is what Run started for one test package.
type Stand struct {
	postgres *postgresStand // nil unless the package asked for PostgreSQL
	kafka    *kafkaStand    // nil unless the package asked for Kafka
	redis    *redisStand    // nil unless the package asked for Redis
}

// Run is the TestMain of a package whose tests need the stand. It starts
// the containers, hands the stand to the package through use, runs the
// tests, removes the containers and then fails the package if a test left a
// goroutine running. It returns the exit code of the test binary.
//
// Without Docker the tests fail, they are not skipped: a criterion that was
// not checked must not look checked.
func Run(m *testing.M, cfg Config, use func(*Stand)) int {
	stand, err := start(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "standtest: the tests of this package need Docker: they run against PostgreSQL, Kafka and Redis in containers.")
		fmt.Fprintf(os.Stderr, "standtest: the containers could not be prepared: %v\n", err)
		return 1
	}
	use(stand)

	code := m.Run()

	// The containers go first: the connections testcontainers keeps to
	// Docker belong to them and close with them.
	if err := stand.terminate(); err != nil {
		fmt.Fprintf(os.Stderr, "standtest: %v\n", err)
		code = 1
	}
	// A pool or a Kafka client that a test did not close, or a goroutine it
	// left waiting, is still here now.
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

	// testcontainers panics when it finds no Docker at all. The package
	// must fail with a message then, like on any other error here.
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
