package standtest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
)

// sqlc's queries run through PgBouncer in transaction mode with the driver
// in its default mode, which prepares each statement under a name on the
// connection it first runs on and later executes it by that name, on
// whatever server connection PgBouncer lends the next transaction. PgBouncer
// makes that work by preparing the statement again where it is missing, up
// to max_prepared_statements per server connection. At 0 it does not, and a
// statement's second run on another server connection fails.
//
// Each configuration gets its own PgBouncer: the tests' one with two server
// connections per database and the setting under test.
func TestPgBouncerConfig_preparedStatements(t *testing.T) {
	const (
		serverConns = 2
		clients     = 8
		rounds      = 25
	)
	stand := startStand(t, Config{
		RepoRoot: repoRoot,
		Postgres: &Postgres{Service: "wallet", Histories: ServiceHistories("wallet", "inbox", "outbox")},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	tests := []struct {
		maxPreparedStatements string
		// wantMissing: a statement's second run on another server
		// connection fails, the statement missing there.
		wantMissing bool
	}{
		{maxPreparedStatements: "200"},
		{maxPreparedStatements: "0", wantMissing: true},
	}
	for _, tt := range tests {
		t.Run("max_prepared_statements "+tt.maxPreparedStatements, func(t *testing.T) {
			bouncer := startTestPgBouncer(ctx, t, stand, serverConns, clients+1, tt.maxPreparedStatements)
			database := databaseOf(t, stand.NewDatabase(ctx, t))
			dsn := connString(bouncer.address, stand.postgres.service, stand.postgres.servicePassword, database)

			err := runOnAnotherServerConnection(ctx, dsn)
			var pgErr *pgconn.PgError
			missing := errors.As(err, &pgErr) && pgErr.Code == "26000"
			switch {
			case tt.wantMissing && !missing:
				t.Fatalf("the second run on another server connection: %v, want the statement missing there (26000)", err)
			case !tt.wantMissing && err != nil:
				t.Fatalf("the second run on another server connection: %v", err)
			}
			if tt.wantMissing {
				return
			}

			if err := runFromManyClients(ctx, dsn, clients, rounds); err != nil {
				t.Errorf("%d clients on %d server connections: %v", clients, serverConns, err)
			}
		})
	}
}

// startTestPgBouncer starts the tests' PgBouncer with serverConns server
// connections and clients clients per database and the given
// max_prepared_statements, removed when the test ends.
func startTestPgBouncer(ctx context.Context, t *testing.T, stand *Stand, serverConns, clients int, maxPreparedStatements string) *pgbouncerStand {
	t.Helper()
	config, err := testConfig(repoRoot, serverConns, clients)
	if err == nil {
		config, err = withSetting(config, "max_prepared_statements", maxPreparedStatements)
	}
	if err != nil {
		t.Fatal(err)
	}
	hba, err := testHBA(repoRoot, stand.postgres.service)
	if err != nil {
		t.Fatal(err)
	}
	bouncer, err := startStandPgBouncer(ctx, stand.postgres.network, repoRoot, config, hba, stand.postgres.pgbouncerPasswords())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := bouncer.terminate(); err != nil {
			t.Error(err)
		}
	})
	return bouncer
}

// runOnAnotherServerConnection runs a sqlc query, has a second client take
// the server connection it ran on, and runs the query again: on the other
// server connection, which has never seen it.
func runOnAnotherServerConnection(ctx context.Context, dsn string) error {
	queries := outboxdb.New()
	runner, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer func() { _ = runner.Close(ctx) }()
	holder, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer func() { _ = holder.Close(ctx) }()

	// The test's database is new, so its pool has no server connection yet:
	// the query opens the first.
	if _, err := queries.FindRelations(ctx, runner, []string{"outbox_events"}); err != nil {
		return err
	}
	// A transaction keeps its server connection, the only one there is.
	tx, err := holder.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT 1"); err != nil {
		return err
	}
	found, err := queries.FindRelations(ctx, runner, []string{"outbox_events"})
	if err == nil && !slices.Equal(found, []string{"outbox_events"}) {
		err = errors.New("the query found " + strings.Join(found, ", ") + ", want outbox_events")
	}
	return err
}

// runFromManyClients runs sqlc queries from more clients than there are
// server connections, all at once, and returns the clients' errors.
func runFromManyClients(ctx context.Context, dsn string, clients, rounds int) error {
	queries := outboxdb.New()
	var wg sync.WaitGroup
	errs := make([]error, clients)
	for i := range clients {
		wg.Go(func() {
			conn, err := pgx.Connect(ctx, dsn)
			if err != nil {
				errs[i] = err
				return
			}
			defer func() { _ = conn.Close(ctx) }()
			for range rounds {
				schema, err := queries.CurrentSchema(ctx, conn)
				if err == nil && schema != "wallet" {
					err = errors.New("the search path leads to " + schema + ", want wallet")
				}
				if err == nil {
					_, err = queries.FindRelations(ctx, conn, []string{"outbox_events", "outbox_relay_lease"})
				}
				if err != nil {
					errs[i] = err
					return
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// databaseOf returns the database dsn names.
func databaseOf(t *testing.T, dsn string) string {
	t.Helper()
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return config.Database
}
