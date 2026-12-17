package pgcheck

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The databases of the tests hold the tables of the inbox, applied as `make
// migrate` applies them for wallet-service: into its schema, by its role.

const repoRoot = "../.."

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: []standtest.History{standtest.PackageHistory("wallet", "inbox")},
		},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

func TestRelations(t *testing.T) {
	tests := []struct {
		name string
		// searchPath replaces the search path of the role when set.
		searchPath string
		closed     bool
		relations  []string
		want       string
		notWant    string
	}{
		{name: "everything in the schema of the role", relations: []string{"inbox", "inbox_pkey"}},
		{
			name:      "a table missing",
			relations: []string{"inbox", "outbox_events", "inbox_pkey"},
			want:      "test: the schema wallet has no outbox_events: the migrations of the package are not applied there",
			notWant:   "inbox,",
		},
		{
			name:       "the schema public",
			searchPath: "public",
			relations:  []string{"inbox"},
			want:       "test: the role works in the schema public",
		},
		{
			name:       "a search path that names no schema",
			searchPath: "nowhere",
			relations:  []string{"inbox"},
			want:       "test: the search path of the role names no schema that exists",
		},
		{
			name:      "a database out of reach",
			closed:    true,
			relations: []string{"inbox"},
			want:      "test: look for the tables of the package: ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			pool := newPool(ctx, t, tt.searchPath)
			if tt.closed {
				pool.Close()
			}

			err := Relations(ctx, pool, "test", tt.relations)
			if tt.want == "" {
				if err != nil {
					t.Fatalf("Relations = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.HasPrefix(err.Error(), tt.want) {
				t.Fatalf("Relations = %v, want an error that begins %q", err, tt.want)
			}
			if tt.notWant != "" && strings.Contains(err.Error(), tt.notWant) {
				t.Errorf("Relations = %q, want it not to name what is in place", err)
			}
		})
	}
}

// newPool returns a pool to a database of the test whose sessions have the
// given search path, that of the role when empty. PgBouncer keeps the value
// the client started with and sets it on every server connection the client
// gets.
func newPool(ctx context.Context, t *testing.T, searchPath string) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	if searchPath != "" {
		config.ConnConfig.RuntimeParams["search_path"] = searchPath
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
