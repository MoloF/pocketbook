package outbox_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/outbox"
)

// Check passes on the migrated schema (the contract set holds that) and
// names what is missing from it: a service that is not to start has to say
// why.
func TestCheckNamesWhatIsMissing(t *testing.T) {
	tests := []struct {
		name string
		// asAdmin: the statement needs more than the role of the service
		// may do.
		asAdmin   bool
		statement string
		// wantNamed are the tables and indexes the error has to name.
		wantNamed []string
	}{
		{
			name:      "the index of the head of the queue is dropped",
			statement: `DROP INDEX outbox_pending_claim`,
			wantNamed: []string{"outbox_pending_claim"},
		},
		{
			name:      "the index of the cleanup is dropped",
			statement: `DROP INDEX outbox_cleanup`,
			wantNamed: []string{"outbox_cleanup"},
		},
		{
			name:      "the table of the lease is dropped",
			statement: `DROP TABLE outbox_relay_lease`,
			wantNamed: []string{"outbox_relay_lease"},
		},
		{
			name:      "the table of the events is dropped, and its indexes with it",
			statement: `DROP TABLE outbox_events`,
			wantNamed: []string{"outbox_events", "outbox_pending_claim", "outbox_cleanup"},
		},
		{
			// What a history applied under an account without the search
			// path of the service leaves behind.
			name:      "the table of the events lies in public",
			asAdmin:   true,
			statement: `ALTER TABLE wallet.outbox_events SET SCHEMA public`,
			wantNamed: []string{"outbox_events", "outbox_pending_claim", "outbox_cleanup"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			pool := newPool(t)
			if tt.asAdmin {
				if err := theStand.Admin(ctx, pool.Config().ConnConfig.Database, tt.statement); err != nil {
					t.Fatal(err)
				}
			} else if _, err := pool.Exec(ctx, tt.statement); err != nil {
				t.Fatal(err)
			}

			err := outbox.Check(ctx, pool)
			if err == nil {
				t.Fatal("Check = nil, want an error")
			}
			for _, name := range tt.wantNamed {
				if !strings.Contains(err.Error(), name) {
					t.Errorf("Check = %q, want it to name %s", err, name)
				}
			}
			for _, name := range []string{"outbox_events", "outbox_relay_lease", "outbox_pending_claim", "outbox_cleanup"} {
				if !slices.Contains(tt.wantNamed, name) && strings.Contains(err.Error(), name) {
					t.Errorf("Check = %q, want it not to name %s, which is in place", err, name)
				}
			}
		})
	}
}

// The tables have to lie in the schema of the service, wherever else a
// search path would find them.
func TestCheckRefusesARoleWithoutASchemaOfItsOwn(t *testing.T) {
	tests := []struct {
		name       string
		searchPath string
		want       string
	}{
		{name: "the search path leads to public", searchPath: "public", want: "public"},
		{name: "the search path names no schema that exists", searchPath: "nowhere", want: "no schema that exists"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			pool := poolWithSearchPath(ctx, t, tt.searchPath)

			err := outbox.Check(ctx, pool)
			if err == nil {
				t.Fatal("Check = nil, want an error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Check = %q, want it to say %q", err, tt.want)
			}
		})
	}
}

// poolWithSearchPath returns a pool to a database of the test whose
// sessions have the given search path instead of the one of the role. The
// pool goes through PgBouncer, which keeps the value the client started
// with and sets it on every server connection the client gets.
func poolWithSearchPath(ctx context.Context, t *testing.T, searchPath string) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = searchPath
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
