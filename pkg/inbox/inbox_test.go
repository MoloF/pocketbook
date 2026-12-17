package inbox_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/inbox/inboxtest"
)

// An event delivered again changes nothing. The contract set delivers one
// event twice in a row and fifty times at once, rolls a handler back and
// lets two consumers process one event, here on a database holding nothing
// but the package's table; a service runs the same set on its own schema.
func TestInbox_contract(t *testing.T) {
	inboxtest.Run(t, newPool)
}

func TestNew_noConsumer(t *testing.T) {
	if _, err := inbox.New(""); err == nil {
		t.Error("New accepted an empty consumer, want an error: its events could not be told from those of another")
	}
}

// Check names each missing table or index: a service it stops from starting
// has to say why. The contract set covers the migrated schema.
func TestCheck_missing(t *testing.T) {
	tests := []struct {
		name string
		// asAdmin: the statement needs more than the service's role may do.
		asAdmin   bool
		statement string
		// wantNamed are the table and index the error must name.
		wantNamed []string
	}{
		{
			name:      "the table is dropped, and its primary key with it",
			statement: `DROP TABLE inbox`,
			wantNamed: []string{"inbox", "inbox_pkey"},
		},
		{
			name:      "the primary key is dropped",
			statement: `ALTER TABLE inbox DROP CONSTRAINT inbox_pkey`,
			wantNamed: []string{"inbox_pkey"},
		},
		{
			// What a history applied without the service's search path
			// leaves behind.
			name:      "the table lies in public",
			asAdmin:   true,
			statement: `ALTER TABLE wallet.inbox SET SCHEMA public`,
			wantNamed: []string{"inbox", "inbox_pkey"},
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

			err := inbox.Check(ctx, pool)
			if err == nil {
				t.Fatal("Check = nil, want an error")
			}
			// The error lists what is missing between "has no" and the next
			// colon. It is parsed as a list because the table's name is part
			// of its index's name.
			_, list, _ := strings.Cut(err.Error(), "has no ")
			list, _, _ = strings.Cut(list, ":")
			if named := strings.Split(list, ", "); !slices.Equal(named, tt.wantNamed) {
				t.Errorf("Check = %q, which names %v as missing; want %v", err, named, tt.wantNamed)
			}
		})
	}
}

// The table must lie in the service's schema, wherever else a search path
// would find it.
func TestCheck_noOwnSchema(t *testing.T) {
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
			config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
			if err != nil {
				t.Fatal(err)
			}
			// In place of the role's search path. The connection goes through
			// PgBouncer, which sets the client's startup value on every
			// server connection it lends.
			config.ConnConfig.RuntimeParams["search_path"] = tt.searchPath
			pool, err := pgxpool.NewWithConfig(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)

			err = inbox.Check(ctx, pool)
			if err == nil {
				t.Fatal("Check = nil, want an error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Check = %q, want it to say %q", err, tt.want)
			}
		})
	}
}

// Without its primary key the table drops nothing. Record's statement names
// the conflict columns, so on such a table it fails rather than record the
// event as new and have it processed again.
func TestRecord_noPrimaryKey(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	if _, err := pool.Exec(ctx, `ALTER TABLE inbox DROP CONSTRAINT inbox_pkey`); err != nil {
		t.Fatal(err)
	}
	in, err := inbox.New("settlement")
	if err != nil {
		t.Fatal(err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if first, err := in.Record(ctx, tx, uuid.Must(uuid.NewV7())); err == nil {
		t.Errorf("Record = %v, nil on a table without its primary key; want an error", first)
	}
}
