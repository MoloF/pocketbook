package standtest

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// indexesOfTheScreens is the migration of wallet-service that builds the
// indexes of the screens CONCURRENTLY and drops the index it replaces.
const indexesOfTheScreens = "internal/wallet/migrations/20261215100100_indexes_of_the_screens.sql"

// indexState is whether an index of the database is there and valid.
type indexState struct {
	exists, valid bool
}

func stateOf(ctx context.Context, t *testing.T, conn *pgx.Conn, name string) indexState {
	t.Helper()
	var state indexState
	err := conn.QueryRow(ctx, `
		SELECT true, i.indisvalid
		FROM pg_index AS i
		JOIN pg_class AS c ON c.oid = i.indexrelid
		WHERE c.relname = $1`, name).Scan(&state.exists, &state.valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return indexState{}
	}
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// guardOf returns the statement of the migration that checks the new index
// before the old one goes: the block between StatementBegin and
// StatementEnd, empty when there is none.
func guardOf(t *testing.T) string {
	t.Helper()
	content, err := os.ReadFile(repoRoot + "/" + indexesOfTheScreens)
	if err != nil {
		t.Fatal(err)
	}
	_, rest, found := strings.Cut(string(content), "-- +goose StatementBegin\n")
	if !found {
		return ""
	}
	block, _, found := strings.Cut(rest, "-- +goose StatementEnd")
	if !found {
		return ""
	}
	return block
}

// A CREATE INDEX CONCURRENTLY that fails leaves its index INVALID, and
// goose records no version. The rerun of the migration rebuilds such an
// index instead of skipping it, and the index of the account alone, which
// the new one replaces, is dropped only once the new one is valid: a rerun
// that cannot build the new index leaves the old one, and the check of the
// migration refuses to go on while the new one is invalid. Otherwise the
// listing of the entries of a player would read the largest table of the
// ledger through no index at all, on the pool the bets are placed with.
//
// The failed builds here are real ones: a unique index over duplicate rows,
// under the names of the two indexes of the migration.
func TestARerunOfTheMigrationsRebuildsAnIndexLeftInvalid(t *testing.T) {
	stand, err := start(Config{
		RepoRoot: repoRoot,
		Postgres: &Postgres{Service: "wallet", Histories: ServiceHistories("wallet", "idem", "inbox", "outbox")},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stand.terminate(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	database := databaseOf(t, stand.NewDatabase(ctx, t))
	direct := stand.postgres.dsn(stand.postgres.service, stand.postgres.servicePassword, database)
	conn, err := pgx.Connect(ctx, direct)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, statement, args...); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}

	// The database as a build of the migration that failed left it: the
	// version not recorded, the index of the account still there, and the
	// two new indexes INVALID.
	exec(`DELETE FROM wallet.goose_db_version WHERE version_id = 20261215100100`)
	exec(`DROP INDEX wallet.ledger_entries_account_tx_idx`)
	exec(`DROP INDEX bet.bets_brand_status_newest_idx`)
	exec(`CREATE INDEX ledger_entries_account_id_idx ON wallet.ledger_entries (account_id)`)
	var account int64
	if err := conn.QueryRow(ctx, `
		INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency)
		VALUES (uuidv7(), uuidv7(), 'cash', 'USD') RETURNING id`).Scan(&account); err != nil {
		t.Fatal(err)
	}
	exec(`
		WITH made AS (INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES (uuidv7(), 'deposit:invalid', 'deposit') RETURNING id)
		INSERT INTO wallet.ledger_entries (tx_id, account_id, amount) SELECT made.id, $1, side.amount FROM made, (VALUES (1::numeric), (-1::numeric)) AS side (amount)`,
		account)
	exec(`
		INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at)
		SELECT uuidv7(), '01a2795b-0000-7000-8000-000000000001', uuidv7(), 'key-' || g, 'USD', 1, 'accepted', now()
		FROM generate_series(1, 2) AS g`)
	for _, failing := range []string{
		`CREATE UNIQUE INDEX CONCURRENTLY ledger_entries_account_tx_idx ON wallet.ledger_entries (account_id)`,
		`CREATE UNIQUE INDEX CONCURRENTLY bets_brand_status_newest_idx ON bet.bets (brand_id)`,
	} {
		var pgErr *pgconn.PgError
		if _, err := conn.Exec(ctx, failing); !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("%s: %v, want the unique violation that leaves the index INVALID", failing, err)
		}
	}
	for _, name := range []string{"ledger_entries_account_tx_idx", "bets_brand_status_newest_idx"} {
		if got := stateOf(ctx, t, conn, name); got != (indexState{exists: true, valid: false}) {
			t.Fatalf("%s is %+v after its failed build, want there and INVALID", name, got)
		}
	}

	// The check of the migration refuses to go on while the new index is
	// INVALID.
	if guard := guardOf(t); guard == "" {
		t.Errorf("%s has no check between StatementBegin and StatementEnd before it drops the index of the account", indexesOfTheScreens)
	} else if _, err := conn.Exec(ctx, guard); err == nil {
		t.Errorf("the check of %s let an INVALID ledger_entries_account_tx_idx through", indexesOfTheScreens)
	}

	migrate := func(dsn string) error {
		t.Helper()
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		return applyHistory(ctx, db, repoRoot, History{Dir: "internal/wallet/migrations", Table: "wallet.goose_db_version"})
	}

	// A rerun that cannot build the new index, the table of the entries
	// held by another transaction past the lock_timeout of the migration,
	// fails and leaves the index of the account where it is.
	holder, err := pgx.Connect(ctx, direct)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = holder.Close(context.Background()) })
	hold, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hold.Exec(ctx, `LOCK TABLE wallet.ledger_entries IN SHARE UPDATE EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	impatient, err := url.Parse(direct)
	if err != nil {
		t.Fatal(err)
	}
	query := impatient.Query()
	query.Set("options", "-c lock_timeout=500ms")
	impatient.RawQuery = query.Encode()
	if err := migrate(impatient.String()); err == nil {
		t.Error("the rerun built the indexes while the table of the entries was held, want it to fail on the lock")
	}
	if old, replacement := stateOf(ctx, t, conn, "ledger_entries_account_id_idx"), stateOf(ctx, t, conn, "ledger_entries_account_tx_idx"); !old.exists && !replacement.valid {
		t.Errorf("after the failed rerun the index of the account is gone and its replacement is %+v: the entries of an account have no index", replacement)
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// The rerun with nothing in its way rebuilds both indexes, valid and of
	// their columns, and drops the index of the account after them.
	if err := migrate(direct); err != nil {
		t.Fatalf("the rerun of the migrations: %v", err)
	}
	for _, index := range []struct{ name, definition string }{
		{"ledger_entries_account_tx_idx", "CREATE INDEX ledger_entries_account_tx_idx ON wallet.ledger_entries USING btree (account_id, tx_id)"},
		{"bets_brand_status_newest_idx", "CREATE INDEX bets_brand_status_newest_idx ON bet.bets USING btree (brand_id, status, accepted_at DESC, id DESC)"},
	} {
		if got := stateOf(ctx, t, conn, index.name); got != (indexState{exists: true, valid: true}) {
			t.Errorf("%s is %+v after the rerun, want rebuilt and valid", index.name, got)
		}
		var definition string
		if err := conn.QueryRow(ctx, `SELECT indexdef FROM pg_indexes WHERE indexname = $1`, index.name).Scan(&definition); err != nil {
			t.Fatal(err)
		}
		if definition != index.definition {
			t.Errorf("%s is %q after the rerun, want %q: the failed build was kept", index.name, definition, index.definition)
		}
	}
	if got := stateOf(ctx, t, conn, "ledger_entries_account_id_idx"); got.exists {
		t.Errorf("the index of the account alone is %+v after the rerun, want it dropped", got)
	}
	var recorded bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM wallet.goose_db_version WHERE version_id = 20261215100100 AND is_applied)`).Scan(&recorded); err != nil {
		t.Fatal(err)
	}
	if !recorded {
		t.Error("goose has not recorded the migration after its rerun")
	}
}

// The migration that lets root into the journal of player-service runs on a
// journal that has rows: they pass its VALIDATE, the check ends up valid, and
// it takes root and still refuses a role of nobody.
func TestRootJoinsAJournalWithRows(t *testing.T) {
	stand, err := start(Config{
		RepoRoot: repoRoot,
		Postgres: &Postgres{Service: "player", Histories: ServiceHistories("player", "outbox")},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stand.terminate(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	direct := stand.postgres.dsn(stand.postgres.service, stand.postgres.servicePassword, databaseOf(t, stand.NewDatabase(ctx, t)))
	conn, err := pgx.Connect(ctx, direct)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	write := func(actor, role, purpose string) error {
		_, err := conn.Exec(ctx, `
			INSERT INTO player.access_audit (player_id, actor_id, actor_role, purpose, trace_id)
			VALUES (uuidv7(), $1, $2, $3, '')`, actor, role, purpose)
		return err
	}

	// The journal before the migration: its check without root, and a row of
	// every role it took.
	for _, statement := range []string{
		`DELETE FROM player.goose_db_version WHERE version_id = 20261217100000`,
		`ALTER TABLE player.access_audit DROP CONSTRAINT access_audit_actor_role_check,
			ADD CONSTRAINT access_audit_actor_role_check CHECK (actor_role IN ('player', 'support', 'finance', 'admin'))`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	for _, row := range [][3]string{
		{"0194f3c0-0000-7000-8000-000000000001", "player", "self_view"},
		{"support-a", "support", "staff_search"},
		{"finance-a", "finance", "staff_search"},
		{"admin-a", "admin", "staff_search"},
	} {
		if err := write(row[0], row[1], row[2]); err != nil {
			t.Fatalf("the row of %s: %v", row[1], err)
		}
	}
	if err := write("root", "root", "staff_search"); err == nil {
		t.Fatal("the journal took root before the migration: the test does not start from the old check")
	}

	db, err := sql.Open("pgx", direct)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := applyHistory(ctx, db, repoRoot, History{Dir: "internal/player/migrations", Table: "player.goose_db_version"}); err != nil {
		t.Fatalf("the migration: %v", err)
	}

	var valid bool
	var rows int
	if err := conn.QueryRow(ctx, `SELECT convalidated FROM pg_constraint WHERE conname = 'access_audit_actor_role_check'`).Scan(&valid); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM player.access_audit`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if !valid || rows != 4 {
		t.Errorf("after the migration the check is valid %t and the journal has %d rows, want valid and the 4 rows", valid, rows)
	}
	if err := write("root", "root", "staff_search"); err != nil {
		t.Errorf("the journal refuses root after the migration: %v", err)
	}
	if err := write("guest", "guest", "staff_search"); err == nil {
		t.Error("the journal took a role of nobody")
	}
	if err := write("root", "root", "self_view"); err == nil {
		t.Error("the journal took root reading a profile")
	}
}
