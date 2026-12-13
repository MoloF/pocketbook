package ledger

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MoloF/pocketbook/pkg/money"
)

// SQLSTATE codes of the refusals of the database these tests wait for.
const (
	insufficientPrivilege  = "42501"
	numericValueOutOfRange = "22003"
	// invalidText is the answer to bytes that are not text in the encoding
	// of the database.
	invalidText = "22021"
)

// sqlState returns the SQLSTATE of an error of PostgreSQL, and "" for nil
// and for any other error.
func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// queriesFile holds every query of the package: sqlc generates the code of
// the ledger from it, and the ledger has no other SQL.
const queriesFile = "queries.sql"

// Operations and entries are only added (MEC-LEDGER). The database does not
// stand in the way of changing one: the role of the service owns the tables.
// The rule holds because no query of the ledger breaks it, and this test
// reads the queries to make sure.
func TestQueriesOnlyAddOperationsAndEntries(t *testing.T) {
	data, err := os.ReadFile(queriesFile)
	if err != nil {
		t.Fatal(err)
	}
	queries := splitQueries(string(data))
	if len(queries) == 0 {
		t.Fatalf("%s has no queries", queriesFile)
	}
	for name, sql := range queries {
		if err := checkOnlyAdds(sql); err != nil {
			t.Errorf("query %s: %v", name, err)
		}
	}

	// The check itself, on queries that break the rule and on queries that
	// keep it.
	samples := []struct {
		name    string
		sql     string
		wantErr bool
	}{
		{name: "update of an entry", sql: `UPDATE wallet.ledger_entries SET amount = 0 WHERE id = $1`, wantErr: true},
		{name: "update of an operation", sql: `UPDATE wallet.ledger_tx SET kind = $1 WHERE id = $2`, wantErr: true},
		{name: "delete of an entry", sql: `DELETE FROM wallet.ledger_entries WHERE id = $1`, wantErr: true},
		{name: "delete of an account", sql: `DELETE FROM wallet.accounts WHERE id = $1`, wantErr: true},
		{name: "truncate", sql: `TRUNCATE wallet.ledger_tx CASCADE`, wantErr: true},
		{name: "insert that updates on a conflict", sql: `INSERT INTO wallet.ledger_tx (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET kind = 'x'`, wantErr: true},
		{name: "update hidden in a WITH", sql: `WITH changed AS (UPDATE wallet.ledger_tx SET kind = 'x' RETURNING id) SELECT id FROM changed`, wantErr: true},
		{name: "select that updates in a WITH", sql: `SELECT id FROM wallet.accounts WHERE id IN (WITH c AS (UPDATE wallet.ledger_entries SET amount = 0 RETURNING id) SELECT id FROM c)`, wantErr: true},
		{name: "lowercase delete", sql: `delete from wallet.ledger_entries`, wantErr: true},
		{name: "update of a balance", sql: `UPDATE wallet.accounts SET balance = balance + $1 WHERE id = $2`},
		{name: "select with a row lock", sql: `SELECT id FROM wallet.accounts WHERE id = $1 FOR NO KEY UPDATE`},
		{name: "select with the stronger row lock", sql: `SELECT id FROM wallet.accounts WHERE id = $1 FOR UPDATE`},
		{name: "insert of an entry", sql: `INSERT INTO wallet.ledger_entries (tx_id, account_id, amount) VALUES ($1, $2, $3)`},
		{name: "insert that does nothing on a conflict", sql: `INSERT INTO wallet.ledger_tx (id) VALUES ($1) ON CONFLICT DO NOTHING`},
	}
	for _, tt := range samples {
		t.Run(tt.name, func(t *testing.T) {
			err := checkOnlyAdds(tt.sql)
			if (err != nil) != tt.wantErr {
				t.Errorf("checkOnlyAdds(%q) = %v, want an error: %v", tt.sql, err, tt.wantErr)
			}
		})
	}
}

// splitQueries returns the SQL of every query of a file of sqlc, under the
// name its "-- name:" line gives it, without the comments.
func splitQueries(file string) map[string]string {
	queries := make(map[string]string)
	name := ""
	for line := range strings.SplitSeq(file, "\n") {
		if rest, ok := strings.CutPrefix(line, "-- name: "); ok {
			name, _, _ = strings.Cut(rest, " ")
			continue
		}
		if name == "" || strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		queries[name] += line + "\n"
	}
	return queries
}

// checkOnlyAdds returns an error when the query could change or remove a
// row of an operation or of an entry. It allows three shapes and nothing
// else: a SELECT, an INSERT that never updates, and an UPDATE of
// wallet.accounts, the one table whose rows change. A query of a new shape
// fails here until the check is taught about it.
func checkOnlyAdds(sql string) error {
	words := strings.FieldsFunc(strings.ToUpper(sql), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '.'
	})
	if len(words) < 2 {
		return errors.New("the query is empty")
	}

	switch words[0] {
	case "SELECT", "INSERT":
	case "UPDATE":
		if words[1] != "WALLET.ACCOUNTS" {
			return fmt.Errorf("it updates %s: only the rows of wallet.accounts change", strings.ToLower(words[1]))
		}
	default:
		return fmt.Errorf("it starts with %s: a query of the ledger is a SELECT, an INSERT or an UPDATE of wallet.accounts", words[0])
	}

	for i, word := range words {
		switch word {
		case "DELETE", "TRUNCATE", "MERGE":
			return fmt.Errorf("it has the word %s: the ledger removes nothing", word)
		case "UPDATE":
			// Besides the first word of the query, UPDATE is allowed
			// only as the end of a locking clause: FOR UPDATE, FOR NO
			// KEY UPDATE.
			lockingClause := i > 0 && (words[i-1] == "FOR" || words[i-1] == "KEY")
			if i > 0 && !lockingClause {
				return errors.New("it has an UPDATE that is neither the query itself nor a row lock")
			}
		}
	}
	return nil
}

// The role of the service owns its schema and may do anything inside it: the
// migrations run under it. Outside the schema it has nothing: the rule that
// a service makes no query into the schema of another one is kept by the
// database as well.
func TestServiceRoleStaysInItsSchema(t *testing.T) {
	p := newPlayer(t, 2)
	database := p.pool.Config().ConnConfig.Database

	// What the account of the stand would create for another service, and
	// a table in the schema every database has.
	for _, statement := range []string{
		`CREATE SCHEMA other`,
		`CREATE TABLE other.secrets (id bigint)`,
		`CREATE TABLE public.shared (id bigint)`,
	} {
		if err := theStand.Admin(p.ctx, database, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}

	denied := []struct {
		name string
		sql  string
	}{
		{name: "read a table of another schema", sql: `SELECT id FROM other.secrets`},
		{name: "write to a table of another schema", sql: `INSERT INTO other.secrets (id) VALUES (1)`},
		{name: "create a table in another schema", sql: `CREATE TABLE other.mine (id bigint)`},
		{name: "read a table in public", sql: `SELECT id FROM public.shared`},
		{name: "create a table in public", sql: `CREATE TABLE public.mine (id bigint)`},
		{name: "create a schema", sql: `CREATE SCHEMA mine`},
		{name: "create a role", sql: `CREATE ROLE intruder`},
	}
	for _, tt := range denied {
		t.Run(tt.name, func(t *testing.T) {
			_, err := p.pool.Exec(p.ctx, tt.sql)
			if sqlState(err) != insufficientPrivilege {
				t.Errorf("%s: error = %v, want SQLSTATE %s, permission denied", tt.sql, err, insufficientPrivilege)
			}
		})
	}

	allowed := []struct {
		name string
		sql  string
	}{
		{name: "create a table in its schema", sql: `CREATE TABLE wallet.scratch (id bigint)`},
		{name: "change that table", sql: `ALTER TABLE wallet.scratch ADD COLUMN note text`},
		{name: "drop that table", sql: `DROP TABLE wallet.scratch`},
		{name: "read the history of its migrations", sql: `SELECT version_id FROM wallet.goose_db_version`},
	}
	for _, tt := range allowed {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := p.pool.Exec(p.ctx, tt.sql); err != nil {
				t.Errorf("%s: %v", tt.sql, err)
			}
		})
	}
}

// The database knows nothing of the rule that an operation stays in one
// currency: an entry has an account, and the account has a currency, and
// nothing ties the entries of one operation together. An operation that
// takes 10 in EUR and gives 10 in USD, written past the code of the ledger,
// is accepted: its entries sum to zero and the balances match them.
//
// What keeps such an operation out is the code, which makes all the accounts
// of an operation from one value. What finds one, should it appear, are the
// invariants: counted by currency, the entries no longer sum to zero.
func TestInvariantsCatchAnOperationAcrossCurrencies(t *testing.T) {
	eur := newPlayer(t, 2)
	usd := eur.in("USD")
	eur.do(eur.deposit("100", "top-up in EUR"))
	usd.do(usd.deposit("100", "top-up in USD"))
	eur.wantInvariants()

	forged := uuid.Must(uuid.NewV7())
	statements := []struct {
		sql  string
		args []any
	}{
		{
			sql:  `INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES ($1, 'forged', 'deposit')`,
			args: []any{forged},
		},
		{
			sql: `INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
			      SELECT $1, id, CASE currency WHEN 'EUR' THEN -10 ELSE 10 END
			      FROM wallet.accounts WHERE owner_id = $2 AND kind = 'cash'`,
			args: []any{forged, eur.playerID},
		},
		{
			sql: `UPDATE wallet.accounts
			      SET balance = balance + CASE currency WHEN 'EUR' THEN -10 ELSE 10 END
			      WHERE owner_id = $1 AND kind = 'cash'`,
			args: []any{eur.playerID},
		},
	}
	for _, statement := range statements {
		if _, err := eur.pool.Exec(eur.ctx, statement.sql, statement.args...); err != nil {
			t.Fatalf("the database refused %s: %v", statement.sql, err)
		}
	}
	eur.wantBalances("90", "0", "0")
	usd.wantBalances("110", "0", "0")

	err := checkInvariants(eur.ctx, eur.pool)
	if err == nil {
		t.Fatal("the invariants hold for a ledger with an operation across two currencies")
	}
	t.Logf("the invariants say: %v", err)
}

// An Amount goes into a numeric(36,18) column and comes back the same, at
// both ends of what the column holds: the value passes through the driver
// as the queries of the ledger pass it.
func TestAmountRoundTripsThroughNumeric(t *testing.T) {
	ctx := testContext(t)
	pool := newDatabase(ctx, t, 2)

	values := []string{
		"0",
		"1",
		"12.5",
		"0.1",
		"100",
		"1000000",
		"0.000000000000000001",
		"-0.000000000000000001",
		"123456789012345678.123456789012345678",
		"999999999999999999.999999999999999999",
		"-999999999999999999.999999999999999999",
	}
	for _, value := range values {
		t.Run(value, func(t *testing.T) {
			sent := amount(t, value)

			// balance is the money column of an account; the account may
			// go below zero, so the negative values pass its CHECK.
			var id int64
			err := pool.QueryRow(ctx,
				`INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency, balance, allow_negative)
				 VALUES ($1, $2, 'round_trip', 'EUR', $3, true)
				 RETURNING id`,
				uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), sent,
			).Scan(&id)
			if err != nil {
				t.Fatalf("store %s: %v", value, err)
			}

			var back money.Amount
			if err := pool.QueryRow(ctx, `SELECT balance FROM wallet.accounts WHERE id = $1`, id).Scan(&back); err != nil {
				t.Fatalf("read %s back: %v", value, err)
			}
			if back.Cmp(sent) != 0 || back.String() != value {
				t.Errorf("stored %s, read back %s", value, back)
			}

			// PostgreSQL agrees on what was stored: its own text of the
			// value, with the 18 places of the column, reads as the same
			// amount.
			var text string
			if err := pool.QueryRow(ctx, `SELECT balance::text FROM wallet.accounts WHERE id = $1`, id).Scan(&text); err != nil {
				t.Fatalf("read %s back as text: %v", value, err)
			}
			if fromText := amount(t, text); fromText.Cmp(sent) != 0 {
				t.Errorf("stored %s, PostgreSQL holds %s", value, text)
			}
		})
	}

	// Add does not check the range: the column does, when the sum is
	// stored. One smallest unit above the largest amount has 19 digits
	// before the point.
	t.Run("a sum the column cannot hold", func(t *testing.T) {
		tooLarge := amount(t, "999999999999999999.999999999999999999").Add(amount(t, "0.000000000000000001"))
		_, err := pool.Exec(ctx,
			`INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency, balance, allow_negative)
			 VALUES ($1, $2, 'round_trip', 'EUR', $3, true)`,
			uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), tooLarge,
		)
		if sqlState(err) != numericValueOutOfRange {
			t.Errorf("store %s: error = %v, want SQLSTATE %s, numeric field overflow", tooLarge, err, numericValueOutOfRange)
		}
	})
}
