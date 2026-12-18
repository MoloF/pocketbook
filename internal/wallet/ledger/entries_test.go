package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// A player's entries as a screen reads them: operations with their entries
// on the player's cash, hold and debt, never the house's, and a page that
// reads no more of the player's history than the page holds.

// deposit puts the amount on the cash of the player in USD, a deposit of
// its own.
func deposit(ctx context.Context, t *testing.T, pool *pgxpool.Pool, brand ids.BrandID, player ids.PlayerID, amount string) {
	t.Helper()
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, err := Deposit(ctx, tx, DepositParams{
			BrandID: brand, PlayerID: player, Money: usd(t, amount),
			IdempotencyKey: uuid.Must(uuid.NewV7()).String(),
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func mustParse(t *testing.T, s string) money.Amount {
	t.Helper()
	amount, err := money.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return amount
}

func mustCurrency(t *testing.T, code string) money.Currency {
	t.Helper()
	currency, err := money.ParseCurrency(code)
	if err != nil {
		t.Fatal(err)
	}
	return currency
}

// usd is the amount in USD, the currency of these tests.
func usd(t *testing.T, amount string) money.Money {
	t.Helper()
	m, err := money.New(mustParse(t, amount), mustCurrency(t, "USD"))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// The owner of the house is no player: its accounts carry every operation
// of the brand, and Operations refuses it, as it refuses the zero UUID. The
// operations of a player carry its entries alone, none on an account of the
// house.
func TestOperations_playerEntriesOnly(t *testing.T) {
	ctx := testContext(t)
	pool := newDatabase(ctx, t, 2)
	brand, player := ids.BrandID{UUID: uuid.Must(uuid.NewV7())}, ids.PlayerID{UUID: uuid.Must(uuid.NewV7())}
	deposit(ctx, t, pool, brand, player, "100")
	bet := ids.BetID{UUID: uuid.Must(uuid.NewV7())}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := Reserve(ctx, tx, ReserveParams{BrandID: brand, PlayerID: player, Stake: usd(t, "10"), BetID: bet}); err != nil {
			return err
		}
		_, err := Win(ctx, tx, WinParams{BrandID: brand, PlayerID: player, Stake: usd(t, "10"), Payout: mustParse(t, "25"), BetID: bet, ResultVersion: 1})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	first := ids.OperationID{UUID: uuid.Max}
	for _, owner := range []ids.PlayerID{{UUID: houseOwnerID}, {}} {
		if _, err := Operations(ctx, pool, OperationsParams{BrandID: brand, PlayerID: owner, After: first, Limit: 20}); !errors.Is(err, ErrNotAPlayer) {
			t.Errorf("the operations of %s: %v, want ErrNotAPlayer", owner, err)
		}
	}
	for _, p := range []OperationsParams{
		{BrandID: brand, PlayerID: player, After: first, Limit: 20},
		{BrandID: brand, PlayerID: player, BetID: &bet, After: first, Limit: 20},
	} {
		views, err := Operations(ctx, pool, p)
		if err != nil {
			t.Fatal(err)
		}
		want := 3
		if p.BetID != nil {
			want = 2
		}
		if len(views) != want {
			t.Errorf("%d operations, want %d", len(views), want)
		}
		for _, view := range views {
			for _, entry := range view.Entries {
				if entry.Account != string(accountCash) && entry.Account != string(accountHold) && entry.Account != string(accountDebt) {
					t.Errorf("the operation %s has an entry on the account %s, want those of the player only", view.Kind, entry.Account)
				}
			}
		}
	}
}

// paramPattern is a parameter of a query of sqlc.
var paramPattern = regexp.MustCompile(`sqlc\.n?arg\((\w+)\)`)

// queryOf returns a queries.sql query by its name, its parameters numbered
// in order of first use as sqlc numbers them, and args' values in that
// order, by parameter name.
func queryOf(t *testing.T, name string, args map[string]any) (string, []any) {
	t.Helper()
	data, err := os.ReadFile(queriesFile)
	if err != nil {
		t.Fatal(err)
	}
	query, found := splitQueries(string(data))[name]
	if !found {
		t.Fatalf("queries.sql has no query %s", name)
	}
	numbers := map[string]int{}
	var values []any
	numbered := paramPattern.ReplaceAllStringFunc(query, func(param string) string {
		name := paramPattern.FindStringSubmatch(param)[1]
		if _, seen := numbers[name]; !seen {
			value, given := args[name]
			if !given {
				t.Fatalf("the query has the parameter %s, which the test gives no value", name)
			}
			numbers[name] = len(numbers) + 1
			values = append(values, value)
		}
		return fmt.Sprintf("$%d", numbers[name])
	})
	return numbered, values
}

// entriesRead runs the query under EXPLAIN ANALYZE and returns how many rows
// of wallet.ledger_entries and wallet.ledger_tx its plan read, over every
// loop of every node that reads them, and how many rows it answered.
func entriesRead(ctx context.Context, t *testing.T, pool *pgxpool.Pool, query string, args ...any) (read, answered float64) {
	t.Helper()
	var plan []struct {
		Plan json.RawMessage `json:"Plan"`
	}
	var raw []byte
	if err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+query, args...).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &plan); err != nil || len(plan) != 1 {
		t.Fatalf("the plan %s: %v", raw, err)
	}
	type node struct {
		Relation string  `json:"Relation Name"`
		Rows     float64 `json:"Actual Rows"`
		Removed  float64 `json:"Rows Removed by Filter"`
		Loops    float64 `json:"Actual Loops"`
		Plans    []node  `json:"Plans"`
	}
	var root node
	if err := json.Unmarshal(plan[0].Plan, &root); err != nil {
		t.Fatal(err)
	}
	var walk func(n node)
	walk = func(n node) {
		if n.Relation == "ledger_entries" || n.Relation == "ledger_tx" {
			// A row the filter of a scan removed was read all the same.
			read += (n.Rows + n.Removed) * n.Loops
		}
		for _, child := range n.Plans {
			walk(child)
		}
	}
	walk(root)
	return read, root.Rows
}

// A page of a long-standing player's operations reads each account's
// entries from their index up to the page size, not the whole history:
// 3000 operations on two accounts, then 5000 of another player in the
// brand, and a page of 21. It
// reads at most 2 × 21 entries and 21 operations, the first page and the
// one after it alike. The query the listing replaced, which sorts the
// history of the player or walks the operations of the brand backwards,
// reads thousands, and the same measure says so: it is a measure that can
// fail. The pages are the newest operations of the player, in order, none
// twice.
func TestListOperations_readsOnlyThePage(t *testing.T) {
	ctx := testContext(t)
	pool := newDatabase(ctx, t, 2)
	brand, player := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	deposit(ctx, t, pool, ids.BrandID{UUID: brand}, ids.PlayerID{UUID: player}, "1")
	var cash, hold, house int64
	err := pool.QueryRow(ctx, `
		SELECT (SELECT id FROM wallet.accounts WHERE brand_id = $1 AND owner_id = $2 AND kind = 'cash'),
		       (SELECT id FROM wallet.accounts WHERE brand_id = $1 AND owner_id = $2 AND kind = 'hold'),
		       (SELECT id FROM wallet.accounts WHERE brand_id = $1 AND owner_id = $3 AND kind = 'house_deposits')`,
		brand, player, houseOwnerID).Scan(&cash, &hold, &house)
	if err != nil {
		t.Fatal(err)
	}
	// A long history at once: 2000 deposits on the cash and 1000 moves from
	// the cash to the hold, each an operation of two entries, the ids UUID v7
	// as the ledger makes them.
	_, err = pool.Exec(ctx, `
		WITH made AS (
		  INSERT INTO wallet.ledger_tx (id, idempotency_key, kind)
		  SELECT uuidv7(), 'history:' || g, CASE WHEN g % 3 = 0 THEN 'hold' ELSE 'deposit' END
		  FROM generate_series(1, 3000) AS g
		  RETURNING id, kind
		)
		INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
		SELECT made.id, CASE WHEN made.kind = 'hold' THEN side.held ELSE side.deposited END, side.amount
		FROM made
		CROSS JOIN (VALUES ($1::bigint, $2::bigint, -1::numeric), ($3::bigint, $4::bigint, 1::numeric)) AS side (deposited, held, amount)`,
		house, cash, cash, hold)
	if err != nil {
		t.Fatal(err)
	}
	other := uuid.Must(uuid.NewV7())
	deposit(ctx, t, pool, ids.BrandID{UUID: brand}, ids.PlayerID{UUID: other}, "1")
	_, err = pool.Exec(ctx, `
		WITH made AS (
		  INSERT INTO wallet.ledger_tx (id, idempotency_key, kind)
		  SELECT uuidv7(), 'other:' || g, 'deposit' FROM generate_series(1, 5000) AS g
		  RETURNING id
		)
		INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
		SELECT made.id, side.account, side.amount
		FROM made
		CROSS JOIN (VALUES ($1::bigint, -1::numeric),
		                   ((SELECT id FROM wallet.accounts WHERE brand_id = $2 AND owner_id = $3 AND kind = 'cash'), 1::numeric)) AS side (account, amount)`,
		house, brand, other)
	if err != nil {
		t.Fatal(err)
	}
	// What autovacuum does to a table of appended rows: the statistics, and
	// the map of the pages whose rows every transaction sees.
	if _, err := pool.Exec(ctx, `VACUUM (ANALYZE) wallet.ledger_entries, wallet.ledger_tx, wallet.accounts`); err != nil {
		t.Fatal(err)
	}

	const page = 21
	after := uuid.Max
	pageOf := func(after uuid.UUID) (string, []any) {
		return queryOf(t, "ListPlayerOperations", map[string]any{"after_id": after, "page_size": page, "brand_id": brand, "owner_id": player})
	}
	var listed []uuid.UUID
	for round := range 2 {
		listing, args := pageOf(after)
		read, answered := entriesRead(ctx, t, pool, listing, args...)
		if answered != page {
			t.Fatalf("page %d answered %v operations, want %d", round+1, answered, page)
		}
		if read > 3*page {
			t.Errorf("page %d read %v rows of the entries and the operations, want %d at most: the page reads the history instead of the index", round+1, read, 3*page)
		}
		t.Logf("page %d read %v rows of the entries and the operations", round+1, read)
		views, err := Operations(ctx, pool, OperationsParams{
			BrandID: ids.BrandID{UUID: brand}, PlayerID: ids.PlayerID{UUID: player}, After: ids.OperationID{UUID: after}, Limit: page,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, view := range views {
			listed = append(listed, view.ID.UUID)
		}
		after = views[len(views)-1].ID.UUID
	}

	// The plan itself, for whoever reads the log of the test with -v.
	var plan []string
	listing, args := pageOf(uuid.Max)
	planRows, err := pool.Query(ctx, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "+listing, args...)
	if err != nil {
		t.Fatal(err)
	}
	for planRows.Next() {
		var line string
		if err := planRows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	if planRows.Err() != nil {
		t.Fatal(planRows.Err())
	}
	t.Logf("the plan of a page:\n%s", strings.Join(plan, "\n"))

	var want []uuid.UUID
	rows, err := pool.Query(ctx, `
		SELECT DISTINCT e.tx_id FROM wallet.ledger_entries AS e
		WHERE e.account_id IN ($1, $2) ORDER BY e.tx_id DESC LIMIT $3`, cash, hold, 2*page)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		want = append(want, id)
	}
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	if fmt.Sprint(listed) != fmt.Sprint(want) {
		t.Errorf("the two pages list %d operations, want the newest %d of the player in order", len(listed), len(want))
	}

	sorted := `
		SELECT DISTINCT t.id, t.kind, t.bet_id, t.idempotency_key, t.created_at
		FROM wallet.accounts AS a
		JOIN wallet.ledger_entries AS e ON e.account_id = a.id
		JOIN wallet.ledger_tx AS t ON t.id = e.tx_id
		WHERE a.brand_id = $1 AND a.owner_id = $2 AND t.id < $3
		ORDER BY t.id DESC
		LIMIT $4`
	read, _ := entriesRead(ctx, t, pool, sorted, brand, player, uuid.Max, page)
	if read < 3000 {
		t.Errorf("the query the listing replaced read %v rows, want 3000 or more: the measure cannot tell the two apart", read)
	}
	t.Logf("the query the listing replaced read %v rows", read)
}

// operationKinds reads the kinds of operation the ledger declares in
// ledger.go: the constants of the type operationKind, by their values.
func operationKinds(t *testing.T) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "ledger.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, decl := range file.Decls {
		general, ok := decl.(*ast.GenDecl)
		if !ok || general.Tok != token.CONST {
			continue
		}
		for _, spec := range general.Specs {
			value := spec.(*ast.ValueSpec)
			if ident, ok := value.Type.(*ast.Ident); !ok || ident.Name != "operationKind" {
				continue
			}
			for _, v := range value.Values {
				literal, err := strconv.Unquote(v.(*ast.BasicLit).Value)
				if err != nil {
					t.Fatal(err)
				}
				kinds = append(kinds, literal)
			}
		}
	}
	return kinds
}

// A player's page (ListPlayerOperations) takes the newest entries of each
// of the player's accounts and counts an operation once: it holds as long
// as an operation writes at most one entry on each player account. Every operation of the ledger is made here, each
// way it moves money (a win, a loss, a release, a resettlement up, down and
// into the debt, a void, a settlement by hand first and again), and none
// writes two entries on one account of the player. Every kind of operation
// ledger.go declares has to be among them: a new operation fails this test
// until it is made here too, so that it cannot break the page in silence.
func TestOperations_oneEntryPerAccount(t *testing.T) {
	ctx := testContext(t)
	pool := newDatabase(ctx, t, 2)
	brand, player := ids.BrandID{UUID: uuid.Must(uuid.NewV7())}, ids.PlayerID{UUID: uuid.Must(uuid.NewV7())}
	amount := func(s string) money.Amount { return mustParse(t, s) }
	run := func(what string, do func(tx pgx.Tx) error) {
		t.Helper()
		if err := pgx.BeginFunc(ctx, pool, do); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	inUSD := func(s string) money.Money { return usd(t, s) }
	hold := func(bet uuid.UUID, stake string) {
		t.Helper()
		run("hold", func(tx pgx.Tx) error {
			_, err := Reserve(ctx, tx, ReserveParams{BrandID: brand, PlayerID: player, Stake: inUSD(stake), BetID: ids.BetID{UUID: bet}})
			return err
		})
	}
	resettle := func(bet uuid.UUID, version int64, payout string) {
		t.Helper()
		run("resettlement", func(tx pgx.Tx) error {
			_, err := Resettle(ctx, tx, ResettleParams{BrandID: brand, PlayerID: player, Payout: inUSD(payout), BetID: ids.BetID{UUID: bet}, ResultVersion: version})
			return err
		})
	}
	deposit(ctx, t, pool, brand, player, "100")

	lost, won, released, byHand, byHandAgain, inDebt := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	hold(lost, "10")
	run("loss", func(tx pgx.Tx) error {
		_, err := Lose(ctx, tx, LoseParams{BrandID: brand, PlayerID: player, Stake: inUSD("10"), BetID: ids.BetID{UUID: lost}, ResultVersion: 1})
		return err
	})
	resettle(lost, 2, "25")
	resettle(lost, 3, "0")
	hold(won, "10")
	run("win", func(tx pgx.Tx) error {
		_, err := Win(ctx, tx, WinParams{BrandID: brand, PlayerID: player, Stake: inUSD("10"), Payout: amount("25"), BetID: ids.BetID{UUID: won}, ResultVersion: 1})
		return err
	})
	run("void", func(tx pgx.Tx) error {
		_, err := Void(ctx, tx, VoidParams{BrandID: brand, PlayerID: player, Currency: mustCurrency(t, "USD"), BetID: ids.BetID{UUID: won}})
		return err
	})
	hold(released, "5")
	run("release", func(tx pgx.Tx) error {
		_, err := Release(ctx, tx, ReleaseParams{BrandID: brand, PlayerID: player, Stake: inUSD("5"), BetID: ids.BetID{UUID: released}})
		return err
	})
	hold(byHand, "10")
	run("settlement by hand", func(tx pgx.Tx) error {
		_, err := SettleManually(ctx, tx, ManualParams{BrandID: brand, PlayerID: player, Stake: inUSD("10"), Payout: amount("20"), BetID: ids.BetID{UUID: byHand}})
		return err
	})
	hold(byHandAgain, "10")
	run("loss before the hand", func(tx pgx.Tx) error {
		_, err := Lose(ctx, tx, LoseParams{BrandID: brand, PlayerID: player, Stake: inUSD("10"), BetID: ids.BetID{UUID: byHandAgain}, ResultVersion: 1})
		return err
	})
	run("settlement by hand of a settled bet", func(tx pgx.Tx) error {
		_, err := SettleManually(ctx, tx, ManualParams{BrandID: brand, PlayerID: player, Stake: inUSD("10"), Payout: amount("30"), BetID: ids.BetID{UUID: byHandAgain}, Settled: true})
		return err
	})
	// A win of 200, then holds that leave 20 on the cash, then the win taken
	// back: 20 from the cash and 180 into the debt, in one operation.
	hold(inDebt, "10")
	run("win into the debt", func(tx pgx.Tx) error {
		_, err := Win(ctx, tx, WinParams{BrandID: brand, PlayerID: player, Stake: inUSD("10"), Payout: amount("200"), BetID: ids.BetID{UUID: inDebt}, ResultVersion: 1})
		return err
	})
	var cash money.Amount
	if err := pool.QueryRow(ctx, `SELECT balance FROM wallet.accounts WHERE brand_id = $1 AND owner_id = $2 AND kind = 'cash'`, brand.UUID, player.UUID).Scan(&cash); err != nil {
		t.Fatal(err)
	}
	hold(uuid.Must(uuid.NewV7()), cash.Sub(amount("20")).String())
	resettle(inDebt, 2, "0")
	var debt money.Amount
	if err := pool.QueryRow(ctx, `SELECT balance FROM wallet.accounts WHERE brand_id = $1 AND owner_id = $2 AND kind = 'debt'`, brand.UUID, player.UUID).Scan(&debt); err != nil {
		t.Fatalf("the player has no debt after the win was taken back: %v", err)
	}
	if debt.Cmp(amount("-180")) != 0 {
		t.Fatalf("the debt is %s, want -180: the resettlement did not take from the cash and the debt both", debt)
	}

	rows, err := pool.Query(ctx, `
		SELECT t.kind || ' ' || a.kind || ' ' || count(*)
		FROM wallet.ledger_entries AS e
		JOIN wallet.ledger_tx AS t ON t.id = e.tx_id
		JOIN wallet.accounts AS a ON a.id = e.account_id
		WHERE a.owner_id = $1
		GROUP BY t.id, t.kind, a.kind
		HAVING count(*) > 1`, player.UUID)
	if err != nil {
		t.Fatal(err)
	}
	twice, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if len(twice) != 0 {
		t.Errorf("operations wrote two entries or more on one account of the player: %v; the page of the entries of a player counts on one at the most", twice)
	}

	rows, err = pool.Query(ctx, `SELECT DISTINCT kind FROM wallet.ledger_tx`)
	if err != nil {
		t.Fatal(err)
	}
	made, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range operationKinds(t) {
		if !slices.Contains(made, kind) {
			t.Errorf("the operation %s of ledger.go is not made here: its entries are not checked against the page", kind)
		}
	}
}
