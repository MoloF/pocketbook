// Package idemtest is the contract of package idem written as tests. A
// service that uses the keys runs it against its own database: the one built
// by its whole history of migrations, under its own role. What passes here
// is then known to hold in the schema of that service and not only in the
// one the package was written against.
//
// Only tests import it.
package idemtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/idem"
)

// testTimeout is the deadline of the context every test of the set works
// under.
const testTimeout = 2 * time.Minute

// The work a request of the set does: one number, which counts the times
// the handler ran to its commit. The set creates the table itself, in the
// schema of the service, next to the keys.
const createState = `
	CREATE TABLE idemtest_state (applied int NOT NULL);
	INSERT INTO idemtest_state (applied) VALUES (0)`

// Run runs the set. newDatabase returns a pool, under the role of the
// service, to a database that no other test uses: one built by the whole
// history of the service and closed when its test ends. Every test of the
// set asks for one.
func Run(t *testing.T, newDatabase func(t *testing.T) *pgxpool.Pool) {
	tests := []struct {
		name string
		run  func(t *testing.T, pool *pgxpool.Pool)
	}{
		{"the table is in the schema of the role", tableIsInPlace},
		{"a request sent again gets the first answer", repeatGetsTheFirstAnswer},
		{"the same key with another request is refused", anotherRequestIsRefused},
		{"fifty requests with one key at once run the handler once", requestsAtOnceRunOnce},
		{"a request waits for the key a bounded time", busyKeyWaitsBounded},
		{"the wait holds for the key alone", waitEndsWithTheKey},
		{"a request that rolled back left no key", rollbackLeavesNoKey},
		{"a key that cannot be stored is refused before the database", badKeyIsRefused},
		{"the cleanup deletes the keys past their time and no other", cleanupDeletesExpiredKeys},
		{"the database refuses a wrong row", databaseRefusesWrongRows},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.run(t, newDatabase(t))
		})
	}
}

func tableIsInPlace(t *testing.T, pool *pgxpool.Pool) {
	if err := idem.Check(testContext(t), pool); err != nil {
		t.Errorf("Check = %v, want nil on the migrated schema of the service", err)
	}
}

var (
	theKey     = idem.Key{Scope: "brand:player", Value: "key-1"}
	theRequest = idem.HashOf("stake", "10")
)

func repeatGetsTheFirstAnswer(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	keys := newKeys(t, idem.DefaultConfig())

	first, repeated, err := request(ctx, pool, keys, theKey, theRequest, nil)
	if err != nil || repeated || first != "answer 1" {
		t.Fatalf("the first request = %q, repeated %v, error %v; want its answer", first, repeated, err)
	}
	second, repeated, err := request(ctx, pool, keys, theKey, theRequest, nil)
	if err != nil || !repeated || second != first {
		t.Fatalf("the repeat = %q, repeated %v, error %v; want the first answer %q", second, repeated, err, first)
	}
	if got := applied(ctx, t, pool); got != 1 {
		t.Errorf("the handler ran %d times for one request sent twice, want 1", got)
	}
}

func anotherRequestIsRefused(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	keys := newKeys(t, idem.DefaultConfig())

	if _, _, err := request(ctx, pool, keys, theKey, theRequest, nil); err != nil {
		t.Fatal(err)
	}
	_, _, err := request(ctx, pool, keys, theKey, idem.HashOf("stake", "11"), nil)
	if !errors.Is(err, idem.ErrKeyReused) {
		t.Fatalf("another request with the key: error %v, want ErrKeyReused", err)
	}
	// The same key of another scope is another key.
	other := idem.Key{Scope: "brand:other-player", Value: theKey.Value}
	if _, repeated, err := request(ctx, pool, keys, other, idem.HashOf("stake", "11"), nil); err != nil || repeated {
		t.Fatalf("the key in another scope: repeated %v, error %v; want a new request", repeated, err)
	}
	if got := applied(ctx, t, pool); got != 2 {
		t.Errorf("the handler ran %d times, want 2: once a scope", got)
	}
}

func requestsAtOnceRunOnce(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	// A wait that the first request outlasts: every other one gets its
	// answer, none is sent away busy.
	keys := newKeys(t, idem.Config{TTL: time.Hour, Wait: 10 * time.Second})
	const requests = 50

	var (
		group   sync.WaitGroup
		mu      sync.Mutex
		answers = map[string]int{}
		news    int
		failed  []error
	)
	start := make(chan struct{})
	for range requests {
		group.Go(func() {
			<-start
			answer, repeated, err := request(ctx, pool, keys, theKey, theRequest, nil)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed = append(failed, err)
				return
			}
			answers[answer]++
			if !repeated {
				news++
			}
		})
	}
	close(start)
	group.Wait()

	if len(failed) > 0 {
		t.Fatalf("%d of %d requests failed, the first: %v", len(failed), requests, failed[0])
	}
	if news != 1 || len(answers) != 1 || answers["answer 1"] != requests {
		t.Errorf("answers %v, %d of them new; want one answer for all %d and one new", answers, news, requests)
	}
	if got := applied(ctx, t, pool); got != 1 {
		t.Errorf("the handler ran %d times for %d requests with one key, want 1", got, requests)
	}
}

func busyKeyWaitsBounded(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	const wait = 100 * time.Millisecond
	keys := newKeys(t, idem.Config{TTL: time.Hour, Wait: wait})

	// The first request has taken the key and is still running.
	first, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Rollback(ctx) }()
	if _, found, err := keys.Begin(ctx, first, theKey, theRequest); err != nil || found {
		t.Fatalf("the first request: found %v, error %v", found, err)
	}

	started := time.Now()
	_, _, err = request(ctx, pool, keys, theKey, theRequest, nil)
	took := time.Since(started)
	if !errors.Is(err, idem.ErrBusy) {
		t.Fatalf("a request while the first one runs: error %v, want ErrBusy", err)
	}
	if took < wait || took > wait+2*time.Second {
		t.Errorf("the request was sent away after %s, want after the wait of %s", took, wait)
	}

	// Once the first one has its answer, the try that follows gets it.
	if err := keys.Complete(ctx, first, theKey, []byte("answer of the first")); err != nil {
		t.Fatal(err)
	}
	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	answer, repeated, err := request(ctx, pool, keys, theKey, theRequest, nil)
	if err != nil || !repeated || answer != "answer of the first" {
		t.Errorf("the try after the first one = %q, repeated %v, error %v; want the answer of the first", answer, repeated, err)
	}
}

func waitEndsWithTheKey(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	keys := newKeys(t, idem.DefaultConfig())
	var before, during string
	if err := pool.QueryRow(ctx, "SHOW lock_timeout").Scan(&before); err != nil {
		t.Fatal(err)
	}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, _, err := keys.Begin(ctx, tx, theKey, theRequest); err != nil {
			return err
		}
		return tx.QueryRow(ctx, "SHOW lock_timeout").Scan(&during)
	})
	if err != nil {
		t.Fatal(err)
	}
	if during != before {
		t.Errorf("lock_timeout after the key = %q, want the one of the role, %q: the work of the request waits for its locks as usual", during, before)
	}
}

func rollbackLeavesNoKey(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	keys := newKeys(t, idem.DefaultConfig())
	failure := errors.New("the handler failed")

	if _, _, err := request(ctx, pool, keys, theKey, theRequest, failure); !errors.Is(err, failure) {
		t.Fatalf("a failed request: error %v, want the error of its handler", err)
	}
	if got := countKeys(ctx, t, pool); got != 0 {
		t.Fatalf("%d keys after a request that rolled back, want 0", got)
	}
	if _, repeated, err := request(ctx, pool, keys, theKey, theRequest, nil); err != nil || repeated {
		t.Fatalf("the request again: repeated %v, error %v; want it new", repeated, err)
	}
	if got := applied(ctx, t, pool); got != 1 {
		t.Errorf("the handler committed %d times, want 1", got)
	}
}

func badKeyIsRefused(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	keys := newKeys(t, idem.DefaultConfig())
	tests := []struct {
		name string
		key  idem.Key
	}{
		{"no scope", idem.Key{Value: "key"}},
		{"no key", idem.Key{Scope: "scope"}},
		{"a scope too long", idem.Key{Scope: strings.Repeat("s", 129), Value: "key"}},
		{"a key too long", idem.Key{Scope: "scope", Value: strings.Repeat("k", 256)}},
		{"a key that is not UTF-8", idem.Key{Scope: "scope", Value: "\xff"}},
		{"a key with a zero byte", idem.Key{Scope: "scope", Value: "a\x00b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				if _, _, err := keys.Begin(ctx, tx, tt.key, theRequest); err == nil {
					return errors.New("the key was taken, want it refused")
				}
				// The transaction is still usable.
				_, err := tx.Exec(ctx, "SELECT 1")
				return err
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	// The longest key and scope the table takes go in.
	longest := idem.Key{Scope: strings.Repeat("s", 128), Value: strings.Repeat("k", 255)}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, _, err := keys.Begin(ctx, tx, longest, theRequest)
		return err
	})
	if err != nil {
		t.Errorf("the longest key: %v", err)
	}
}

func cleanupDeletesExpiredKeys(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	short := newKeys(t, idem.Config{TTL: time.Millisecond, Wait: time.Second})
	long := newKeys(t, idem.DefaultConfig())

	for i := range 5 {
		if _, _, err := request(ctx, pool, short, idem.Key{Scope: "s", Value: fmt.Sprint("expired-", i)}, theRequest, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := request(ctx, pool, long, theKey, theRequest, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)

	deleted, err := idem.Cleanup(ctx, pool, 2)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 5 {
		t.Errorf("Cleanup deleted %d keys, want the 5 past their time, in batches of 2", deleted)
	}
	if got := countKeys(ctx, t, pool); got != 1 {
		t.Errorf("%d keys left, want the 1 still in its time", got)
	}
	// A key deleted by the cleanup is new again.
	if _, repeated, err := request(ctx, pool, long, idem.Key{Scope: "s", Value: "expired-0"}, theRequest, nil); err != nil || repeated {
		t.Errorf("a key after the cleanup: repeated %v, error %v; want it new", repeated, err)
	}
}

func databaseRefusesWrongRows(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	const insert = `INSERT INTO idempotency_keys (scope, key, request_hash, response, completed_at, created_at, expires_at) VALUES `
	const hash = `'\x` + "0000000000000000000000000000000000000000000000000000000000000000" + `'::bytea`
	if _, err := pool.Exec(ctx, insert+`('s', 'k', `+hash+`, 'a', now(), now(), now() + interval '1 hour')`); err != nil {
		t.Fatalf("a right row: %v", err)
	}
	tests := []struct {
		name   string
		values string
		code   string
	}{
		{"the same key a second time", `('s', 'k', ` + hash + `, 'b', now(), now(), now() + interval '1 hour')`, "23505"},
		{"an answer without its moment", `('s', 'k2', ` + hash + `, 'a', NULL, now(), now() + interval '1 hour')`, "23514"},
		{"a moment without its answer", `('s', 'k3', ` + hash + `, NULL, now(), now(), now() + interval '1 hour')`, "23514"},
		{"a hash that is not 32 bytes", `('s', 'k4', '\x00'::bytea, NULL, NULL, now(), now() + interval '1 hour')`, "23514"},
		{"an empty scope", `('', 'k5', ` + hash + `, NULL, NULL, now(), now() + interval '1 hour')`, "23514"},
		{"an empty key", `('s', '', ` + hash + `, NULL, NULL, now(), now() + interval '1 hour')`, "23514"},
		{"a key longer than 255 bytes", `('s', repeat('k', 256), ` + hash + `, NULL, NULL, now(), now() + interval '1 hour')`, "23514"},
		{"a scope longer than 128 bytes", `(repeat('s', 129), 'k6', ` + hash + `, NULL, NULL, now(), now() + interval '1 hour')`, "23514"},
		{"a key that runs out before it was made", `('s', 'k7', ` + hash + `, NULL, NULL, now(), now())`, "23514"},
		{"an answer earlier than its key", `('s', 'k8', ` + hash + `, 'a', now() - interval '1 second', now(), now() + interval '1 hour')`, "23514"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pool.Exec(ctx, insert+tt.values)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != tt.code {
				t.Errorf("insert = %v, want the database to refuse it with %s", err, tt.code)
			}
		})
	}
}

// request runs one request in a transaction of its own: Run, with a
// handler that adds one to the state and answers "answer N", N the new
// value, or fails with fail when it is set.
func request(ctx context.Context, pool *pgxpool.Pool, keys *idem.Keys, key idem.Key, hash idem.Hash, fail error) (answer string, repeated bool, err error) {
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		response, found, err := keys.Run(ctx, tx, key, hash, func(ctx context.Context) ([]byte, error) {
			if fail != nil {
				return nil, fail
			}
			var n int
			if err := tx.QueryRow(ctx, `UPDATE idemtest_state SET applied = applied + 1 RETURNING applied`).Scan(&n); err != nil {
				return nil, err
			}
			return fmt.Appendf(nil, "answer %d", n), nil
		})
		answer, repeated = string(response), found
		return err
	})
	return answer, repeated, err
}

func newKeys(t *testing.T, cfg idem.Config) *idem.Keys {
	t.Helper()
	keys, err := idem.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

func prepareState(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, createState); err != nil {
		t.Fatalf("create the state of the handler: %v", err)
	}
}

func applied(ctx context.Context, t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT applied FROM idemtest_state`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func countKeys(ctx context.Context, t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM idempotency_keys`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}
