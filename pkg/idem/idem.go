// Package idem keeps the idempotency keys of an API (MEC-IDEMPOTENCY): a
// request sent again with the same key gets the answer of the first one,
// and does nothing a second time.
//
// A key is stored with the hash of the request it came with and, once the
// request is answered, with the answer. The key, the work of the request and
// the answer are written by one transaction, the one of the request: after a
// failure there is neither a key without its work nor work without its key.
// A refusal by a rule of the service is an answer and is stored; an error is
// not, and the transaction rolls back with the key.
//
// # What a request with a key that is taken gets
//
//   - The same request, answered already: the stored answer.
//   - Another request, one with another hash: ErrKeyReused.
//   - A request while the first one with the key is still running: the
//     insert of the key waits for the transaction of the first one, at most
//     the wait of the Config, and then ErrBusy. The caller rolls back and
//     tells the client to try again; the try that comes after the first one
//     has committed gets its answer.
//
// # The table
//
// The table comes with the migrations of the package, in migrations/, which
// `make migrate` applies as a history of their own in the schema of the
// service. Neither the migrations nor the queries name a schema: the table
// is found by the search path of the role the service connects under, which
// the stand sets. Check tells at the start of a service whether it is
// there.
//
// The statements of the package run in the transaction of the caller or
// stand alone. The wait for a key is set with SET LOCAL, which ends with the
// transaction: nothing is kept in a session, and the package works through a
// connection pooler in transaction mode.
package idem

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MoloF/pocketbook/pkg/idem/idemdb"
)

// Migrations are the files of migrations/: the history `make migrate`
// applies from that directory, carried in the binary for a program that has
// to apply it without the source tree.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// The lengths the table takes, in bytes.
const (
	maxScopeLength = 128
	maxKeyLength   = 255
)

var (
	// ErrKeyReused means that the key was sent before with another request:
	// the client used one key for two requests. Nothing is stored for the
	// second one.
	ErrKeyReused = errors.New("idem: the key was used for another request")
	// ErrBusy means that a request with the key is still running. The
	// transaction of the caller is aborted and has to be rolled back.
	ErrBusy = errors.New("idem: a request with the key is still running")
)

// Config is the configuration of the keys of a service.
type Config struct {
	// TTL is how long a key is kept after its request. A key past it is
	// deleted by Cleanup, and the same key is then new again.
	TTL time.Duration
	// Wait is the longest a request waits for the transaction of another
	// request with the same key before it gets ErrBusy.
	Wait time.Duration
}

// DefaultConfig returns the values a service starts with.
func DefaultConfig() Config {
	return Config{TTL: 24 * time.Hour, Wait: 100 * time.Millisecond}
}

// Validate checks the rules a value has to hold beyond having the type of
// its field.
func (c Config) Validate() error {
	switch {
	case c.TTL <= 0:
		return errors.New("idempotency key TTL: must be positive")
	// SET lock_timeout takes whole milliseconds, and zero would mean no
	// limit at all.
	case c.Wait < time.Millisecond:
		return errors.New("idempotency key wait: must be at least 1ms")
	}
	return nil
}

// Key is one idempotency key.
type Key struct {
	// Scope is whose key it is, such as "<brand_id>:<player_id>": 1 to 128
	// bytes.
	Scope string
	// Value is the key the client sent: 1 to 255 bytes.
	Value string
}

// Validate checks that the table can store the key. A key it could not
// store would fail the insert, and with it the transaction of the caller.
func (k Key) Validate() error {
	switch {
	case k.Scope == "" || len(k.Scope) > maxScopeLength:
		return fmt.Errorf("idem: the scope must be 1 to %d bytes long", maxScopeLength)
	case k.Value == "" || len(k.Value) > maxKeyLength:
		return fmt.Errorf("idem: the key must be 1 to %d bytes long", maxKeyLength)
	case !storable(k.Scope) || !storable(k.Value):
		return errors.New("idem: the key is not text the database can store")
	}
	return nil
}

// storable reports whether PostgreSQL takes the string as text: valid UTF-8
// without a zero byte.
func storable(s string) bool {
	return utf8.ValidString(s) && !strings.Contains(s, "\x00")
}

// Hash is the hash of a request: what tells the same request from another
// one sent with the same key.
type Hash [sha256.Size]byte

// HashOf returns the hash of a request given as its fields, in an order the
// caller keeps. Every field is written with its length before it, so that
// ("ab", "c") and ("a", "bc") are two requests.
func HashOf(fields ...string) Hash {
	digest := sha256.New()
	for _, field := range fields {
		digest.Write(binary.AppendUvarint(nil, uint64(len(field))))
		digest.Write([]byte(field))
	}
	var hash Hash
	copy(hash[:], digest.Sum(nil))
	return hash
}

// Keys are the idempotency keys of a service.
type Keys struct {
	cfg     Config
	queries *idemdb.Queries
}

// New returns the keys of a service.
func New(cfg Config) (*Keys, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Keys{cfg: cfg, queries: idemdb.New()}, nil
}

// Begin takes the key in tx, the transaction of the request, as its first
// statement. found is false when the key is new: it is stored now, and the
// caller does the work of the request and then calls Complete in the same
// transaction. found is true when the request was answered before: stored
// is its answer, and the caller does nothing else.
//
// ErrKeyReused leaves tx usable; ErrBusy and any other error leave it to be
// rolled back.
func (k *Keys) Begin(ctx context.Context, tx pgx.Tx, key Key, hash Hash) (stored []byte, found bool, err error) {
	if err := key.Validate(); err != nil {
		return nil, false, err
	}

	// The wait holds for the insert of the key alone: the work of the
	// request that follows takes its row locks in its own order and waits
	// for them as every other transaction does.
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", k.cfg.Wait.Milliseconds())); err != nil {
		return nil, false, fmt.Errorf("idem: set the wait for the key: %w", err)
	}
	inserted, err := k.queries.InsertKey(ctx, tx, idemdb.InsertKeyParams{
		Scope:       key.Scope,
		Key:         key.Value,
		RequestHash: hash[:],
		Ttl:         k.cfg.TTL,
	})
	if isLockTimeout(err) {
		return nil, false, ErrBusy
	}
	if err != nil {
		return nil, false, fmt.Errorf("idem: store the key: %w", err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout TO DEFAULT"); err != nil {
		return nil, false, fmt.Errorf("idem: end the wait for the key: %w", err)
	}
	if inserted == 1 {
		return nil, false, nil
	}

	// The key is taken by a transaction that has committed: the insert
	// waited for it. The statement below sees what it committed.
	row, err := k.queries.FindKey(ctx, tx, idemdb.FindKeyParams{Scope: key.Scope, Key: key.Value})
	if errors.Is(err, pgx.ErrNoRows) {
		// Deleted by the cleanup in the moment between the two
		// statements: the key had run out, and the client may try again.
		return nil, false, ErrBusy
	}
	if err != nil {
		return nil, false, fmt.Errorf("idem: read the key: %w", err)
	}
	if !slices.Equal(row.RequestHash, hash[:]) {
		return nil, false, ErrKeyReused
	}
	if row.Response == nil {
		return nil, false, errors.New("idem: the key was committed without its answer")
	}
	return row.Response, true, nil
}

// Complete stores the answer of the request under its key, in the
// transaction Begin took the key in.
func (k *Keys) Complete(ctx context.Context, tx pgx.Tx, key Key, response []byte) error {
	if response == nil {
		// NULL is how the table tells a request in progress.
		response = []byte{}
	}
	changed, err := k.queries.CompleteKey(ctx, tx, idemdb.CompleteKeyParams{Scope: key.Scope, Key: key.Value, Response: response})
	if err != nil {
		return fmt.Errorf("idem: store the answer: %w", err)
	}
	if changed != 1 {
		return fmt.Errorf("idem: the answer changed %d keys, want 1: the key was not taken by Begin in this transaction", changed)
	}
	return nil
}

// Run is the wrapper around the handler of a request: it takes the key,
// runs handle when the request is new and stores what handle answers. All
// of it happens in tx, which the caller commits or rolls back.
//
// repeated is true when the answer is the one stored by an earlier request
// with the key: handle did not run. An error of handle is returned as it is
// and nothing is stored: the caller rolls back.
func (k *Keys) Run(ctx context.Context, tx pgx.Tx, key Key, hash Hash, handle func(ctx context.Context) ([]byte, error)) (response []byte, repeated bool, err error) {
	stored, found, err := k.Begin(ctx, tx, key, hash)
	if err != nil || found {
		return stored, found, err
	}
	response, err = handle(ctx)
	if err != nil {
		return nil, false, err
	}
	if err := k.Complete(ctx, tx, key, response); err != nil {
		return nil, false, err
	}
	return response, false, nil
}

// Cleanup deletes the keys past their time, batch at a time, each batch a
// statement of its own, until a batch finds fewer. It returns how many it
// deleted. db is a pool or a connection.
func Cleanup(ctx context.Context, db idemdb.DBTX, batch int) (int64, error) {
	if batch < 1 {
		return 0, errors.New("idem: the cleanup batch must be at least 1")
	}
	queries := idemdb.New()
	var total int64
	for {
		deleted, err := queries.DeleteExpired(ctx, db, int32(batch))
		total += deleted
		if err != nil {
			return total, fmt.Errorf("idem: delete the keys past their time: %w", err)
		}
		if deleted < int64(batch) {
			return total, nil
		}
	}
}

// isLockTimeout reports whether err is the end of a wait under lock_timeout.
func isLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

// relations are the table of the package, the index of its primary key,
// which is what lets a key in once, and the index of the cleanup.
var relations = []string{"idempotency_keys", "idempotency_keys_pkey", "idempotency_keys_expires_at_idx"}

// Check tells whether the table of the package is where its queries look
// for it: in the schema of the role db connects under. A service calls it
// before it starts and does not start on an error; the error names what is
// missing. db is a pool or a connection.
func Check(ctx context.Context, db idemdb.DBTX) error {
	queries := idemdb.New()

	schema, err := queries.CurrentSchema(ctx, db)
	if err != nil {
		return fmt.Errorf("idem: find the schema of the role: %w", err)
	}
	switch schema {
	case "":
		return errors.New("idem: the search path of the role names no schema that exists")
	case "public":
		return errors.New("idem: the role works in the schema public, not in the schema of its service: the stand sets the search path of the role")
	}

	found, err := queries.FindRelations(ctx, db, relations)
	if err != nil {
		return fmt.Errorf("idem: look for the table in the schema %s: %w", schema, err)
	}
	var missing []string
	for _, name := range relations {
		if !slices.Contains(found, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("idem: the schema %s has no %s: the migrations of the package are not applied there (make migrate)",
			schema, strings.Join(missing, ", "))
	}
	return nil
}
