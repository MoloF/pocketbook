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
	"github.com/MoloF/pocketbook/pkg/pgcheck"
)

// Migrations is the history `make migrate` applies, embedded for a program
// that runs without the source tree.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Column limits, in bytes.
const (
	maxScopeLength = 128
	maxKeyLength   = 255
)

var (
	// ErrKeyReused means the client sent the key before with another
	// request. Nothing is stored for the second one.
	ErrKeyReused = errors.New("idem: the key was used for another request")
	// ErrBusy means a request with the key is still running. The caller's
	// transaction is aborted and must be rolled back.
	ErrBusy = errors.New("idem: a request with the key is still running")
)

// Config configures a service's keys.
type Config struct {
	// TTL is how long a key is kept after its request. Cleanup then
	// deletes it, and the same key is new again.
	TTL time.Duration
	// Wait is the longest a request waits for another request's
	// transaction holding the same key before it gets ErrBusy.
	Wait time.Duration
}

// DefaultConfig returns the values a service starts with.
func DefaultConfig() Config {
	return Config{TTL: 24 * time.Hour, Wait: 100 * time.Millisecond}
}

// Validate checks the rules the field types cannot express.
func (c Config) Validate() error {
	switch {
	case c.TTL <= 0:
		return errors.New("idempotency key TTL: must be positive")
	// SET lock_timeout takes whole milliseconds, and zero means no limit.
	case c.Wait < time.Millisecond:
		return errors.New("idempotency key wait: must be at least 1ms")
	}
	return nil
}

// Key is an idempotency key.
type Key struct {
	// Scope says whose key it is, such as "<brand_id>:<player_id>": 1 to
	// 128 bytes.
	Scope string
	// Value is the client's key: 1 to 255 bytes.
	Value string
}

// Validate checks that the table can store the key: one it cannot would
// fail the insert, and with it the caller's transaction.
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

// Hash tells a request from another one sent with the same key.
type Hash [sha256.Size]byte

// HashOf hashes a request given as its fields, in an order the caller
// keeps. Each field is prefixed with its length, so ("ab", "c") and
// ("a", "bc") are two requests.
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

// Keys are a service's idempotency keys.
type Keys struct {
	cfg     Config
	queries *idemdb.Queries
}

// New returns a service's keys.
func New(cfg Config) (*Keys, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Keys{cfg: cfg, queries: idemdb.New()}, nil
}

// Begin takes the key in tx, the request's transaction, as its first
// statement. With found false the key is new and now stored: the caller
// does the request's work and calls Complete in the same transaction. With
// found true the request was answered before: stored is that answer, and
// the caller does nothing else.
//
// ErrKeyReused leaves tx usable; ErrBusy and any other error leave it to be
// rolled back.
func (k *Keys) Begin(ctx context.Context, tx pgx.Tx, key Key, hash Hash) (stored []byte, found bool, err error) {
	if err := key.Validate(); err != nil {
		return nil, false, err
	}

	// The wait covers the key's insert alone: the request's work takes its
	// row locks in its own order and waits for them like any transaction.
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

	// The insert waited for the key's transaction, which has committed; the
	// statement below sees what it wrote.
	row, err := k.queries.FindKey(ctx, tx, idemdb.FindKeyParams{Scope: key.Scope, Key: key.Value})
	if errors.Is(err, pgx.ErrNoRows) {
		// The cleanup deleted the expired key between the two statements;
		// the client may try again.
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

// Complete stores the request's answer under its key, in the transaction
// Begin took the key in.
func (k *Keys) Complete(ctx context.Context, tx pgx.Tx, key Key, response []byte) error {
	if response == nil {
		// NULL marks a request in progress.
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

// Run wraps a request's handler: it takes the key, runs handle when the
// request is new and stores what handle answers, all in tx, which the
// caller commits or rolls back.
//
// repeated is true when the answer was stored by an earlier request with
// the key and handle did not run. handle's error is returned as is and
// nothing is stored: the caller rolls back.
func (k *Keys) Run(
	ctx context.Context, tx pgx.Tx, key Key, hash Hash, handle func(ctx context.Context) ([]byte, error),
) (response []byte, repeated bool, err error) {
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

// Cleanup deletes expired keys, a batch per statement, until a batch comes
// back short, and returns how many it deleted. db is a pool or a
// connection.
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

// isLockTimeout reports whether err ended a wait under lock_timeout.
func isLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

// relations are the table, its primary key, which lets a key in once, and
// the cleanup's index.
var relations = []string{"idempotency_keys", "idempotency_keys_pkey", "idempotency_keys_expires_at_idx"}

// Check reports whether the package's table lies where its queries look: in
// the schema of db's role, which must not be public. A service calls it
// before it starts and does not start on an error, which names what is
// missing. db is a pool or a connection.
func Check(ctx context.Context, db idemdb.DBTX) error {
	return pgcheck.Relations(ctx, db, "idem", relations)
}
