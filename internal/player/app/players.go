// Package app runs player-service's operations, one method each. An
// operation that writes more than one statement is one transaction
// (pgx.BeginFunc) over the store and the outbox, with PlayerUpdated written
// beside a change other services know. Personal fields are sealed before a
// connection is taken and opened after it is given back. It is the scenario
// layer: the transport hands it read requests, and the rules come from
// profile.
package app

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// Config is what the operations run by.
type Config struct {
	// Topic is where PlayerUpdated goes.
	Topic string
	// Currencies are those a player may register in.
	Currencies []money.Currency
	// MaxInFlight is how many operations work on the database at once.
	MaxInFlight int
	// SignupTTL is how long an unfinished registration holds its email.
	SignupTTL time.Duration
}

// Players runs the operations of PlayerService on the service's pool.
type Players struct {
	cfg  Config
	pool *pgxpool.Pool
	keys *pii.Keys
	// turns hold the operations that may work on the database at once, one
	// connection each. One above them waits here, within its deadline, and
	// not in the pool, which the outbox's relay and a scrape of /metrics
	// share.
	turns kafkax.Turns

	// open opens a sealed field. A test wraps it to count the decryptions,
	// so every field is opened through it and pii.Open is named nowhere
	// else.
	open func(dataKey []byte, playerID, field string, sealed []byte) ([]byte, error)
	// beforeAccess, when set, runs just before a player's journal row for
	// reading its own profile is written: a test makes that write fail
	// there. Nil in the service.
	beforeAccess func(ctx context.Context) error
}

// NewPlayers returns the operations on the service's pool, sealing with the
// keys.
func NewPlayers(cfg Config, pool *pgxpool.Pool, keys *pii.Keys) *Players {
	return &Players{
		cfg:   cfg,
		pool:  pool,
		keys:  keys,
		turns: kafkax.NewTurns(cfg.MaxInFlight),
		open:  pii.Open,
	}
}

// Config returns the configuration the operations run by, which the
// transport reads requests against.
func (p *Players) Config() Config {
	return p.cfg
}

// inTx runs fn in one transaction, on a turn.
func (p *Players) inTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return p.turns.Run(ctx, func() error {
		return pgx.BeginFunc(ctx, p.pool, fn)
	})
}

// ErrInternal marks a failure of the service itself rather than of its
// database: a key that does not open, a random source that fails.
var ErrInternal = errors.New("player-service failed")

// internalError is a failure of the service itself. Its text is the cause's
// alone: the transport sends it, and it names a step, never a value.
type internalError struct{ cause error }

func (e internalError) Error() string   { return e.cause.Error() }
func (e internalError) Unwrap() []error { return []error{ErrInternal, e.cause} }

func internal(err error) error {
	return internalError{cause: err}
}

// traceID is the call's trace, for the journal; empty without one.
func traceID(ctx context.Context) string {
	if span := trace.SpanContextFromContext(ctx); span.HasTraceID() {
		return span.TraceID().String()
	}
	return ""
}
