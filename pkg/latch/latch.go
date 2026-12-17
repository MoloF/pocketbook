// Package latch keeps an entity's status as a projection of its latches: a
// latch is a timestamp column set once and never cleared, and the status
// follows from the set latches by priority instead of being overwritten.
//
// Status derives the status; Transition sets a latch with a conditional
// update, so a repeated or late transition changes nothing. The service
// names its latches, their priorities and its table; the package owns no
// table and no schema.
//
// Shared package (MEC-PACKAGES, MEC-BET-STATUS).
package latch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Latch is a latch as Status reads it: when it was set, nil while unset,
// and the status it means once set.
type Latch[S any] struct {
	At     *time.Time
	Status S
}

// When pairs a latch with the status it means.
func When[S any](at *time.Time, status S) Latch[S] {
	return Latch[S]{At: at, Status: status}
}

// Status returns the status of the first set latch in argument order, so
// an earlier latch wins over the later ones. With none set it returns base.
func Status[S any](base S, latches ...Latch[S]) S {
	for _, latch := range latches {
		if latch.At != nil {
			return latch.Status
		}
	}
	return base
}

// DB is what a transition runs on: a transaction, a connection or a pool.
type DB interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// Transition sets a row's latch together with the status column, which the
// table keeps as a projection for its indexes and reports.
//
// The update applies only while neither the latch nor any of its blockers
// is set, so a repeated transition, or one an earlier transition ruled out,
// changes no row. That is an answer, not an error: the caller stops there
// and writes no event.
type Transition struct {
	// Table is schema-qualified: "bet.bets".
	Table string
	// Key is the column the row is found by.
	Key string
	// Latch is the column the transition sets.
	Latch string
	// StatusColumn holds the projected status; Status is the value the
	// latch means once set.
	StatusColumn string
	Status       string
	// Blockers are the latches that forbid the transition once they are set.
	Blockers []string
}

// Apply makes the transition for the row keyed by id, stamped with the
// database's now(). applied is false when the latch or a blocker was
// already set, and then no row changed.
func (t Transition) Apply(ctx context.Context, db DB, id any) (applied bool, err error) {
	statement, err := t.statement()
	if err != nil {
		return false, err
	}
	tag, err := db.Exec(ctx, statement, id, t.Status)
	if err != nil {
		return false, fmt.Errorf("latch: set %s of %s: %w", t.Latch, t.Table, err)
	}
	switch tag.RowsAffected() {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		// The key is not a key: the transition would latch several rows at
		// once. The caller rolls back.
		return false, fmt.Errorf("latch: set %s of %s: %d rows changed, want at most 1", t.Latch, t.Table, tag.RowsAffected())
	}
}

// statement builds the conditional update. The names come from the
// service's code and are quoted anyway.
func (t Transition) statement() (string, error) {
	if t.Table == "" || t.Key == "" || t.Latch == "" || t.StatusColumn == "" || t.Status == "" {
		return "", errors.New("latch: a transition names its table, key, latch, status column and status")
	}
	conditions := []string{quote(t.Key) + " = $1", quote(t.Latch) + " IS NULL"}
	for _, blocker := range t.Blockers {
		conditions = append(conditions, quote(blocker)+" IS NULL")
	}
	table := pgx.Identifier(strings.Split(t.Table, ".")).Sanitize()
	return fmt.Sprintf("UPDATE %s SET %s = now(), %s = $2 WHERE %s",
		table, quote(t.Latch), quote(t.StatusColumn), strings.Join(conditions, " AND ")), nil
}

func quote(column string) string {
	return pgx.Identifier{column}.Sanitize()
}
