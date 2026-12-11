// Package latch keeps the status of an entity as a projection of its
// latches (MEC-BET-STATUS). A latch is a column with a moment in it, set
// once by a transition and never cleared; the status is not written over at
// every transition but derived from the latches that are set, by priority.
//
// The package has the two halves of that: Status derives the status from the
// latches, and Transition sets a latch with a conditional update, which is
// what makes a repeated or late transition harmless. The service names its
// latches, their priorities and its table; the package names no table and
// no schema of its own.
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

// Latch is one latch of an entity as Status reads it: the moment it was set,
// nil while it is not, and the status a set latch means.
type Latch[S any] struct {
	At     *time.Time
	Status S
}

// When pairs a latch with the status it means.
func When[S any](at *time.Time, status S) Latch[S] {
	return Latch[S]{At: at, Status: status}
}

// Status returns the status of the first latch that is set, in the order the
// latches are given: the first one wins over all after it. An entity with
// none of them set has the status base.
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

// Transition sets one latch of a row together with the status column the
// table keeps as a projection for its indexes and reports.
//
// The update goes through only while the latch is not set and none of the
// latches that forbid the transition is: a transition made a second time,
// or one that comes after a transition that rules it out, changes no row.
// That is an answer, not an error: the caller ends without doing anything
// else, and writes no event.
type Transition struct {
	// Table is the table, with its schema: "bet.bets".
	Table string
	// Key is the column the row is found by.
	Key string
	// Latch is the column the transition sets.
	Latch string
	// StatusColumn is the column of the status, and Status the value it gets:
	// the status the latch means once it is set.
	StatusColumn string
	Status       string
	// Blockers are the latches that forbid the transition once they are set.
	Blockers []string
}

// Apply makes the transition for the row whose key is id, at the moment of
// the database. applied is false when the latch was set already or a
// blocker is: no row changed.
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

// statement builds the conditional update. The names come from the code of
// the service and are quoted all the same.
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
