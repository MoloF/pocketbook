// Package pgcheck checks at the start of a service that the tables and the
// indexes of a shared package are where the package's queries find them.
//
// The queries of a package name no schema: they find their tables in the
// first schema of the search path of the role. That has to be the schema of
// the service, never public, where the tables of every service that uses the
// package would be the same tables. A service runs the check before it
// starts and does not start on an error.
package pgcheck

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// DB is a pool or a connection.
type DB interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// findRelations returns the schema of the role and which of the named
// tables and indexes it holds, in one round trip.
const findRelations = `
SELECT coalesce(current_schema(), ''), coalesce(array_agg(c.relname::text), '{}')
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema()
  AND c.relname = ANY($1::text[])`

// Relations checks that the schema of the role db connects under is not
// public and holds every one of relations, the tables and indexes the
// package pkg needs. The error begins with pkg and names what is missing.
func Relations(ctx context.Context, db DB, pkg string, relations []string) error {
	var schema string
	var found []string
	if err := db.QueryRow(ctx, findRelations, relations).Scan(&schema, &found); err != nil {
		return fmt.Errorf("%s: look for the tables of the package: %w", pkg, err)
	}
	switch schema {
	case "":
		return errors.New(pkg + ": the search path of the role names no schema that exists")
	case "public":
		return errors.New(pkg + ": the role works in the schema public, not in the schema of its service: the stand sets the search path of the role")
	}
	var missing []string
	for _, name := range relations {
		if !slices.Contains(found, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("%s: the schema %s has no %s: the migrations of the package are not applied there (make migrate)",
			pkg, schema, strings.Join(missing, ", "))
	}
	return nil
}
