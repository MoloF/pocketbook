// Package store keeps settlement-service's results with their jobs, the
// selections they are written on, the accepted bets and their settlements:
// the sqlc queries of the settlement schema, with their rows turned into the
// domain's types. It is the store layer: the scenarios in app call it inside
// their transactions, and it never commits.
package store

import "github.com/MoloF/pocketbook/internal/settlement/store/settlementdb"

// DB is what the functions run on: a pool, a connection or a transaction.
type DB = settlementdb.DBTX

// queries keeps no state: every method takes the DB it runs on.
var queries = settlementdb.New()
