// Package app runs settlement-service's scenarios: a version of a market's
// result kept and its job run a page at a time, and the projection of the
// accepted bets, a late bet settled on arrival. Every step that writes is
// one transaction (pgx.BeginFunc) over the store, the inbox and the outbox.
// It is the scenario layer: the transport hands it events, and the domain
// rules come from settle.
//
// The scenarios are written in MEC-SETTLEMENT.
package app
