// Package outbox carries a service's events to Kafka, so that an event
// exists exactly when the change it reports has committed.
//
// Add writes the event into the outbox table inside the caller's
// transaction. A Relay, running in every instance, sends pending events in
// seq order under a lease, marks only what Kafka confirmed and deletes sent
// events after their retention. No event is lost; one may arrive twice, and
// the consumer's inbox drops the copy.
//
// Order within a key holds only if the caller's transactions that write
// events of one key take the same row lock before Add and keep it until
// commit; the package cannot check that.
//
// The package owns its tables and their migrations, names no schema and
// keeps no session state, so it works through PgBouncer in transaction
// mode. It never commits or rolls back the caller's transaction.
//
// Shared package (MEC-PACKAGES, MEC-OUTBOX).
package outbox
