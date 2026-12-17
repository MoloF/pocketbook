// Package idem stores an API's idempotency keys: a request sent again with
// the same key gets the first request's answer and does nothing twice.
//
// The key, the request's work and its answer are written by one
// transaction, the request's own, so a failure leaves neither a key without
// its work nor work without its key. A key taken by a committed request
// with the same hash gives back the stored answer, with another hash
// ErrKeyReused; while the first request is still running, the insert waits
// at most Config.Wait and then gives ErrBusy.
//
// The package owns its table and its migrations, names no schema and sets
// its wait with SET LOCAL, so it works through PgBouncer in transaction
// mode.
//
// Shared package (MEC-PACKAGES, MEC-IDEMPOTENCY).
package idem
