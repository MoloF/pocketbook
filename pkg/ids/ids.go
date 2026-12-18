// Package ids holds the identifiers of the entities, a type for each. An id
// is a UUID and behaves as one: String, MarshalText, UnmarshalText, Value
// and Scan come from the embedded uuid.UUID, so an id is written, logged,
// hashed and stored exactly as the bare UUID was. What a type adds is the
// compiler's check: one entity's id does not go where another's is wanted.
//
// A type has no methods of its own, so nothing an id prints or stores can
// drift from its UUID. An id is made by uuid.NewV7 and wrapped; the
// transport that receives one parses the UUID and wraps it; the store hands
// id.UUID to its queries and wraps what they return.
//
// Shared package (MEC-PACKAGES).
package ids

import "github.com/google/uuid"

// BrandID names a brand.
type BrandID struct{ uuid.UUID }

// PlayerID names a player.
type PlayerID struct{ uuid.UUID }

// BetID names a bet.
type BetID struct{ uuid.UUID }

// SelectionID names a selection: the outcome of a market a bet is placed on.
type SelectionID struct{ uuid.UUID }

// MarketID names a market of a match.
type MarketID struct{ uuid.UUID }

// MatchID names a match. The contracts and line-service call a match an
// event (event_id), a word the envelopes use for a message.
type MatchID struct{ uuid.UUID }

// OperationID names a ledger operation.
type OperationID struct{ uuid.UUID }

// EventID names a Kafka message: the event_id of its envelope.
type EventID struct{ uuid.UUID }
