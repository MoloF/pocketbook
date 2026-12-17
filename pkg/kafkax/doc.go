// Package kafkax is how the services talk to Kafka: a producer that writes
// events, a consumer that hands them to typed handlers, and a reader that
// reads topics in a group of its own and commits nothing.
//
// The producer is idempotent and waits for every in-sync replica. The
// consumer keeps each key's order while it works on many keys at once,
// pauses a partition its workers cannot keep up with, and commits an offset
// only once everything before it is processed. A message may come again
// after a restart or a rebalance, and the handler's inbox drops the repeat.
// The reader gives every instance every partition: a copy rebuilt at each
// start, or the events written from its start on.
//
// The package knows no domain: an event is a protobuf message, a key and
// the Header* headers.
//
// One growth is unbounded. A record retried without end holds its worker;
// while no other record of the partition goes to that worker, the partition
// is never paused, and every record the other workers finish stays in the
// commit window behind it, 16 bytes each. kafka_consumer_lag shows it.
//
// Shared package (MEC-PACKAGES, MEC-KAFKA).
package kafkax
