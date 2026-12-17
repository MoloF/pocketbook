package kafkax

import "errors"

// Headers of a message.
const (
	// HeaderEventType names the protobuf message in the value, such as
	// pocketbook.bet.v1.BetAccepted: the bytes alone do not say which event
	// they are.
	HeaderEventType = "event-type"
	// HeaderTraceParent carries the sender's trace in the W3C form.
	HeaderTraceParent = "traceparent"
	// HeaderDLQReason is added on the way to a dead-letter topic and says
	// why the message could not be processed.
	HeaderDLQReason = "dlq-reason"
	// HeaderDLQGroup, HeaderDLQPartition and HeaderDLQOffset come with it:
	// the group the message failed in and its place in its own topic, in
	// decimal. Every group of the topic reads a replayed message; the one
	// named here has not processed it.
	HeaderDLQGroup     = "dlq-group"
	HeaderDLQPartition = "dlq-partition"
	HeaderDLQOffset    = "dlq-offset"
	// HeaderDLQReplayedFrom is added by Replay: the dead-letter topic,
	// partition and offset the message was taken from, as
	// "feed.results.dlq/3/17".
	HeaderDLQReplayedFrom = "dlq-replayed-from"
)

// dlqHeaderPrefix starts every header a message gets on its way into a
// dead-letter topic and back. Replay strips them all before it adds its
// own, so a message replayed twice carries one dlq-replayed-from.
const dlqHeaderPrefix = "dlq-"

// DLQSuffix turns a topic's name into its dead-letter topic's: bet.events
// and bet.events.dlq.
const DLQSuffix = ".dlq"

// Permanent marks err as one no later attempt can fix: the message breaks
// an invariant or names something that will never exist. The consumer sends
// such a message to its topic's dead-letter topic and goes on; any other
// handler error is temporary, and the message is retried in place until it
// succeeds.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

func isPermanent(err error) bool {
	var permanent *permanentError
	return errors.As(err, &permanent)
}
