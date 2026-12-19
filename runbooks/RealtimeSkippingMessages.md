# RealtimeSkippingMessages

**Critical.** Dashboard: Line, realtime and site (`pocketbook-line`).

## What it means

realtime-service read a Kafka message it cannot use and skipped it: no `event-type`
header, a body that does not decode, or an event that is not valid. It has no dead-letter
topic, so the message reaches no client. A producer and its readers disagree about an
event.

## What to check

- The error line names the topic, partition, offset, `event-type` and reason, without the
  body: `kubectl logs -n pocketbook deploy/realtime | grep '"level":"ERROR"'`.
- The producer of that topic and what changed in it, its contract in `proto/` included.

## What to do

- Fix the producer or the reader. Clients get the state again with their next snapshot;
  nothing to repair by hand.
