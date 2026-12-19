# DeadLetters

**Critical.** Dashboard: Event pipeline (`pocketbook-events`).

## What it means

A consumer gave up on a message it can never process and sent it to `<topic>.dlq`. The
labels say which group and from which topic. The event is not applied: a bet, a
settlement or a state of a player is missing from where that group writes it.

## What to check

- The reason: each dead letter carries `dlq-reason`, `dlq-group`, `dlq-partition` and
  `dlq-offset`. On the compose stand `bin/dlq list -topic <topic>.dlq` prints them (README,
  «Dead letters and `bin/dlq`»); on the kind stand read the topic with the tools of the
  broker pod, as the user `stand`, the way `infra/check.sh` signs in.
- The error line of the consumer at that time, with the offset.

## What to do

- Fix the cause, in the code or in the producer, then send the message back:
  `bin/dlq replay` on the compose stand. The groups that processed it drop the copy by
  their inbox or by a version.
- A compacted topic (`line.odds`, `player.events`) is not replayed: its next state
  supersedes the message.
